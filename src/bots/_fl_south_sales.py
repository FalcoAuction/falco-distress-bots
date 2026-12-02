"""Pure parsers for county-published sale calendars, not court search portals.

Defendant captions are evidence of parties, never evidence of current ownership.
Dates and cancelled/past rows are preserved for the caller's review gate.
"""
from __future__ import annotations

import io
import re
from datetime import date, datetime

from bs4 import BeautifulSoup
import pdfplumber


URLS = {
    "Hardee": "https://www.hardeeclerk.com/departments/circuit-civil/foreclosure-sales/",
    "DeSoto": "https://www.desotoclerk.com/clerk-services/foreclosure-sales/",
    "Calhoun": "https://calhounclerk.com/court-services/property-sales/foreclosure-sales/",
    "Okeechobee": "https://myokeeclerk.com/foreclosures",
    "Highlands": "https://webfiles.highlandsclerkfl.gov/ForeClosure/ClerkSaleCalendar.pdf",
}


def _clean(value) -> str:
    return " ".join(str(value or "").split())


def _date(value: str) -> str:
    value = _clean(value)
    for fmt in ("%m/%d/%Y", "%b %d, %Y", "%B %d, %Y"):
        try:
            return datetime.strptime(value, fmt).date().isoformat()
        except ValueError:
            pass
    raise ValueError(f"Unrecognized sale date: {value!r}")


def _money(value: str) -> float | None:
    value = _clean(value)
    if not value or value.lower() in {"n/a", "not provided", "unknown"}:
        return None
    if not re.fullmatch(r"\$?(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d{2})?", value):
        raise ValueError(f"Unrecognized judgment amount: {value!r}")
    return float(value.replace("$", "").replace(",", ""))


def _record(county, case, sale, plaintiff="", defendant="", amount="", status="scheduled"):
    case = _clean(case).upper()
    if not re.fullmatch(r"[0-9][A-Z0-9 -]{3,29}", case):
        raise ValueError(f"Unrecognized case number: {case!r}")
    status = _clean(status).lower()
    if status == "canceled":
        status = "cancelled"
    if status not in {"scheduled", "cancelled"}:
        raise ValueError(f"Unrecognized sale status: {status!r}")
    return {
        "case_number": case, "owners": [_clean(defendant)] if _clean(defendant) else [],
        "defendants": [_clean(defendant)] if _clean(defendant) else [],
        "owner_evidence": "defendant_only_not_owner_verified",
        "party_roles_verified": False, "plaintiff": _clean(plaintiff),
        "sale_date": _date(sale), "status": status,
        "judgment_amount": _money(amount), "source_url": URLS[county],
        "source_county": county, "kind": "foreclosure_sale",
        "case_type": "Foreclosure sale", "distress_type": "FORECLOSURE",
        "occupancy": "unknown",
    }


def _dedup(rows):
    result = {}
    for row in rows:
        key = (row["case_number"], row["sale_date"])
        if key in result and row != result[key]:
            raise ValueError(f"Conflicting sale duplicates: {key}")
        result[key] = row
    return list(result.values())


def _label(node):
    return _clean(node.get_text(" ", strip=True)).rstrip(":").lower()


def _labeled_sales(html, county):
    soup = BeautifulSoup(html, "html.parser")
    if not soup.find(re.compile("^h[1-3]$"), string=re.compile(r"foreclosure", re.I)):
        raise ValueError(f"{county}: missing foreclosure heading")
    markers = [n for n in soup.find_all(["label", "dt"]) if _label(n) == "case number"]
    if not markers:
        # An empty or redesigned page must not silently look like a healthy feed.
        raise ValueError(f"{county}: no recognized sale records")
    rows = []
    required = {"case number", "sale date", "judgement amount"}
    if county != "Calhoun":
        required.add("parties")
    for marker in markers:
        container = marker.parent
        while container and container.name not in {"body", "html"}:
            labels = container.find_all(["label", "dt"])
            keys = [_label(n) for n in labels]
            if keys.count("case number") != 1:
                raise ValueError(f"{county}: changed sale record boundary")
            if required.issubset(keys):
                break
            container = container.parent
        else:
            raise ValueError(f"{county}: incomplete sale layout")
        fields = {}
        for node in labels:
            key = _label(node)
            value = node.find_next_sibling(["dd", "strong", "a", "span"])
            if value is None:
                raise ValueError(f"{county}: missing value for {key}")
            if key in fields:
                raise ValueError(f"{county}: duplicate field {key}")
            fields[key] = _clean(value.get_text(" ", strip=True))
        plaintiff = defendant = ""
        if county != "Calhoun":
            if not fields.get("parties"):
                raise ValueError(f"{county}: missing parties")
            parties = re.split(r"\s+v(?:s)?[.,]?\s+", fields["parties"], maxsplit=1, flags=re.I)
            if len(parties) != 2 or not all(parties):
                raise ValueError(f"{county}: unrecognized parties separator")
            plaintiff, defendant = parties
        row = _record(county, fields["case number"], fields["sale date"], plaintiff,
                      defendant, fields["judgement amount"], fields.get("status", "scheduled"))
        if fields.get("address"):
            row["property_address"] = fields["address"]
        if fields.get("parcel id"):
            row["parcel_id"] = fields["parcel id"]
        rows.append(row)
    return _dedup(rows)


def parse_hardee(html: str, today: date) -> list[dict]:
    return _labeled_sales(html, "Hardee")


def parse_desoto(html: str, today: date) -> list[dict]:
    return _labeled_sales(html, "DeSoto")


def parse_calhoun(html: str, today: date) -> list[dict]:
    return _labeled_sales(html, "Calhoun")


def parse_okeechobee(html: str, today: date) -> list[dict]:
    soup = BeautifulSoup(html, "html.parser")
    records = soup.select("article.summaryDisplay")
    if not records or not soup.find(re.compile("^h[1-3]$"), string=re.compile(r"foreclosure", re.I)):
        raise ValueError("Okeechobee: unrecognized foreclosure list")
    rows = []
    for article in records:
        heading = article.find("h2")
        if heading is None or not re.fullmatch(r"\d{4}-C[AC]-\d+", _clean(heading.get_text())):
            raise ValueError("Okeechobee: changed case heading")
        fields = {}
        for p in article.select("div.body p"):
            text = _clean(p.get_text(" ", strip=True))
            if not text:
                continue
            if ":" not in text:
                raise ValueError("Okeechobee: changed field layout")
            key, value = text.split(":", 1)
            key = key.lower().strip()
            if key in fields or key not in {"date", "plaintiff", "defendant", "status"}:
                raise ValueError("Okeechobee: unexpected field")
            fields[key] = value.strip()
        if not all(fields.get(k) for k in ("date", "plaintiff", "defendant")):
            raise ValueError("Okeechobee: missing case fields")
        rows.append(_record("Okeechobee", heading.get_text(), fields["date"],
                            fields["plaintiff"], fields["defendant"],
                            status=fields.get("status", "scheduled")))
    return _dedup(rows)


def parse_highlands(data: bytes, today: date) -> list[dict]:
    """Read the published ruled table; no inference from legal text to address.

The first page has two empty spanned columns inside Defendant. Continuation
pages have six columns. Dates are vertically merged and apply to following rows.
"""
    if not data.startswith(b"%PDF"):
        raise ValueError("Highlands: expected PDF")
    rows = []
    sale = None
    saw_header = False
    with pdfplumber.open(io.BytesIO(data)) as pdf:
        if not pdf.pages or len(pdf.pages) > 30:
            raise ValueError("Highlands: unexpected page count")
        title = pdf.pages[0].extract_text() or ""
        if "Clerk Sale Calendar" not in title or "Highlands County" not in title:
            raise ValueError("Highlands: unexpected calendar title")
        for page in pdf.pages:
            tables = page.extract_tables()
            if len(tables) != 1:
                raise ValueError("Highlands: changed table layout")
            for cells in tables[0]:
                if _clean(cells[0]).startswith("Clerk Sale Calendar"):
                    continue
                if len(cells) == 8 and not cells[4] and not cells[5]:
                    cells = cells[:4] + cells[6:]
                if len(cells) != 6:
                    raise ValueError("Highlands: changed column count")
                cells = [_clean(c) for c in cells]
                if cells[0] == "Date":
                    if cells != ["Date", "Case Number", "Plaintiff", "Defendant", "Judgment Amount", "Legal Description"]:
                        raise ValueError("Highlands: changed column headings")
                    saw_header = True
                    continue
                if not saw_header or not re.fullmatch(r"\d{8}(?:GC|CC)AXMX", cells[1]):
                    raise ValueError("Highlands: unrecognized case row")
                if cells[0]:
                    sale = cells[0]
                if not sale or not cells[2] or not cells[3] or not cells[5]:
                    raise ValueError("Highlands: incomplete case row")
                row = _record("Highlands", cells[1], sale, cells[2], cells[3], cells[4])
                row["legal_description"] = cells[5]
                rows.append(row)
    if not rows:
        raise ValueError("Highlands: no recognized cases")
    return _dedup(rows)
