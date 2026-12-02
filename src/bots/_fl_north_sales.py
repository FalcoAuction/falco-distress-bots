"""Pure parsers for four openly published northern Florida foreclosure lists.

These are sale notices, not initial complaints or verified owner/title records.
Access policy, downloads, current-sale gating and staging belong to the caller.
"""
from __future__ import annotations

import io
import re
import zipfile
from datetime import date, datetime
from urllib.parse import urljoin, urlsplit
from xml.etree import ElementTree as ET

from bs4 import BeautifulSoup

URLS = {
    "Taylor": "https://taylorclerk.com/departments/foreclosure-sales/",
    "Dixie": "https://dixieclerk.com/departments-services/court-services/foreclosure-sales/",
    "Madison": "https://www.madisonclerk.com/departments-services/property-sales/foreclosure-sales/",
    "Suwannee": "https://www.suwgov.org/court-services/foreclosures/",
}
_CASE = re.compile(r"(?:\d{2}-)?(?:\d{4}-CA-\d+|\d{4}-\d+-CA|\d{2}-\d+[- ]CA)", re.I)
_UNKNOWN = re.compile(r"^(?:AND\s+)?UNKNOWN\b|\bET\s+AL\.?\s*$", re.I)
_INSTITUTION = re.compile(
    r"\b(?:BANK|CREDIT UNION|HOMEOWNERS ASSOCIATION|CONDOMINIUM ASSOCIATION|"
    r"UNITED STATES|COUNTY BOARD|DEPARTMENT OF|MIDLAND CREDIT|ASSET ACCEPTANCE)\b", re.I)
_NS = {"w": "http://schemas.openxmlformats.org/wordprocessingml/2006/main"}


def _text(value):
    return " ".join((value or "").split())


def _sale_date(value):
    match = re.fullmatch(r"(\d{1,2}/\d{1,2}/\d{4})(?:\s+\d{1,2}:\d{2}\s*[ap]m)?", value, re.I)
    if not match:
        raise ValueError("Unrecognized foreclosure sale date")
    return datetime.strptime(match[1], "%m/%d/%Y").date().isoformat()


def _amount(value):
    if not value or value.upper() in {"N/A", "UNKNOWN"}:
        return None
    if not re.fullmatch(r"\$?\s*(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d{2})?", value):
        raise ValueError("Unrecognized foreclosure judgment amount")
    return float(value.replace("$", "").replace(",", "").strip())


def _parties(value, defendant_column=False):
    parts = re.split(r"\s+V(?:S)?\.?\s+", value, maxsplit=1, flags=re.I)
    plaintiff = parts[0].strip() if len(parts) == 2 else None
    defendants = parts[-1]
    names = []
    # Commas and ampersands can belong to a single company or shared surname.
    # Preserve those groups instead of inventing separate identities.
    for name in defendants.split(";"):
        name = re.sub(r",?\s*et\s+al\.?\s*$", "", name, flags=re.I).strip(" ,")
        name = re.sub(r"^AND\s+", "", name, flags=re.I)
        if name and not _UNKNOWN.search(name) and not _INSTITUTION.search(name):
            if name not in names:
                names.append(name)
    return plaintiff, names, bool(defendant_column or plaintiff)


def _record(county, fields, *, defendant_column=False):
    case = _text(fields.get("case number")).upper()
    if not _CASE.fullmatch(case):
        raise ValueError("Unrecognized foreclosure case number")
    status = _text(fields.get("status")).lower()
    if status == "canceled":
        status = "cancelled"
    if status not in {"scheduled", "cancelled"}:
        raise ValueError("Unrecognized foreclosure sale status")
    raw = _text(fields.get("parties"))
    if not raw:
        raise ValueError("Missing foreclosure parties")
    plaintiff, owners, roles_known = _parties(raw, defendant_column)
    address = _text(fields.get("address")) or None
    if address and re.search(r"^(?:see\b|legal description\b|n/?a$|unknown$)", address, re.I):
        address = None
    return {
        "case_number": case, "owners": owners, "plaintiff": plaintiff,
        "sale_date": _sale_date(_text(fields.get("sale date"))), "status": status,
        "judgment_amount": _amount(_text(fields.get("judgment amount") or fields.get("judgement amount"))),
        "property_address": address, "parcel_id": _text(fields.get("parcel id")) or None,
        "source_url": URLS[county], "source_county": county,
        "kind": "foreclosure_sale", "case_type": "Foreclosure sale",
        "distress_type": "FORECLOSURE", "occupancy": "unknown",
        "parties_raw": raw, "party_roles_verified": roles_known,
        "owner_candidates_only": True, "subject_property_verified": False,
    }


def _dedup(records):
    found = {}
    for record in records:
        key = (re.sub(r"[^A-Z0-9]", "", record["case_number"]), record["sale_date"])
        previous = found.get(key)
        if previous:
            for field in ("judgment_amount", "property_address", "parcel_id", "parties_raw"):
                if (previous[field] not in (None, "") and record[field] not in (None, "")
                        and previous[field] != record[field]):
                    raise ValueError("Conflicting duplicate foreclosure entries")
            # Cancellation wins over a duplicate scheduled card for the same sale.
            if previous["status"] == "cancelled":
                continue
        found[key] = record
    return list(found.values())


def _parse_html(html, county, today):
    if not isinstance(today, date):
        raise TypeError("today must be a date")
    soup = BeautifulSoup(html, "html.parser")
    body = soup.get_text(" ", strip=True)
    if not re.search(r"foreclosure\s+sales", body, re.I):
        raise ValueError("Missing foreclosure sale-list heading")
    labels = soup.find_all("label", string=lambda value: value and _text(value).lower() == "case number")
    if not labels:
        if re.search(r"no (?:upcoming )?foreclosure sales (?:available|scheduled)", body, re.I):
            return []
        raise ValueError("Unrecognized foreclosure sale-list layout")
    records = []
    for label in labels:
        card = label.parent.parent
        card_labels = card.find_all("label")
        if sum(_text(x.get_text()).lower() == "case number" for x in card_labels) != 1:
            raise ValueError("Ambiguous foreclosure sale card")
        fields = {}
        for item in card_labels:
            key = _text(item.get_text()).lower()
            value = item.find_next_sibling(["strong", "a", "span"])
            if value is None:
                raise ValueError("Missing labelled foreclosure field value")
            if key in fields:
                raise ValueError("Duplicate foreclosure field label")
            fields[key] = _text(value.get_text(" ", strip=True))
        records.append(_record(county, fields))
    return _dedup(records)


def parse_taylor(html: str, today: date) -> list[dict]:
    return _parse_html(html, "Taylor", today)


def parse_dixie(html: str, today: date) -> list[dict]:
    return _parse_html(html, "Dixie", today)


def parse_madison(html: str, today: date) -> list[dict]:
    return _parse_html(html, "Madison", today)


def parse_suwannee(docx_bytes: bytes, today: date) -> list[dict]:
    if not isinstance(today, date):
        raise TypeError("today must be a date")
    if len(docx_bytes) > 10_000_000:
        raise ValueError("Oversized foreclosure DOCX")
    try:
        with zipfile.ZipFile(io.BytesIO(docx_bytes)) as archive:
            info = archive.getinfo("word/document.xml")
            if info.file_size > 5_000_000:
                raise ValueError("Oversized foreclosure document XML")
            xml = archive.read(info)
        if b"<!DOCTYPE" in xml.upper() or b"<!ENTITY" in xml.upper():
            raise ValueError("Unexpected XML declarations")
        root = ET.fromstring(xml)
    except (zipfile.BadZipFile, KeyError, ET.ParseError) as error:
        raise ValueError("Invalid foreclosure DOCX") from error
    if not re.search(r"FORECLOSURE SALE LIST", _text("".join(root.itertext())), re.I):
        raise ValueError("Missing Suwannee foreclosure-list heading")
    records = []
    matching_tables = 0
    for table in root.findall(".//w:tbl", _NS):
        rows = [[_text("".join(cell.itertext())) for cell in row.findall("w:tc", _NS)]
                for row in table.findall("w:tr", _NS)]
        if not rows:
            continue
        expected = ["case number", "sale date", "defendant(s) name"]
        if [x.lower() for x in rows[0]] != expected:
            continue
        matching_tables += 1
        for values in rows[1:]:
            if not any(values):
                continue
            if len(values) != 3:
                raise ValueError("Changed Suwannee foreclosure table columns")
            records.append(_record("Suwannee", {
                "case number": values[0], "sale date": values[1], "parties": values[2],
                "status": "scheduled",
            }, defendant_column=True))
    if matching_tables != 1:
        raise ValueError("Missing or ambiguous Suwannee foreclosure table")
    return _dedup(records)


def discover_suwannee_docx(html: str) -> str:
    """Only follow the current foreclosure list explicitly linked on the page."""
    soup = BeautifulSoup(html, "html.parser")
    matches = set()
    for link in soup.find_all("a", href=True):
        if "current foreclosure sales listing" not in _text(link.get_text()).lower():
            continue
        url = urljoin(URLS["Suwannee"], link["href"])
        parsed = urlsplit(url)
        if (parsed.scheme != "https" or parsed.netloc != "www.suwgov.org"
                or not parsed.path.startswith("/wp-content/uploads/")
                or not parsed.path.lower().endswith(".docx") or parsed.query or parsed.fragment):
            raise ValueError("Unexpected Suwannee foreclosure-list link")
        matches.add(url)
    if len(matches) != 1:
        raise ValueError("Missing or ambiguous current Suwannee DOCX")
    return matches.pop()
