"""Pure parsers for published Colorado trustee NED reports.

Amounts and original sale dates are report observations, never payoff quotes or
current sale status. Borrowers contains one verbatim caption, not inferred people.
No search portal, agreement, network request, or OCR is used by this module.
"""
from __future__ import annotations

import hashlib
import io
import re
from datetime import date, datetime, timedelta
from urllib.parse import quote, unquote, urljoin, urlsplit

import pdfplumber
from bs4 import BeautifulSoup

ARAPAHOE_INDEX = "https://foreclosuresearch.arapahoegov.com/Foreclosure/report?t=2"
JEFFERSON_INDEX = "https://gts.co.jefferson.co.us/report?t=7"
_PERIOD = re.compile(r"^From (\w+ \d{1,2}, \d{4}) Through (\w+ \d{1,2}, \d{4})$")
_START = re.compile(r"^Foreclosure Number:\s*(.*)$")
_LABELS = {
    "ned_date": r"NED Date:",
    "original_sale_date": r"Original Sale Date:",
    "deed_of_trust_date": r"Deed of Trust Date:",
    "recording_date": r"Recording Date:",
    "rerecording_date": r"Re-Recording Date:?(?=\s|$)",
    "rerecorded_number": r"Re-Recorded #:",
    "legal": r"Legal:",
    "address": r"Address:",
    "original_note_amount": r"Original Note Amt:",
    "loan_type": r"Loan\s?Type:",
    "interest_rate": r"Interest Rate:",
    "reported_current_amount": r"Current Amount:",
    "amount_as_of": r"As Of:",
    "interest_type": r"Interest Type:",
    "lender": r"Current Lender \(Beneficiary\):",
    "current_owner": r"Current Owner:",
    "original_lender": r"Grantee \(Lender On Deed of Trust\):",
    "borrower_caption": r"Grantor \(Borrower On Deed of Trust\):?",
    "publication": r"Publication:",
    "first_publication_date": r"First Publication Date:",
    "last_publication_date": r"Last Publication Date:",
    "attorney": r"Attorney for Beneficiary:",
    "attorney_file_number": r"Attorney File Number:",
    "phone": r"Phone:",
    "fax": r"Fax:",
    "reception": r"Reception #:",
}
_FIELD = re.compile("|".join(f"(?P<{key}>{pattern})" for key, pattern in _LABELS.items()))
_DATE_FIELDS = ("ned_date", "original_sale_date", "deed_of_trust_date", "recording_date",
                "rerecording_date", "amount_as_of", "first_publication_date", "last_publication_date")
_PARCEL = re.compile(r"(?:APN\s*#?|PARCEL/APN/TAX ID|TAX (?:PARCEL|ID)|PARCEL(?:\s+(?:ID|NUMBER|NO\.?))?)\s*:\s*([^\n]+)", re.I)


def _clean(value: str) -> str:
    return " ".join(value.split())


def _extract_pages(pdf_bytes: bytes) -> list[str]:
    if not isinstance(pdf_bytes, bytes) or not pdf_bytes.startswith(b"%PDF-"):
        raise ValueError("NED source is not a PDF")
    with pdfplumber.open(io.BytesIO(pdf_bytes)) as pdf:
        if not 1 <= len(pdf.pages) <= 150:
            raise ValueError("NED report exceeds the 150-page parsing bound")
        pages = [page.extract_text() or "" for page in pdf.pages]
    if not all(page.strip() for page in pages):
        raise ValueError("NED report contains an unreadable page; OCR is not assumed")
    return pages


def _parse_pages(pages: list[str], *, county: str, source_url: str,
                 observed_on: date, source_sha256: str) -> list[dict]:
    """Parse already extracted pages; kept separate for layout regression tests."""
    if not isinstance(observed_on, date):
        raise TypeError("observed_on must be a date")
    heading = f"Notices of Election and Demand Filed in {county} County"
    periods = set()
    blocks: list[list[tuple[int, str]]] = []
    current: list[tuple[int, str]] | None = None
    for page_number, page in enumerate(pages, 1):
        lines = page.splitlines()
        if heading not in lines:
            raise ValueError(f"Missing {county} NED heading on page {page_number}")
        footers = re.findall(r"^Page (\d+) of (\d+)$", page, re.M)
        if footers and footers != [(str(page_number), str(len(pages)))]:
            raise ValueError(f"Inconsistent NED page numbering on page {page_number}")
        page_periods = [_PERIOD.fullmatch(line.strip()) for line in lines]
        page_periods = [match for match in page_periods if match]
        if len(page_periods) != 1:
            raise ValueError(f"Missing or ambiguous NED period on page {page_number}")
        period = tuple(datetime.strptime(value, "%B %d, %Y").date().isoformat()
                       for value in page_periods[0].groups())
        if period[0] > period[1]:
            raise ValueError("Reversed NED report period")
        periods.add(period)
        for line in lines:
            line = line.strip()
            if (not line or line == heading or _PERIOD.fullmatch(line)
                    or line.startswith(f"{county} County Public Trustee makes no representation")
                    or line == "reports. You should conduct your own due diligence."
                    or re.fullmatch(r"Page \d+ of \d+", line)):
                continue
            if _START.match(line):
                if current is not None:
                    blocks.append(current)
                current = []
            if current is None:
                raise ValueError(f"Unassigned NED report content on page {page_number}")
            current.append((page_number, line))
    if current is not None:
        blocks.append(current)
    if len(periods) != 1 or not blocks:
        raise ValueError("NED report has inconsistent periods or no case blocks")
    start, end = periods.pop()
    rows = [_record(block, county=county, source_url=source_url, observed_on=observed_on,
                    source_sha256=source_sha256, period_start=start, period_end=end)
            for block in blocks]
    # Retain conflicting duplicate observations for review rather than silently choosing.
    keys = [row["case_key"] for row in rows if row["case_key"]]
    for row in rows:
        if row["case_key"] and keys.count(row["case_key"]) > 1:
            row["parse_warnings"].append("duplicate_case_in_report")
            row["parse_status"] = "partial"
    return rows


def _record(block: list[tuple[int, str]], *, county: str, source_url: str,
            observed_on: date, source_sha256: str, period_start: str,
            period_end: str) -> dict:
    raw_text = "\n".join(line for _, line in block)
    warnings: list[str] = []
    number_raw = _START.fullmatch(block[0][1])[1].strip()
    number_text = re.sub(r"\s*\(?Restarted\)?\s*$", "", number_raw, flags=re.I).strip()
    pattern = r"\d{4}-\d{4}" if county == "Arapahoe" else r"J\d{7}"
    number = number_text.upper() if re.fullmatch(pattern, number_text, re.I) else None
    if number is None:
        warnings.append("missing_or_invalid_foreclosure_number")
    body = "\n".join(line for _, line in block[1:])
    matches = list(_FIELD.finditer(body))
    fields: dict[str, str] = {}
    receptions = []
    for index, match in enumerate(matches):
        value = body[match.end(): matches[index + 1].start() if index + 1 < len(matches) else len(body)].strip()
        key = match.lastgroup
        if key == "reception":
            receptions.append(_clean(value))
        elif key in fields:
            warnings.append(f"duplicate_field:{key}")
            fields[key] = ""  # Ambiguous fields must not populate a factual claim.
        else:
            fields[key] = value
    row = {key: _clean(value) or None for key, value in fields.items()}
    for key in _DATE_FIELDS:
        value = fields.get(key, "").strip()
        row[key] = None
        if value:
            try:
                if not re.fullmatch(r"\d{2}/\d{2}/\d{4}", value):
                    raise ValueError
                row[key] = datetime.strptime(value, "%m/%d/%Y").date().isoformat()
            except ValueError:
                warnings.append(f"invalid_date:{key}")
    for key in ("original_note_amount", "reported_current_amount", "interest_rate"):
        value = fields.get(key, "").strip()
        row[key] = None
        pattern = r"\$?(?:\d{1,3}(?:,\d{3})+|\d+)\.\d{2}" if key != "interest_rate" else r"\d+(?:\.\d+)?%?"
        if value:
            if re.fullmatch(pattern, value):
                row[key] = float(value.replace("$", "").replace(",", "").rstrip("%"))
            else:
                warnings.append(f"invalid_number:{key}")
    for key in ("ned_date", "original_sale_date", "address", "current_owner", "lender", "borrower_caption", "attorney"):
        if not row.get(key):
            warnings.append(f"missing:{key}")
    for label in ("legal", "original_note_amount", "reported_current_amount", "amount_as_of", "attorney_file_number"):
        if label not in fields:
            warnings.append(f"missing_label:{label}")
    address = row.get("address")
    if address and not re.search(r"\bCO\s+\d{5}(?:-\d{4})?$", address, re.I):
        warnings.append("unrecognized_address_format")
    if row["ned_date"] and not period_start <= row["ned_date"] <= period_end:
        warnings.append("ned_date_outside_report_period")
    if row["ned_date"] and row["original_sale_date"] and row["original_sale_date"] <= row["ned_date"]:
        warnings.append("original_sale_not_after_ned")
    legal = row.get("legal") or ""
    legal_incomplete = not legal or bool(re.search(r"\b(?:attached|exhibit|see addendum)\b", legal, re.I))
    if legal_incomplete:
        warnings.append("legal_description_missing_or_external_attachment")
    parcel_matches = _PARCEL.findall(fields.get("legal", ""))
    parcel = None
    if len(parcel_matches) == 1 and re.fullmatch(r"[\dA-Z]+(?:[-.][\dA-Z]+)*", parcel_matches[0].strip(), re.I):
        parcel = parcel_matches[0].strip()
    elif parcel_matches:
        warnings.append("ambiguous_explicit_parcel_id")
    as_of = row["amount_as_of"]
    if row["reported_current_amount"] is not None and as_of is None:
        warnings.append("reported_amount_undated")
    if as_of and (observed_on - date.fromisoformat(as_of)).days > 90:
        warnings.append("reported_amount_older_than_90_days")
    if as_of and as_of > observed_on.isoformat():
        warnings.append("amount_as_of_after_observation")
    source_pages = sorted({page for page, _ in block})
    page_hashes = {str(page): hashlib.sha256("\n".join(line for p, line in block if p == page).encode()).hexdigest()
                   for page in source_pages}
    row.update({
        "county": county, "state": "CO", "foreclosure_number": number,
        "foreclosure_number_raw": number_raw,
        "case_key": f"CO:{county.upper()}:{number}" if number else None,
        "owner": row.get("current_owner"),
        "borrowers": [row["borrower_caption"]] if row.get("borrower_caption") else [],
        "borrowers_representation": "verbatim_unsplit_caption",
        "parcel_id": parcel, "legal_incomplete": legal_incomplete,
        "is_restarted": bool(re.search(r"\brestarted\b", raw_text, re.I)),
        "is_rerecorded": bool(row.get("rerecording_date") or row.get("rerecorded_number")),
        "ned_reception_number": receptions[0] if receptions else None,
        "deed_reception_number": receptions[1] if len(receptions) == 2 else None,
        "interest": {"rate_percent": row.get("interest_rate"), "type": row.get("interest_type")},
        "source_url": source_url, "source_pages": source_pages,
        "source_page": source_pages[0], "source_sha256": source_sha256,
        "source_record_page_text_sha256": page_hashes,
        "observed_on": observed_on.isoformat(), "report_period_start": period_start,
        "report_period_end": period_end, "raw_text": raw_text,
        "parse_warnings": warnings, "parse_status": "partial" if warnings else "complete",
        "research_hold": True, "auction_ready": False, "current_status": "unknown",
        "current_title_verified": False, "current_payoff_verified": False,
        "original_sale_date_is_current_schedule": False, "occupancy": "unknown",
    })
    if len(receptions) != 2:
        warnings.append("missing_or_ambiguous_reception_numbers")
        row["ned_reception_number"] = None
        row["deed_reception_number"] = None
        row["parse_status"] = "partial"
    return row


def parse_arapahoe(pdf_bytes: bytes, *, source_url: str, observed_on: date) -> list[dict]:
    return _parse_pages(_extract_pages(pdf_bytes), county="Arapahoe", source_url=source_url,
                        observed_on=observed_on, source_sha256=hashlib.sha256(pdf_bytes).hexdigest())


def parse_jefferson(pdf_bytes: bytes, *, source_url: str, observed_on: date) -> list[dict]:
    return _parse_pages(_extract_pages(pdf_bytes), county="Jefferson", source_url=source_url,
                        observed_on=observed_on, source_sha256=hashlib.sha256(pdf_bytes).hexdigest())


def _discover(html: str, *, base_url: str, today: date, county: str) -> list[dict]:
    if not isinstance(today, date):
        raise TypeError("today must be a date")
    expected = urlsplit(ARAPAHOE_INDEX if county == "Arapahoe" else JEFFERSON_INDEX)
    if urlsplit(base_url).netloc.lower() != expected.netloc:
        raise ValueError("Unexpected NED report index host")
    results = {}
    matched = 0
    pattern = (r"(\d{1,2}\.\d{1,2}\.\d{2}) Notices of Election and Demand\.pdf"
               if county == "Arapahoe" else r"NED (\d{1,2}-\d{1,2}-\d{4})\.pdf")
    for link in BeautifulSoup(html, "html.parser").find_all("a", href=True):
        target = urlsplit(urljoin(base_url, link["href"]))
        filename = unquote(target.path.rsplit("/", 1)[-1])
        match = re.fullmatch(pattern, filename, re.I)
        if not match:
            continue
        expected_dir = "/Foreclosure/Report_Files/" if county == "Arapahoe" else "/Report_Files/"
        if (target.scheme != "https" or target.netloc.lower() != expected.netloc
                or not target.path.startswith(expected_dir) or target.query or target.fragment
                or "/../" in unquote(target.path)):
            continue
        report_date = datetime.strptime(match[1], "%m.%d.%y" if county == "Arapahoe" else "%m-%d-%Y").date()
        matched += 1
        if not today - timedelta(days=90) <= report_date <= today:
            continue
        url = target._replace(path=quote(unquote(target.path), safe="/"), fragment="").geturl()
        results[url] = {"source_url": url, "report_date": report_date.isoformat(),
                        "label": _clean(link.get_text()), "county": county}
    if not matched:
        raise ValueError(f"No recognized {county} NED report links")
    return sorted(results.values(), key=lambda item: (item["report_date"], item["source_url"]), reverse=True)[:14]


def discover_arapahoe_reports(html: str, *, base_url: str = ARAPAHOE_INDEX, today: date) -> list[dict]:
    return _discover(html, base_url=base_url, today=today, county="Arapahoe")


def discover_jefferson_reports(html: str, *, base_url: str = JEFFERSON_INDEX, today: date) -> list[dict]:
    return _discover(html, base_url=base_url, today=today, county="Jefferson")
