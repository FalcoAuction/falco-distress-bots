"""Bay's published PDF prints case details and case styles on paired pages.

Align table row coordinates before joining parties to a case. Never infer a
property address from the courthouse address in the repeated page heading.
"""
from __future__ import annotations

import hashlib
import io
import re
from datetime import date, datetime

import pdfplumber

from ._fl_north_sales import _amount, _dedup, _parties, _text

SOURCE_URL = "https://apps.baycoclerk.com/Downloads/ForeclosureSales.pdf"
_CASE = re.compile(r"\d{8}CA")
_STAMP = re.compile(r"\b\d{1,2}/\d{1,2}/\d{4}\s+\d{1,2}:\d{2}:\d{2}\s+[AP]M\b")
_HEADERS = ["Case Number", "Sale Date", "Jgmt Amt"]


def _page_snapshot(page):
    text = page.extract_text() or ""
    if ("CIRCUIT CIVIL FORECLOSURE SALES" not in text
            or "BAY COUNTY CLERK OF CIRCUIT COURTS" not in text):
        raise ValueError("Missing Bay foreclosure report heading")
    tables = page.find_tables()
    if len(tables) != 1:
        raise ValueError("Changed Bay foreclosure table layout")
    table = tables[0]
    stamps = _STAMP.findall(text)
    if len(stamps) > 1:
        raise ValueError("Ambiguous Bay report timestamp")
    stamp = datetime.strptime(stamps[0], "%m/%d/%Y %I:%M:%S %p").isoformat() if stamps else None
    return {
        "rows": table.extract(), "bounds": [row.bbox for row in table.rows],
        "timestamp": stamp, "text": text,
    }


def _details(cells):
    if len(cells) != 3 or any(value is None for value in cells):
        raise ValueError("Changed Bay case columns")
    lines = [_text(line) for line in cells[0].splitlines() if _text(line)]
    if not lines or not _CASE.fullmatch(lines[0]):
        raise ValueError("Unrecognized Bay case number")
    status = "scheduled"
    address = parcel = None
    for line in lines[1:]:
        if line.upper() in {"CANCELLED", "CANCELED", "SALE CANCELLED", "SALE CANCELED"}:
            status = "cancelled"
        elif line in {"SALE WILL BE HELD ONLINE @", "www.bay.realforeclose.com/index.cfm"}:
            continue
        elif re.match(r"(?:PROPERTY )?ADDRESS:\s*\S", line, re.I):
            address = line.split(":", 1)[1].strip()
        elif re.match(r"PARCEL ID:\s*\S", line, re.I):
            parcel = line.split(":", 1)[1].strip()
        else:
            raise ValueError("Unrecognized Bay case-row annotation")
    sale = _text(cells[1])
    if re.search(r"\bCANCELLED\b|\bCANCELED\b", sale, re.I):
        status = "cancelled"
        sale = re.sub(r"\s*(?:CANCELLED|CANCELED)\s*", "", sale, flags=re.I)
    if not re.fullmatch(r"\d{2}-\d{2}-\d{4}", sale):
        raise ValueError("Unrecognized Bay sale date")
    return {
        "case_number": lines[0], "sale_date": datetime.strptime(sale, "%m-%d-%Y").date().isoformat(),
        "status": status, "judgment_amount": _amount(_text(cells[2])),
        "property_address": address, "parcel_id": parcel,
    }


def _parse_pairs(pages):
    if not pages or len(pages) % 2:
        raise ValueError("Bay report needs complete detail/style page pairs")
    timestamps = {page["timestamp"] for page in pages}
    if len(timestamps) != 1:
        raise ValueError("Bay pages have inconsistent report timestamps")
    timestamp = pages[0]["timestamp"]
    records = []
    for index in range(0, len(pages), 2):
        left, right = pages[index:index + 2]
        rows, styles = left["rows"], right["rows"]
        if len(rows) != len(styles) or len(rows) != len(left["bounds"]) or len(styles) != len(right["bounds"]):
            raise ValueError("Bay detail/style row count mismatch")
        if not rows:
            raise ValueError("Missing Bay report table rows")
        extracted_cases = []
        for row_index, (cells, style_cells) in enumerate(zip(rows, styles)):
            a, b = left["bounds"][row_index], right["bounds"][row_index]
            if abs(a[1] - b[1]) > 1 or abs(a[3] - b[3]) > 1:
                raise ValueError("Bay detail/style row coordinates do not align")
            if cells == _HEADERS:
                if row_index != 0 or style_cells != ["Case Style"]:
                    raise ValueError("Mismatched Bay table headers")
                continue
            if len(style_cells) != 1 or not style_cells[0]:
                raise ValueError("Missing Bay case style")
            style = _text(style_cells[0])
            parties = re.split(r"\s*-\s*vs\s*-\s*", style, flags=re.I)
            if len(parties) != 2 or not all(parties):
                raise ValueError("Ambiguous Bay plaintiff/defendant separator")
            record = _details(cells)
            _, owners, _ = _parties(parties[1], defendant_column=True)
            record.update(
                owners=owners, plaintiff=parties[0], source_url=SOURCE_URL, source_county="Bay",
                kind="foreclosure_sale", case_type="Foreclosure sale", distress_type="FORECLOSURE",
                occupancy="unknown", parties_raw=style, party_roles_verified=True,
                owner_candidates_only=True, subject_property_verified=False,
                source_report_generated_at=timestamp, source_report_date=timestamp[:10] if timestamp else None,
                source_report_timezone="Unspecified in report timestamp",
                source_pages=[index + 1, index + 2],
            )
            records.append(record)
            extracted_cases.append(record["case_number"])
        if _CASE.findall(left["text"]) != extracted_cases:
            raise ValueError("Bay case text was not fully covered by table extraction")
    return _dedup(records)


def parse_bay(pdf_bytes: bytes, today: date) -> list[dict]:
    """Return all report rows, retaining cancellations and past sale dates."""
    if not isinstance(today, date):
        raise TypeError("today must be a date")
    if not pdf_bytes.startswith(b"%PDF-") or len(pdf_bytes) > 10_000_000:
        raise ValueError("Invalid or oversized Bay PDF")
    with pdfplumber.open(io.BytesIO(pdf_bytes)) as pdf:
        if len(pdf.pages) > 100:
            raise ValueError("Oversized Bay report page count")
        pages = [_page_snapshot(page) for page in pdf.pages]
    records = _parse_pairs(pages)
    digest = hashlib.sha256(pdf_bytes).hexdigest()
    for record in records:
        record["source_sha256"] = digest
        record["source_bytes"] = len(pdf_bytes)
    return records
