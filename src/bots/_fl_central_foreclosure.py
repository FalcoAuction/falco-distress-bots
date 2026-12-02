"""Offline parsers for explicitly published central Florida foreclosure reports.

No network or staging. Historical/cancelled records are retained for the collector
to reconcile. Names are case defendants, not verified owners or sale authority.
Scanned Hernando reports require local Tesseract, never a cloud OCR service.
"""
from __future__ import annotations

import io
import calendar
import os
import re
import shutil
import subprocess
from datetime import date, datetime, timedelta
from pathlib import Path
from urllib.parse import unquote, urljoin, urlparse

import pdfplumber
from bs4 import BeautifulSoup

HERNANDO_URL = "https://hernandoclerk.com/court-services/foreclosure-information/foreclosure-sale-lists/"
OSCEOLA_URL = "https://courts.osceolaclerk.com/reports/CivilMortgageForeclosuresWeb.pdf"
SUMTER_URL = "https://www.sumterclerk.com/courts/foreclosures/foreclosure-sales/"
_DAY = r"\d{1,2}/\d{1,2}/\d{4}"
_H_CASE = r"\d{8}(?:CA|CC)(?:[A-Z]{4})?"
_VS = re.compile(r"\s*[-~]?\s*\bvs?\b\.?\s*[-~]?\s*", re.I)


class SourceLayoutError(ValueError):
    """The report cannot safely be translated to lead records."""


def _clean(value):
    return re.sub(r"\s+", " ", value or "").strip()


def _day(value):
    try:
        return datetime.strptime(value.strip(), "%m/%d/%Y").date().isoformat()
    except ValueError as exc:
        raise SourceLayoutError(f"Invalid report date: {value!r}") from exc


def _money(value):
    if not value or not value.strip():
        return None
    value = value.strip().removeprefix("$")
    if not re.fullmatch(r"(?:\d{1,3}(?:,\d{3})+|\d+)\.\d{2}", value):
        raise SourceLayoutError(f"Invalid judgment amount: {value!r}")
    return float(value.replace(",", ""))


def _parties(caption):
    parts = _VS.split(_clean(caption), maxsplit=1)
    if len(parts) != 2 or not all(parts):
        raise SourceLayoutError("Missing plaintiff/defendant separator")
    defendant = re.sub(r"[,;\s]*\bet\s+al\.?\s*$", "", parts[1], flags=re.I).strip()
    # Commas can delimit surname/given-name order. Do not split them into owners.
    owners = [x.strip() for x in defendant.split(";") if x.strip()]
    owners = [x for x in owners if not re.match(r"^(?:THE\s+)?(UNKNOWN|UNNAMED|JOHN DOE|JANE DOE)\b", x, re.I)]
    return parts[0], owners


def _base(county, case, kind, source_url):
    return {"case_number": case, "owners": [], "plaintiff": "", "filed": None,
            "sale_date": None, "status": "unknown", "judgment_amount": None,
            "property_address": None, "parcel_id": None, "source_url": source_url,
            "source_county": county, "kind": kind, "case_type": "",
            "distress_type": "LIS_PENDENS" if kind == "mortgage" else "FORECLOSURE",
            "occupancy": "unknown", "subject_property_verified": False,
            "owner_identity_verified": False}


def _ocr_page(page, psm=6):
    executable = os.environ.get("FALCO_TESSERACT_CMD") or shutil.which("tesseract")
    fallback = Path("C:/Program Files/Tesseract-OCR/tesseract.exe")
    if not executable and fallback.is_file():
        executable = str(fallback)
    if not executable:
        raise RuntimeError("Scanned foreclosure PDF requires local tesseract or FALCO_TESSERACT_CMD")
    image = page.to_image(resolution=300).original
    buf = io.BytesIO()
    image.save(buf, format="PNG")
    result = subprocess.run([executable, "stdin", "stdout", "-l", "eng", "--psm", str(psm)],
                            input=buf.getvalue(), capture_output=True, timeout=55, check=False)
    if result.returncode:
        raise SourceLayoutError("Local Tesseract failed: " + result.stderr.decode("utf-8", errors="replace")[:200])
    text = result.stdout.decode("utf-8", errors="strict")
    if len(text.strip()) < 50:
        raise SourceLayoutError("OCR produced no usable report text")
    return text


def _pdf_text_pages(pdf_bytes, psm=6):
    if not pdf_bytes.startswith(b"%PDF"):
        raise SourceLayoutError("Expected PDF bytes, not an access/error page")
    with pdfplumber.open(io.BytesIO(pdf_bytes)) as pdf:
        if not 1 <= len(pdf.pages) <= 100:
            raise SourceLayoutError("Unexpected PDF page count")
        out = []
        for number, page in enumerate(pdf.pages, 1):
            text = (page.extract_text(layout=False) or "").strip()
            out.append((text or _ocr_page(page, psm), number, "pdf_text" if text else "ocr"))
        return out


def _address(block):
    # Only a printed street line ending in a Florida ZIP qualifies, never a legal
    # description, defendant mailing address, or a parcel found through a name.
    lines = [x.strip() for x in block.splitlines()]
    found = [x for x in lines if re.match(r"^\d+[A-Z]?\s+", x, re.I)
             and re.search(r"\bFL\s+\d{5}(?:-\d{4})?\s*$", x, re.I)
             and not re.match(_H_CASE + r"\b", x)]
    return _clean(found[-1]) if found else None


def parse_hernando_filings_text(text, today: date, *, source_url=HERNANDO_URL):
    """Parse extracted/OCR monthly case blocks, preserving CLOSED as case_status."""
    if not re.search(r"Foreclosure\s+Cases\s+Filed\s+between", text, re.I):
        raise SourceLayoutError("Missing Hernando filings heading")
    period = re.search(r"between\s*(" + _DAY + r")\s*-\s*(" + _DAY + r")", text, re.I)
    if not period:
        raise SourceLayoutError("Missing filing report date range")
    start, end = _day(period[1]), _day(period[2])
    if start[:7] != end[:7] or start > end:
        raise SourceLayoutError("Unexpected filing report date range")
    # OCR inserts spaces between digits. Remove whitespace only from an eight
    # digit identifier. Never substitute letters (O/I) for missing digits.
    text = re.sub(r"(?m)^([ \t]*(?:\d[ \t]*){8}(?:CA|CC)[A-Z]{4})(?=\s)",
                  lambda m: re.sub(r"\s", "", m[1]), text)
    matches = list(re.finditer(r"(?m)^\s*(" + _H_CASE + r")\s+([A-Z]{2})\s+(OPEN|CLOSED)\s+", text, re.I))
    if not matches:
        raise SourceLayoutError("No recognized Hernando filing case blocks")
    out = []
    for i, match in enumerate(matches):
        block = text[match.end():matches[i + 1].start() if i + 1 < len(matches) else len(text)]
        filed = re.search(r"(?m)^\s*(" + _DAY + r")\s+(.+)$", block)
        if not filed:
            raise SourceLayoutError("Missing filing date/type for " + match[1])
        if not start <= _day(filed[1]) <= end:
            raise SourceLayoutError("Filing date outside report month")
        if match[1][:2] != filed[1][-2:]:
            raise SourceLayoutError("Case year and filing date differ")
        dates = re.findall(r"(?m)^\s*(" + _DAY + r")\s+(.+)$", block)
        if sum(start <= _day(d) <= end for d, _ in dates) != 1:
            raise SourceLayoutError("Orphan filing row: case boundary cannot be verified")
        plaintiff, owners = _parties(block[:filed.start()])
        row = _base("Hernando", match[1].upper(), "mortgage", source_url)
        row.update(plaintiff=plaintiff, owners=owners, filed=_day(filed[1]),
                   case_type=_clean(filed[2]), case_status=match[3].upper(),
                   property_address=_address(block), source_record_text=block.strip())
        # Monthly list is case filing evidence, not confirmation that a lis pendens
        # instrument was separately recorded. Preserve this distinction downstream.
        row["signal_basis"] = "foreclosure_case_filing_report"
        row["lis_pendens_instrument_verified"] = False
        out.append(row)
    return out


def parse_hernando_filings(pdf_bytes, today: date, *, source_url=HERNANDO_URL):
    rows = []
    pages = _pdf_text_pages(pdf_bytes, psm=3)
    heading = re.search(r"Foreclosure\s+Cases\s+Filed\s+between\s*" + _DAY + r"\s*-\s*" + _DAY, pages[0][0], re.I)
    if not heading:
        raise SourceLayoutError("Missing Hernando filings report heading")
    for text, page, method in pages:
        if page > 1:
            text = heading[0] + "\n" + text
        parsed = parse_hernando_filings_text(text, today, source_url=source_url)
        for row in parsed:
            row.update(source_page=page, extraction_method=method,
                       ocr_review_required=method == "ocr")
        rows.extend(parsed)
    total = re.search(r"Total\s+Cases\s+Filed\s*:\s*(\d+)", pages[-1][0], re.I)
    if total and int(total[1]) != len(rows):
        raise SourceLayoutError("Filing case count does not match printed total")
    if len({r["case_number"] for r in rows}) != len(rows):
        raise SourceLayoutError("Duplicate Hernando filing cases")
    eligible = [r for r in rows if "OTHER PROP ACTS" not in r["case_type"].upper()]
    for row in eligible:
        row.update(report_case_count=len(rows), excluded_case_type_count=len(rows)-len(eligible))
    return eligible


def parse_hernando_sales_text(text, today: date, *, source_url=HERNANDO_URL):
    if not re.search(r"FORECLOSURE\s+SALE\s+LISTING", text, re.I):
        raise SourceLayoutError("Missing Hernando sale heading")
    sale = re.search(r"SALE\s+DATE\s*:\s*(" + _DAY + r")", text, re.I)
    if not sale:
        raise SourceLayoutError("Missing sale date")
    _day(sale[1])
    matches = list(re.finditer(r"(?m)^\s*(" + _H_CASE + r")\s+(\$[\d,]+\.\d{2})\s*", text, re.I))
    # A damaged case identifier must never merge its address/caption into the
    # preceding recognized row, even when OCR also loses the printed total.
    if len(re.findall(r"\$[\d,]+\.\d{2}", text)) != len(matches):
        raise SourceLayoutError("Orphan sale judgment: case boundary cannot be verified")
    if not matches:
        # Several intentionally published December reports are empty templates
        # with a printed zero total. Require the table body itself to be empty,
        # not merely a zero elsewhere on a damaged/populated page.
        empty = re.search(r"Case\s+Number\s+Amt\s+of\s+Final\s+Address\s+Judgment\s+"
                          r"(?:NO\s+(?:FORECLOSURE\s+)?SALES\s*)?"
                          r"Total\s+Cases\s*:\s*0\s+Page\s+1\s+of\s+1\b", text, re.I)
        if empty:
            return []
        raise SourceLayoutError("No recognized Hernando sale case blocks")
    out = []
    for i, match in enumerate(matches):
        block = text[match.end():matches[i + 1].start() if i + 1 < len(matches) else len(text)]
        # Caption is printed beneath the legal/street lines. Stop at page footer
        # so the following page's heading never contaminates a defendant name.
        body = re.split(r"(?im)^\s*(?:Page\s+\d+\s+of\s+\d+|Total\s+Cases\s*:)", block)[0]
        lines = body.splitlines()
        caption_start = next((n for n, line in enumerate(lines) if _VS.search(line)), None)
        if caption_start is None:
            raise SourceLayoutError("Missing sale caption for " + match[1])
        plaintiff, owners = _parties(" ".join(lines[caption_start:]))
        row = _base("Hernando", match[1].upper(), "foreclosure_sale", source_url)
        row.update(plaintiff=plaintiff, owners=owners, sale_date=_day(sale[1]),
                   judgment_amount=_money(match[2]), property_address=_address(body),
                   case_type="Foreclosure sale", source_record_text=body.strip(),
                   status="cancelled" if re.search(r"\bCANCEL(?:LED|ED)\b", body, re.I) else "scheduled")
        out.append(row)
    return out


def parse_hernando_sales(pdf_bytes, today: date, *, source_url=HERNANDO_URL):
    rows = []
    pages = _pdf_text_pages(pdf_bytes)
    for text, page, method in pages:
        parsed = parse_hernando_sales_text(text, today, source_url=source_url)
        for row in parsed:
            row.update(source_page=page, extraction_method=method,
                       ocr_review_required=method == "ocr")
        rows.extend(parsed)
    total = re.search(r"Total\s+Cases\s*:\s*(\d+)", pages[-1][0], re.I)
    if not total:
        raise SourceLayoutError("Missing printed sale case total")
    if int(total[1]) != len(rows):
        raise SourceLayoutError("Sale case count does not match printed total")
    if len({(row["case_number"], row["sale_date"]) for row in rows}) != len(rows):
        raise SourceLayoutError("Duplicate Hernando sale cases")
    return rows


def parse_osceola(pdf_bytes, today: date, *, source_url=OSCEOLA_URL):
    if not pdf_bytes.startswith(b"%PDF"):
        raise SourceLayoutError("Expected Osceola PDF")
    rows = []
    with pdfplumber.open(io.BytesIO(pdf_bytes)) as pdf:
        if not 1 <= len(pdf.pages) <= 100 or "Scheduled Mortgage Foreclosure Sales" not in (pdf.pages[0].extract_text() or ""):
            raise SourceLayoutError("Missing Osceola report heading")
        for page in pdf.pages:
            for table in page.extract_tables():
                if not table or [_clean(x) for x in table[0]] != ["Sale Date", "Case Number", "Party Name"]:
                    raise SourceLayoutError("Unexpected Osceola table columns")
                for cells in table[1:]:
                    if len(cells) != 3 or not re.fullmatch(r"20\d{2} (?:CA|CC) \d{6} [A-Z]{2}", _clean(cells[1])):
                        raise SourceLayoutError("Unexpected Osceola case row")
                    plaintiff, owners = _parties(cells[2])
                    row = _base("Osceola", _clean(cells[1]), "foreclosure_sale", source_url)
                    row.update(sale_date=_day(_clean(cells[0])), plaintiff=plaintiff, owners=owners,
                               status="scheduled", case_type="Scheduled foreclosure sale: " + row["case_number"].split()[-1],
                               source_record_text=_clean(cells[2]))
                    rows.append(row)
    if not rows:
        raise SourceLayoutError("No Osceola sale rows; verify report layout")
    if len({(r["case_number"], r["sale_date"]) for r in rows}) != len(rows):
        raise SourceLayoutError("Duplicate Osceola sale rows")
    return rows


def parse_sumter(html, today: date, *, source_url=SUMTER_URL):
    soup = BeautifulSoup(html, "html.parser")
    main = soup.select_one("main")
    if main is None or "Foreclosure Sales" not in main.get_text(" ", strip=True):
        raise SourceLayoutError("Missing Sumter foreclosure page")
    labels = main.find_all("label", string="Case Number")
    if not labels:
        raise SourceLayoutError("No Sumter sale cards; verify layout")
    rows = []
    for label in labels:
        card = label.parent.parent
        fields = {x.get_text(" ", strip=True): _clean(x.parent.get_text(" ", strip=True).removeprefix(x.get_text(" ", strip=True))) for x in card.find_all("label")}
        required = {"Case Number", "Sale Date", "Status", "Parties", "Judgement Amount"}
        if not required.issubset(fields) or fields["Status"].lower() not in {"scheduled", "cancelled", "canceled"}:
            raise SourceLayoutError("Missing Sumter fields or unknown status")
        if not re.fullmatch(r"20\d{2}-(?:CA|CC)-\d{6}", fields["Case Number"]):
            raise SourceLayoutError("Invalid Sumter case number")
        plaintiff, owners = _parties(fields["Parties"])
        row = _base("Sumter", fields["Case Number"], "foreclosure_sale", source_url)
        row.update(plaintiff=plaintiff, owners=owners, sale_date=_day(fields["Sale Date"]),
                   status="cancelled" if fields["Status"].lower() in {"cancelled", "canceled"} else "scheduled",
                   judgment_amount=_money(fields["Judgement Amount"]), property_address=fields.get("Address") or None,
                   parcel_id=fields.get("Parcel ID") or None, case_type="Foreclosure sale",
                   source_record_text=fields["Parties"])
        rows.append(row)
    return rows


def discover_hernando_reports(html, today: date, kind="filings", *, base_url=HERNANDO_URL, filings_limit=2):
    """Return only published clerk PDF links; never construct hidden download URLs."""
    if kind not in {"filings", "sales"}:
        raise ValueError("kind must be filings or sales")
    if type(filings_limit) is not int or not 1 <= filings_limit <= 2:
        raise ValueError("filings_limit must be 1 or 2")
    out = {}
    recognized = False
    for a in BeautifulSoup(html, "html.parser").select("a[href]"):
        url = urljoin(base_url, a["href"])
        parsed = urlparse(url)
        path = unquote(parsed.path)
        if parsed.scheme != "https" or parsed.netloc != "hernandoclerk.com" or not path.lower().endswith(".pdf"):
            continue
        link_kind = "filings" if "/Foreclosures Filed By Month/" in path else "sales" if "/Foreclosure Sale Lists/" in path else None
        if link_kind != kind:
            continue
        recognized = True
        path_year = re.search(r"/(20\d{2})/", path)
        if path_year and int(path_year[1]) < (today - timedelta(days=90)).year:
            continue
        # Dates come from the actual linked filename, never a constructed URL.
        name = path.rsplit("/", 1)[-1]
        pattern = r"([A-Za-z]+)\s+(\d{1,2})\s+(20\d{2})" if kind == "sales" else r"([A-Za-z]+)\s+(20\d{2})"
        found = re.search(pattern, name)
        if not found and kind == "filings" and path_year:
            month = re.search(r"\b([A-Za-z]+)\.pdf$", name)
            if month:
                found = re.search(pattern, month[1] + " " + path_year[1])
        if not found:
            raise SourceLayoutError("Unknown Hernando report filename date")
        try:
            when = datetime.strptime(found[0], "%B %d %Y" if kind == "sales" else "%B %Y").date()
        except ValueError as exc:
            raise SourceLayoutError("Invalid Hernando report filename date") from exc
        if kind == "sales" and today <= when <= today + timedelta(days=90):
            out[url] = when
        month_end = when.replace(day=calendar.monthrange(when.year, when.month)[1])
        if kind == "filings" and month_end >= today - timedelta(days=90) and when <= today:
            out[url] = when
    if not recognized:
        raise SourceLayoutError("No published Hernando report links")
    return sorted(out, key=out.get, reverse=kind == "filings")[:filings_limit if kind == "filings" else 10]
