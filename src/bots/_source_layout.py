"""Read one public table (HTML, CSV, XLSX, PDF, JSON or an ArcGIS layer) into
staging leads by a fixed column mapping.

src.bots.new_source proposes the mapping; the draft bots it writes hold one
Layout and call collect(). The layout is checked on every read, the way
_hamilton_assessor_file.py does it: the known header must be there, and the
number of rows must be in the range seen when the source was added. Anything
else raises LayoutChanged, which _alert.py reports the same day. A moved
column must stop the read, never put one field's value under another's name.

Rules the mapping follows:
  * A lender or trustee is never staged as the owner of a foreclosure
    (the guard in _register_index.py).
  * A code case never gives a sale date.
  * A passed sale date is not staged. Nothing here says a sale was held.
  * Two rows with one id that disagree are both left out.

Messages name columns and counts, never a row's contents: job logs are public.
"""

from __future__ import annotations

import csv
import io
import json
import re
import zipfile
from collections import Counter
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple
from urllib.parse import urlencode

from ._base import LeadPayload
from ._hamilton_assessor_file import LayoutChanged
from ._register_index import canonical_county, is_institution

FORMATS = ("html", "csv", "xlsx", "pdf", "json", "arcgis")
KIND_DISTRESS = {"foreclosure": "TRUSTEE_NOTICE", "tax_sale": "TAX_LIEN", "code": "CODE_VIOLATION", "probate": "PROBATE"}
KINDS = (*KIND_DISTRESS, "parcels")
ARCGIS_PAGE = 1000
MAX_BYTES = 60_000_000
ALL_COUNTIES = "all"

Row = Dict[str, str]


class SourceRefused(RuntimeError):
    """The site refused the shared agent, or asked for a login."""


@dataclass(frozen=True)
class Layout:
    format: str
    columns: Tuple[str, ...]             # the header, in order, when the source was added
    mapping: Dict[str, str]              # field -> column (see FIELDS in new_source)
    kind: str
    county: str                          # a Tennessee county, or "all" for a list with a county column
    row_range: Tuple[int, int]           # rows expected in one read
    keep: Dict[str, Tuple[str, ...]] = field(default_factory=dict)   # column -> values that count
    where: str = "1=1"                   # ArcGIS filter


# ── Bytes to rows ───────────────────────────────────────────────────────────


def text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    return re.sub(r"\s+", " ", str(value)).strip()


def _html_tables(content: bytes) -> List[List[List[str]]]:
    from bs4 import BeautifulSoup

    out = []
    for table in BeautifulSoup(content, "html.parser").find_all("table"):
        rows = []
        for tr in table.find_all("tr"):
            if tr.find_parent("table") is not table:
                continue                 # a nested table is read on its own
            cells = []
            for cell in tr.find_all(["td", "th"], recursive=False):
                stamp = cell.find("time")
                value = (stamp.get("datetime") or "")[:10] if stamp else ""
                shown = text(cell.get_text(" ", strip=True)).strip("▲▼ ")
                cells.append(value if re.fullmatch(r"\d{4}-\d\d-\d\d", value) else shown)
            if any(cells):
                rows.append(cells)
        if rows:
            out.append(rows)
    return out


def _csv_rows(content: bytes) -> List[List[str]]:
    try:
        body = content.decode("utf-8-sig")
    except UnicodeDecodeError:
        body = content.decode("latin-1")
    first = body[:20000]
    delimiter = max(",\t|;", key=lambda d: first.count(d))
    return [[text(c) for c in row] for row in csv.reader(io.StringIO(body, newline=""), delimiter=delimiter) if any(c.strip() for c in row)]


def _pdf_rows(content: bytes) -> List[List[str]]:
    import pdfplumber

    rows: List[List[str]] = []
    with pdfplumber.open(io.BytesIO(content)) as pdf:
        for page in pdf.pages:
            for table in page.extract_tables() or []:
                rows += [[text(c) for c in row] for row in table if any(text(c) for c in row)]
    return rows


def record_list(data: Any) -> Optional[List[dict]]:
    """The longest list of objects in a JSON document, two levels deep."""
    found = []
    level = [data]
    for _ in range(3):
        after = []
        for node in level:
            if isinstance(node, list) and node and all(isinstance(x, dict) for x in node):
                found.append(node)
            elif isinstance(node, dict):
                after += list(node.values())
        level = after
    return max(found, key=len) if found else None


def _records_grid(records: Sequence[dict], columns: Optional[Sequence[str]] = None) -> List[List[str]]:
    names = list(columns or dict.fromkeys(k for r in records for k, v in r.items() if not isinstance(v, (dict, list))))
    return [names] + [[text(r.get(n)) for n in names] for r in records]


def arcgis_page(content: bytes) -> dict:
    """One query answer. An error inside an HTTP 200 is not an empty layer."""
    data = json.loads(content)
    error = data.get("error") if isinstance(data, dict) else None
    if error:
        code = error.get("code") if isinstance(error, dict) else None
        if code in (401, 403, 498, 499):
            raise SourceRefused(f"the layer asks for a login (code {code})")
        raise RuntimeError(f"the layer answered with an error (code {code})")
    if not isinstance(data, dict) or not isinstance(data.get("features"), list):
        raise LayoutChanged("the answer is not an ArcGIS feature list")
    return data


def grids(fmt: str, content: bytes) -> List[List[List[str]]]:
    """Every table in the file as rows of text, headers included."""
    if fmt == "html":
        return _html_tables(content)
    if fmt == "csv":
        return [_csv_rows(content)]
    if fmt == "pdf":
        return [_pdf_rows(content)]
    if fmt == "xlsx":
        from .montgomery_tax_sale_bot import read_xlsx

        try:
            return [[[text(c) for c in row] for row in read_xlsx(content)]]
        except (zipfile.BadZipFile, KeyError) as exc:
            raise LayoutChanged(f"unreadable spreadsheet ({type(exc).__name__})")
    if fmt == "arcgis":
        data = arcgis_page(content)
        dates = {f["name"] for f in data.get("fields") or [] if f.get("type") == "esriFieldTypeDate"}
        records = [{k: epoch_day(v) if k in dates else v for k, v in (f.get("attributes") or {}).items()} for f in data["features"]]
        return [_records_grid(records, [f["name"] for f in data.get("fields") or []] or None)]
    if fmt == "json":
        records = record_list(json.loads(content))
        return [_records_grid(records)] if records else []
    raise ValueError(f"unknown format {fmt!r}")


def epoch_day(value: Any) -> Any:
    """ArcGIS dates are milliseconds since 1970."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return value
    try:
        return (datetime(1970, 1, 1) + timedelta(milliseconds=value)).date().isoformat()
    except OverflowError:
        return None


def rows_under(grid: Sequence[Sequence[str]], columns: Sequence[str]) -> Optional[Tuple[List[Row], int]]:
    """Rows below the known header and how many did not fit it. None when the
    header is not there. Repeats of the header on later pages are dropped."""
    wanted = [text(c) for c in columns]
    header = lambda row: ([text(c) for c in row] + [""] * len(wanted))[:max(len(wanted), len(row))]
    at = next((i for i, row in enumerate(grid) if header(row) == wanted), None)
    if at is None:
        return None
    rows, misfit = [], 0
    for raw in grid[at + 1:]:
        row = [text(c) for c in raw]
        if header(row) == wanted:
            continue
        # Spreadsheets drop empty cells at the end of a row; other formats do not.
        if len(row) > len(wanted) and any(row[len(wanted):]) or len(row) < max(2, len(wanted) // 2):
            misfit += 1
            continue
        rows.append(dict(zip(wanted, row + [""] * (len(wanted) - len(row)))))
    return rows, misfit


def read_rows(content: bytes, layout: Layout) -> List[Row]:
    """The rows of the known table. Raises LayoutChanged for any other header."""
    try:
        tables = grids(layout.format, content)
    except (json.JSONDecodeError, csv.Error) as exc:
        raise LayoutChanged(f"unreadable {layout.format} ({type(exc).__name__})")
    if layout.format in ("json", "arcgis"):
        # Object keys have no order, and an empty answer carries no header.
        names = {c for grid in tables for c in (grid[0] if grid else [])}
        if not tables or all(len(g) < 2 for g in tables) and not names:
            return []
        missing = sorted(set(layout.columns) - names)
        needed = set(layout.mapping.values()) | set(layout.keep)
        if needed & set(missing) or len(missing) > len(layout.columns) / 2:
            raise LayoutChanged(f"columns missing: {', '.join(missing)}")
        return [dict(zip(grid[0], row)) for grid in tables for row in grid[1:]]
    found = [r for r in (rows_under(grid, layout.columns) for grid in tables) if r is not None]
    if not found:
        seen = max((row for grid in tables for row in grid[:3]), key=lambda r: len(set(map(text, r)) & set(layout.columns)), default=[])
        missing = sorted(set(layout.columns) - {text(c) for c in seen})
        raise LayoutChanged(f"columns changed; missing: {', '.join(missing[:12]) or 'none, but the order moved'}")
    rows, misfit = [r for part, _ in found for r in part], sum(m for _, m in found)
    if misfit > max(2, 0.1 * (len(rows) + misfit)):
        raise LayoutChanged(f"{misfit} of {len(rows) + misfit} rows do not fit the {len(layout.columns)} known columns")
    return rows


# ── Values ──────────────────────────────────────────────────────────────────

_DATES = (
    (re.compile(r"\b(\d{4})-(\d{1,2})-(\d{1,2})(?!\d)"), "ymd"),
    (re.compile(r"\b(\d{1,2})[/-](\d{1,2})[/-](\d{4}|\d{2})(?!\d)"), "mdy"),
)
_MONTH = re.compile(r"\b([A-Za-z]{3,9})\.?\s+(\d{1,2})(?:st|nd|rd|th)?,?\s+(\d{4})\b|\b(\d{1,2})[- ]([A-Za-z]{3,9})[- ,]+(\d{4})\b")
_MONTHS = {m: i for i, m in enumerate("jan feb mar apr may jun jul aug sep oct nov dec".split(), 1)}


def to_date(value: Any) -> Optional[str]:
    """ISO day from a printed US date, an ISO date or a spreadsheet day number."""
    s = text(value)
    try:
        for pattern, order in _DATES:
            if m := pattern.search(s):
                a, b, c = (int(x) for x in m.groups())
                y, mo, d = (a, b, c) if order == "ymd" else (c + 2000 if c < 100 else c, a, b)
                return date(y, mo, d).isoformat()
        if m := _MONTH.search(s):
            name, d, y = (m[1], m[2], m[3]) if m[1] else (m[5], m[4], m[6])
            month = _MONTHS.get(name[:3].lower())
            return date(int(y), month, int(d)).isoformat() if month else None
        if re.fullmatch(r"[2-6]\d{4}(\.\d+)?", s):
            return (date(1899, 12, 30) + timedelta(days=int(float(s)))).isoformat()
    except ValueError:
        pass
    return None


def to_money(value: Any) -> Optional[float]:
    s = text(value)
    m = re.fullmatch(r"\$?\s*(\d[\d,]*(?:\.\d+)?)", s)
    return float(m[1].replace(",", "")) if m else None


ROW_NUMBER = re.compile(r"^(objectid|fid|oid|globalid)$", re.I)     # differs on every copy of a row
HOUSE_NUMBER = re.compile(r"^0*[1-9]\d*[A-Za-z]?(?:-\d+)?\s+\S+")


def address_of(row: Row, mapping: Dict[str, str], county: str) -> Optional[str]:
    street = text(row.get(mapping.get("property_address", "")))
    if not street:
        return None
    if re.search(r"\b(TN|Tennessee)\b\.?,?\s*(\d{5})?", street, re.I):
        return street
    zip_code = text(row.get(mapping.get("zip", "")))[:5]
    tail = f" {zip_code}" if re.fullmatch(r"3[78]\d{3}", zip_code) else ""
    if "city" not in mapping:
        # The city may already be in the street text; the county is what is known.
        return f"{street}, {county} County, TN{tail}"
    city = text(row.get(mapping["city"]))
    return f"{street}, {city}, TN{tail}" if city else f"{street}, {county} County, TN{tail}"


def build(rows: Sequence[Row], layout: Layout, source: str, source_url: str, make_key, today: date) -> Tuple[List[LeadPayload], Counter]:
    """Leads from the rows, and a count of every row left out and why."""
    m, counts = layout.mapping, Counter(rows=len(rows))
    get = lambda row, name: text(row.get(m[name])) if name in m else ""
    by_id: Dict[str, List[Row]] = {}
    for row in rows:
        if any(text(row.get(col)).casefold() not in {v.casefold() for v in values} for col, values in layout.keep.items()):
            counts["not_kept"] += 1
            continue
        ident = get(row, "lead_id")
        if not ident:
            counts["no_id"] += 1
            continue
        copies = by_id.setdefault(ident, [])
        if row not in copies:
            copies.append(row)
    leads: List[LeadPayload] = []
    for ident, copies in by_id.items():
        if len({tuple(v for k, v in r.items() if not ROW_NUMBER.match(k)) for r in copies}) > 1:
            counts["conflicting_id"] += 1
            continue
        row = copies[0]
        if get(row, "state") and get(row, "state").upper() not in ("TN", "TENNESSEE"):
            counts["other_state"] += 1
            continue
        county = layout.county
        if "county" in m:
            try:
                county = canonical_county(get(row, "county"))
            except ValueError:
                counts["unknown_county"] += 1
                continue
            if layout.county not in (ALL_COUNTIES, county):
                counts["other_county"] += 1
                continue
        sale = None if layout.kind in ("code", "parcels") else to_date(get(row, "trustee_sale_date"))
        if "trustee_sale_date" in m and get(row, "trustee_sale_date") and not sale:
            counts["unread_sale_date"] += 1
        if sale and sale < today.isoformat():
            counts["past_sale_not_staged"] += 1
            continue
        address = address_of(row, m, county)
        if address is None and layout.kind != "probate":
            counts["no_address"] += 1
            continue
        owner = get(row, "owner_name_records") or None
        raw: Dict[str, Any] = {"source": source, "state": "TN", "row": {c: row.get(c, "") for c in layout.columns}}
        if owner and layout.kind == "foreclosure" and is_institution(owner):
            counts["lender_not_staged_as_owner"] += 1
            raw["owner_not_established"] = True
            owner = None
        if "parcel" in m:
            raw["parcel_id"] = get(row, "parcel")
        note = [f"{layout.kind.replace('_', ' ')} record {ident}"]
        note += [f"{name.replace('_', ' ')}: {get(row, name)}" for name in ("description", "status", "record_date", "amount") if get(row, name)]
        leads.append(LeadPayload(
            bot_source=source, pipeline_lead_key=make_key(source, ident), property_address=address, county=county,
            # A probate row names the person who died, who is the owner of record and not a contact.
            owner_name_records=owner, full_name=owner if layout.kind == "probate" else None,
            property_value=to_money(get(row, "property_value")), mortgage_balance=to_money(get(row, "mortgage_balance")),
            trustee_sale_date=sale, distress_type=KIND_DISTRESS.get(layout.kind), admin_notes=" · ".join(note),
            raw_payload=raw, source_url=source_url))
    counts["leads"] = len(leads)
    return leads, counts


# ── The daily read ──────────────────────────────────────────────────────────


def check_response(res: Any) -> bytes:
    if res is None:
        raise RuntimeError("no answer from the source")
    if res.status_code in (401, 403, 429):
        raise SourceRefused(f"HTTP {res.status_code}: the site refused the shared agent")
    if res.status_code != 200:
        raise RuntimeError(f"HTTP {res.status_code} from the source")
    if len(res.content) > MAX_BYTES:
        raise RuntimeError("the file is larger than this reader accepts")
    return res.content


def arcgis_query(url: str, where: str, offset: int = 0, size: int = ARCGIS_PAGE, order: str = "") -> str:
    params = {"where": where, "outFields": "*", "returnGeometry": "false", "resultOffset": offset, "resultRecordCount": size, "f": "json"}
    if order:
        params["orderByFields"] = order
    return url.split("?")[0].rstrip("/").removesuffix("/query") + "/query?" + urlencode(params)


def merge_arcgis(pages: Sequence[bytes]) -> bytes:
    first = arcgis_page(pages[0])
    features = [f for page in pages for f in arcgis_page(page)["features"]]
    return json.dumps({"fields": first.get("fields"), "features": features}).encode()


def fetch_all(fetch, url: str, layout_format: str, where: str, max_rows: int) -> bytes:
    """The whole source: one request, or every page of an ArcGIS layer.
    fetch(url) returns a response. Raises rather than returning part of it."""
    if layout_format != "arcgis":
        return check_response(fetch(url))
    pages, got, order = [], 0, ""
    while True:
        page = check_response(fetch(arcgis_query(url, where, got, order=order)))
        data = arcgis_page(page)
        if not pages:
            # Pages are only stable in a fixed order, so page by the row number.
            order = next((f["name"] for f in data.get("fields") or [] if f.get("type") == "esriFieldTypeOID"), "")
            if order and data.get("exceededTransferLimit"):
                page = check_response(fetch(arcgis_query(url, where, 0, order=order)))
                data = arcgis_page(page)
        pages.append(page)
        got += len(data["features"])
        if not data.get("exceededTransferLimit"):
            return merge_arcgis(pages)
        if not data["features"] or not order:
            raise RuntimeError("the layer did not return every page")
        if got >= max_rows:
            raise RuntimeError(f"more than {max_rows} rows; narrow the ArcGIS filter")


def check_volume(count: int, layout: Layout) -> None:
    """No rows under a known header is a quiet source (reported as
    zero_yield). A count far from normal is a cut-off or changed one."""
    low, high = layout.row_range
    if count and not low <= count <= high:
        raise LayoutChanged(f"{count} rows; {low} to {high} expected")


def collect(bot: Any, url: str, layout: Layout) -> List[LeadPayload]:
    """What a draft bot's scrape() returns. Counts go to bot.door_counts."""
    content = fetch_all(bot.fetch, url, layout.format, layout.where, layout.row_range[1])
    rows = read_rows(content, layout)
    check_volume(len(rows), layout)
    leads, counts = build(rows, layout, bot.name, url, bot.make_lead_key, datetime.now(timezone.utc).date())
    bot.door_counts = {k: v for k, v in counts.items() if k not in ("rows", "leads") and v}
    return leads


def any_volume(layout: Layout) -> Layout:
    """The same layout for a short fixture."""
    return replace(layout, row_range=(0, 10**9))
