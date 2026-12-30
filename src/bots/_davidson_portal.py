"""
Parse the Davidson County Register of Deeds subscriber portal
(https://davidsonportal.com, run by Business Information Systems).

Two page types, both under /landrecords/content.php:
  search results   <table id="results">, one <tr id="<instrument>"> per
                   filing: Record Info (instrument), Rec. Date (YYYY/MM/DD),
                   Grantor, Grantee (one name per <br/><br/>), Instrument
                   Type (doc code), Prop. Description, Ext. Desc,
                   Cross-References (links reading "<instrument>-<code>"),
                   Consideration, Image.
  instrument page  ?searchType=details&inst_num=<instrument>&embedded=1.
                   Unlabelled tables told apart by their header row: Index
                   Status..Consideration, Grantors/Grantees, Lot..Parcel,
                   Public Remarks, Cross-Ref Information.

An Appointment of Substitute Trustee (code APTSUBTR) lists the borrower(s)
and the lender or servicer as grantors and the new trustee as grantee, and
its results row already links the deed of trust (code DOT). The deed of
trust's page gives the borrowers, the lender, the recorded consideration
(the loan amount) and the lot and subdivision. Neither page carries a
street address, and Parcel is usually blank.

Pure functions only; no network. The bot wraps these.
"""

from __future__ import annotations

import re
from datetime import datetime
from typing import Any, Dict, List, Optional

from bs4 import BeautifulSoup

BASE = "https://davidsonportal.com"
LAND = BASE + "/landrecords"

# Doc codes on the search form (instDocType[$k][<code>]).
APPOINTMENT_CODES = ("APTSUBTR", "APTSUBTRMD")
# A cross reference that is the loan itself, in order of preference. DOTASSN,
# DOTMODAGR, DOTAMEND and the rest act on a loan; they are not the loan.
LOAN_CODES = ("DOT", "DOT-TB")
LOAN_DOC = re.compile(r"^\s*(?:DOT(?:-TB)?|DEED OF TRUST)\s*$", re.I)

_XREF = re.compile(r"^(\d{6,})-([A-Z0-9-]+)$")


def _clean(value: str) -> str:
    return re.sub(r"\s+", " ", (value or "").replace("\xa0", " ")).strip()


def _text(node) -> str:
    return _clean(node.get_text(" ")) if node else ""


def _lines(cell) -> List[str]:
    return [p for p in (_clean(part) for part in cell.get_text("\n").split("\n")) if p] if cell else []


def _iso(value: str, fmt: str) -> Optional[str]:
    try:
        return datetime.strptime(_clean(value), fmt).date().isoformat()
    except ValueError:
        return None


def _money(value: str) -> Optional[float]:
    try:
        amount = float(_clean(value).replace(",", "").replace("$", ""))
        return amount if amount > 0 else None
    except ValueError:
        return None


def is_search_page(page_html: str) -> bool:
    """True for the signed-in land records page, with or without results. A
    page that is neither is a sign-in redirect or an error."""
    return 'id="results"' in (page_html or "") or "davidson_form" in (page_html or "")


def search_form(start_mdy: str, end_mdy: str, codes=APPOINTMENT_CODES) -> List[tuple]:
    """The search form's fields for a recorded-date range and doc codes. The
    portal answers HTTP 500 unless at least one instrument group is sent, even
    when Doc Type mode ignores it; the page's own script ticks them all."""
    blank = ("party_type", "grantor_last_name", "grantor_first_name", "grantee_last_name", "grantee_first_name",
             "both_last_name", "both_first_name", "Lot", "Unit", "SubName", "Block", "Acres", "Parcel",
             "inst_num", "booknum", "pagenum")
    fields = [("searchType", "davidson"), ("show_pick_list", "on"), ("search_type", "Both")]
    fields += [(name, "") for name in blank]
    fields += [("start_date", start_mdy), ("end_date", end_mdy), ("startamt", ""), ("endamt", ""),
               ("InstGroupSelect", "DocType"), ("instType[ALL]", "ALL")]
    # "$k" is literal: the portal's own field names carry an unfilled template key.
    fields += [(f"instDocType[$k][{code}]", code) for code in codes]
    return fields


def parse_results(page_html: str) -> List[Dict[str, Any]]:
    """Rows of a search. [] if the results table is missing or empty."""
    soup = BeautifulSoup(page_html or "", "html.parser")
    table = soup.find("table", id="results")
    body = table.find("tbody") if table else None
    if body is None:
        return []
    rows: List[Dict[str, Any]] = []
    for tr in body.find_all("tr"):
        cells = tr.find_all("td")
        if len(cells) < 9:
            continue
        instrument = _text(cells[0])
        if not re.fullmatch(r"\d{6,}", instrument):
            continue
        xrefs = []
        for link in cells[7].find_all("a"):
            m = _XREF.match(_text(link))
            if m:
                xrefs.append({"instrument": m.group(1), "code": m.group(2)})
        rows.append({
            "instrument": instrument,
            "recorded": _iso(_text(cells[1]), "%Y/%m/%d"),
            "grantors": _lines(cells[2]),
            "grantees": _lines(cells[3]),
            "code": _text(cells[4]),
            "description": _text(cells[5]) or None,
            "xrefs": xrefs,
            "consideration": _money(_text(cells[8])),
        })
    return rows


def _grids(soup) -> List[List[List[Any]]]:
    """Every leaf table as rows of cells."""
    return [[tr.find_all("td") for tr in t.find_all("tr")] for t in soup.find_all("table") if t.find("table") is None]


def _under(grids, first_label: str):
    """(header texts, rows below it) for the table whose header row starts
    with first_label."""
    for rows in grids:
        for i, cells in enumerate(rows):
            if cells and _text(cells[0]) == first_label:
                return [_text(c) for c in cells], rows[i + 1:]
    return [], []


def parse_detail(page_html: str) -> Dict[str, Any]:
    """Fields from an instrument page. Missing fields come back as None."""
    grids = _grids(BeautifulSoup(page_html or "", "html.parser"))

    def first_row(label: str) -> Dict[str, Optional[str]]:
        heads, below = _under(grids, label)
        values = [_text(c) for c in below[0]] if below else []
        return {h: (values[i] or None) if i < len(values) else None for i, h in enumerate(heads)}

    index = first_row("Index Status")
    legal = first_row("Lot")
    _, party_rows = _under(grids, "Grantors")
    parties = party_rows[0] if party_rows else []
    xrefs = []
    _, xref_rows = _under(grids, "Doc Type")
    for cells in xref_rows:
        if len(cells) < 6:
            continue
        m = _XREF.match(_text(cells[4]))
        if m:
            xrefs.append({"instrument": m.group(1), "code": m.group(2), "doc_type": _text(cells[0]) or None,
                          "recorded": _iso(_text(cells[5]), "%m/%d/%Y")})
    return {
        "instrument": index.get("Instrument #"),
        "doc_type": index.get("Instrument Type"),
        "recorded": _iso(index.get("Recording Date") or "", "%m/%d/%Y"),
        "consideration": _money(index.get("Consideration") or ""),
        "grantors": _lines(parties[0]) if len(parties) > 0 else [],
        "grantees": _lines(parties[1]) if len(parties) > 1 else [],
        "lot": legal.get("Lot"),
        "unit": legal.get("Unit"),
        "block": legal.get("Block"),
        "subdivision": legal.get("Subdivision"),
        "acres": legal.get("Acres"),
        "parcel_id": legal.get("Parcel"),
        "xrefs": xrefs,
    }


def detail_url(instrument: str) -> str:
    return f"{LAND}/content.php?searchType=details&inst_num={instrument}&embedded=1"


def deed_of_trust_ref(row: Dict[str, Any]) -> Optional[Dict[str, str]]:
    """The cross reference that is the loan: a DOT, else a DOT-TB."""
    for code in LOAN_CODES:
        for x in row.get("xrefs") or []:
            if x.get("code") == code:
                return x
    return None
