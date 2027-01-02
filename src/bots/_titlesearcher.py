"""
Parse TitleSearcher (https://www.titlesearcher.com, run by Business
Information Systems), the Register of Deeds index for about fifty Tennessee
counties on one account.

Three page types:
  name search      nameSearch.php. One line per indexed name with a hit
                   count: <a name="..." href="nameSearch.php?expand=1&
                   paysearchexpandclick=1&lastName=...">, then "(N hits)".
                   Free. There is no search by document type alone, so
                   appointments are found by the substitute trustee's name.
  opened name      the same address followed by a confirmation page ("Your
                   account will be billed $0.25 for viewing the details
                   of ..."), then a table: Details, Date and B-P/Inst #,
                   Type, Legal Description, Grantor/Debtor, Grantee/Secured
                   Party, Cross-Refs, Image. Pay-as-you-go bills once per
                   name opened, however many filings it holds.
  instrument page  viewDetails.php?instNum=&year=. File Date, Doc Type,
                   Mort $ (the loan amount on a trust deed), Book# and
                   Page#, Grantor(s), Grantee(s), cross references and the
                   subdivision, lot, section and block. No charge was asked
                   for it on 2026-12-31.

An appointment (type AT) lists the borrower and the lender as grantors and
the new trustee as grantee, and links the trust deed (TD) it forecloses.
Neither page carries a street address.

Pure functions only; no network. The bot wraps these.
"""

from __future__ import annotations

import re
from typing import Any, Dict, List, Optional
from urllib.parse import parse_qs, unquote_plus, urlsplit

from bs4 import BeautifulSoup

from ._davidson_portal import _clean, _iso, _lines, _money, _text

BASE = "https://www.titlesearcher.com"
APPOINTMENT_TYPE = "AT"
LOAN_TYPES = ("TD",)
LOAN_DOC = re.compile(r"^\s*(?:TD|TRUST DEED|DEED OF TRUST)\s*$", re.I)

# A name on the index that is a foreclosure trustee and not a person who
# happens to share a search word ("WILSON COURTNEY R").
_TRUSTEE_NAME = re.compile(r"\((?:SUB|SUC)\.? ?TR(?:USTEE)?\)|\b(?:LLC|PLLC|LLP|PC|PA|P A|INC|CORP|LAW|GROUP|"
                           r"ASSOCIATES|SOLUTIONS|RECON|SERVICES|TRUSTEE)\b", re.I)
_HITS = re.compile(r"\((\d+)\s+hits?\)", re.I)
_BILLED = re.compile(r"will be billed\s*\$\s*(\d+(?:\.\d+)?)", re.I)
# Maury letters its books ("R3081-1413"); Williamson and Wilson do not.
_BOOK_PAGE = re.compile(r"(?<![A-Z0-9])([A-Z]{0,2}\d{1,6})-(\d{1,5})\b")
_XREF = re.compile(r"^([A-Z]{1,6})-\s*([A-Z]{0,2}\d{1,6})-(\d{1,5})$")


def signed_in(page_html: str) -> bool:
    return "logout=1" in (page_html or "")


def csrf_token(page_html: str) -> Optional[str]:
    node = BeautifulSoup(page_html or "", "html.parser").find("input", attrs={"name": "csrf_token"})
    return (node.get("value") or None) if node else None


def search_params(name: str, start_mdy: str, end_mdy: str, itype: str = APPOINTMENT_TYPE) -> Dict[str, str]:
    """Name search for appointments of trustee in a recorded-date range. Each
    county has its own code for the document type."""
    return {"nameType": "2", "searchType": "PA", "indexType": "BOTH", "p1": name, "p2": "",
            "startDate": start_mdy, "endDate": end_mdy, "itype": itype, "executeSearch": "Execute Search"}


def open_params(index_name: str, rate: Optional[float] = None) -> Dict[str, str]:
    """Open one name of the last search. With a rate, the confirmed request."""
    params = {"expand": "1", "paysearchexpandclick": "1", "lastName": index_name, "firstName": ""}
    if rate is not None:
        params.update(confirmtext="", confirmed="Continue", confirm_ppcrate=f"{rate:.2f}")
    return params


def is_trustee_name(index_name: str) -> bool:
    return bool(_TRUSTEE_NAME.search(index_name or ""))


def parse_names(page_html: str) -> Optional[List[Dict[str, Any]]]:
    """[{name, hits}] from a name search. None when the page is not a search
    result at all (signed out, an error)."""
    if "Your search found" not in (page_html or ""):
        return None
    soup = BeautifulSoup(page_html, "html.parser")
    out: List[Dict[str, Any]] = []
    for link in soup.find_all("a", href=re.compile(r"paysearchexpandclick=1")):
        query = parse_qs(urlsplit(link["href"]).query, keep_blank_values=True)
        name = _clean((query.get("lastName") or [""])[0]) or _clean(unquote_plus(link.get("name") or ""))
        row = link.find_parent("tr")
        hits = _HITS.search(_text(row)) if row else None
        if name and not any(o["name"] == name for o in out):
            out.append({"name": name, "hits": int(hits.group(1)) if hits else 0})
    return out


def billed_rate(page_html: str) -> Optional[float]:
    """The charge a confirmation page asks to make, or None when the page is
    not a confirmation."""
    m = _BILLED.search(_clean(BeautifulSoup(page_html or "", "html.parser").get_text(" ")))
    return float(m.group(1)) if m else None


def _ref(href: str) -> Dict[str, Optional[str]]:
    query = parse_qs(urlsplit(href or "").query)
    return {"instrument": (query.get("instNum") or [None])[0], "year": (query.get("year") or [None])[0]}


def parse_rows(page_html: str) -> List[Dict[str, Any]]:
    """Filings in an opened name (or a book and page search)."""
    soup = BeautifulSoup(page_html or "", "html.parser")
    rows: List[Dict[str, Any]] = []
    for tr in soup.find_all("tr"):
        cells = tr.find_all("td", recursive=False)
        if len(cells) < 7:
            continue
        details = cells[0].find("a", href=re.compile(r"viewDetails\.php"))
        if details is None or _text(details) != "Details":
            continue
        ref = _ref(details["href"])
        stamp = _text(cells[1])
        date = re.search(r"\d{1,2}/\d{1,2}/\d{4}", stamp)
        book = _BOOK_PAGE.search(stamp[date.end():] if date else stamp)
        xrefs = []
        for link in cells[6].find_all("a", href=re.compile(r"viewDetails\.php")):
            m = _XREF.match(_text(link).replace(" ", ""))
            if m:
                xrefs.append({**_ref(link["href"]), "code": m.group(1), "book": m.group(2), "page": m.group(3)})
        if not ref["instrument"] or any(r["instrument"] == ref["instrument"] for r in rows):
            continue
        rows.append({
            "instrument": ref["instrument"], "year": ref["year"],
            "recorded": _iso(date.group(0), "%m/%d/%Y") if date else None,
            "book": book.group(1) if book else None, "page": book.group(2) if book else None,
            "code": _text(cells[2]),
            "description": _text(cells[3]) or None,
            "grantors": [_text(s) for s in cells[4].find_all("span") if _text(s)] or _lines(cells[4]),
            "grantees": [_text(s) for s in cells[5].find_all("span") if _text(s)] or _lines(cells[5]),
            "xrefs": xrefs,
        })
    return rows


def _cell_after(soup, label: str, index: int) -> List[str]:
    """Lines of the index-th cell in the row under the cell reading label."""
    head = next((td for td in soup.find_all("td") if _text(td) == label), None)
    row = head.find_parent("tr").find_next_sibling("tr") if head else None
    cells = row.find_all("td", recursive=False) if row else []
    return _lines(cells[index]) if index < len(cells) and cells[index].find("table") is None else []


def parse_detail(page_html: str) -> Dict[str, Any]:
    """Fields from an instrument page. Missing fields come back as None."""
    soup = BeautifulSoup(page_html or "", "html.parser")
    text = _clean(soup.get_text(" "))

    def grab(pattern: str) -> Optional[str]:
        m = re.search(pattern, text)
        return _clean(m.group(1)) or None if m else None

    legal: Dict[str, Optional[str]] = {}
    xrefs: List[Dict[str, Any]] = []
    for table in soup.find_all("table"):
        if table.find("table") is not None:
            continue
        grid = [[_text(td) for td in tr.find_all("td")] for tr in table.find_all("tr")]
        for i, heads in enumerate(grid):
            if heads[:1] == ["DISTRICT"] and i + 1 < len(grid):
                legal = {h: (grid[i + 1][n] or None) if n < len(grid[i + 1]) else None for n, h in enumerate(heads)}
            if "XRef Type" in heads:
                for cells in grid[i + 1:]:
                    if len(cells) >= 6 and re.fullmatch(r"\d{5,}", cells[1]):
                        xrefs.append({"instrument": cells[1], "year": cells[2] or None, "code": cells[3],
                                      "book": cells[4] or None, "page": cells[5] or None})
    return {
        "instrument": grab(r"Detail Information for Instrument #\s*(\d+)"),
        "doc_type": grab(r"Doc Type:\s*(.*?)\s*Lien Amt"),
        "recorded": _iso(grab(r"File Date:\s*(\d{1,2}/\d{1,2}/\d{4})") or "", "%m/%d/%Y"),
        "consideration": _money(grab(r"Mort\s*\$\s*([\d,]+(?:\.\d+)?)") or ""),
        "book": grab(r"Book#\s*([A-Z]{0,2}\d+)"), "page": grab(r"Page#\s*(\d+)"),
        "grantors": _cell_after(soup, "Grantor(s)", 0),
        "grantees": _cell_after(soup, "Grantor(s)", 1),
        "lot": legal.get("LOT"), "unit": None, "block": legal.get("BLOCK"), "section": legal.get("SECTION"),
        "subdivision": legal.get("SUBDIVISION"), "acres": legal.get("ACRES"),
        "xrefs": xrefs,
    }


def deed_of_trust_ref(row: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """The cross reference that is the loan."""
    for x in row.get("xrefs") or []:
        if x.get("code") in LOAN_TYPES and x.get("instrument"):
            return x
    return None
