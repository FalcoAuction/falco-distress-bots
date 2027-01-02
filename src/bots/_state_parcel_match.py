"""
Match a deed of trust to its parcel in a county whose free public map layer
republishes the assessor's table in the state's standard assessment schema
(OWNER, ADDRESS, SUBDIV, LOT, DEEDBKPG, APPRAISAL, TAXYR). Wilson and Maury
here; landlord_portfolio_bot reads the same two layers.

  Wilson  Wilson_Parcels, tax year 2027, last updated 2026-12 when checked
          2027-01-01.
  Maury   City of Columbia's Parcels layer, tax year 2025, last updated
          2025-11 when checked 2027-01-01. Its appraisal is over a year
          old; the match carries the tax year so a card can say so.

The rule is the Williamson one (_williamson_parcel_match): a parcel is
accepted only when it is in a borrower's name and one more thing ties it to
this loan:

  owner_and_legal   the parcel's lot is the trust deed's lot and its
                    subdivision carries the trust deed subdivision's first
                    word;
  owner_and_deed    the parcel's last deed is in the trust deed's book, at
                    most six pages before it.

Exactly one parcel must pass. Pure functions; the bot makes the requests.
"""

from __future__ import annotations

import re
from typing import Any, Dict, List, Optional

from ._davidson_parcel_match import _first_word, _quote
from ._williamson_parcel_match import DEED_PAGE_GAP, _words, name_is_borrower

LAYERS = {
    "Wilson": "https://services2.arcgis.com/0lW6bjFI0RIjy5uB/arcgis/rest/services/Wilson_Parcels/FeatureServer/0/query",
    "Maury": "https://services6.arcgis.com/ubRvNDgGwwJuZMcL/arcgis/rest/services/Parcels/FeatureServer/1/query",
}
FIELDS = "PARCELID,GISLINK,OWNER,OWNER2,ADDRESS,SUBDIV,LOT,DEEDBKPG,APPRAISAL,TAXYR,MAILADDR,MAILCITY,ZIP,PT"
_NUMBER_LAST = re.compile(r"^(.*\S)\s+([1-9]\d*[A-Z]?)$")


def _clean(value: Any) -> str:
    return " ".join(str(value or "").split())


def owner_where(borrower: str) -> Optional[str]:
    """Layer filter for one borrower, written 'SURNAME GIVEN' on both the
    Register and the assessor table."""
    words = [_quote(w) for w in _words(borrower)[:2]]
    if len(words) < 2 or len(words[0]) < 2 or len("".join(words)) < 5:
        return None
    like = f"{words[0]} {words[1]}%"
    return f"OWNER LIKE '{like}' OR OWNER2 LIKE '{like}'"


def street_address(row: Dict[str, Any]) -> Optional[str]:
    """'CAIRO BEND RD 8520' -> '8520 CAIRO BEND RD'. None without one house
    number ('LICK CREEK RD N OF', 'FLY HOLLOW RD 5970 -5974')."""
    m = _NUMBER_LAST.match(_clean(row.get("ADDRESS")).upper())
    if not m or re.search(r"\d\s*-\s*$", m.group(1)):
        return None
    return f"{m.group(2)} {m.group(1)}"


def candidates(features: List[Dict[str, Any]], borrowers: List[str]) -> Dict[str, Dict[str, Any]]:
    """Parcels with a house number in a borrower's name, by parcel id."""
    out: Dict[str, Dict[str, Any]] = {}
    for feature in features or []:
        row = feature.get("attributes") or feature
        pid = _clean(row.get("PARCELID") or row.get("GISLINK"))
        if pid and street_address(row) and (name_is_borrower(row.get("OWNER"), borrowers)
                                            or name_is_borrower(row.get("OWNER2"), borrowers)):
            out[pid] = row
    return out


def legal_matches(row: Dict[str, Any], dot: Dict[str, Any]) -> bool:
    word = _first_word(dot.get("subdivision"))
    ours = re.fullmatch(r"0*(\d+[A-Z]?)", _clean(dot.get("lot")).upper())
    theirs = re.fullmatch(r"0*(\d+[A-Z]?)", _clean(row.get("LOT")).upper())
    if not word or not ours or not theirs:
        return False
    return ours.group(1) == theirs.group(1) and bool(re.search(rf"\b{re.escape(word)}\b", _clean(row.get("SUBDIV")).upper()))


def deed_matches(row: Dict[str, Any], dot: Dict[str, Any]) -> bool:
    """DEEDBKPG is 'book/page'; Maury prefixes the book with a letter (R2984)."""
    book, _, page = _clean(row.get("DEEDBKPG")).partition("/")
    book = re.sub(r"\D", "", book)
    ours = re.sub(r"\D", "", str(dot.get("book") or ""))
    try:
        gap = int(dot.get("page")) - int(page)
    except (TypeError, ValueError):
        return False
    return bool(book) and book == ours and 0 <= gap <= DEED_PAGE_GAP


def address_of(row: Dict[str, Any]) -> str:
    street = street_address(row) or ""
    if _clean(row.get("MAILADDR")).upper() == street and _clean(row.get("MAILCITY")):
        # Owner-occupied: the mailing city and ZIP are the property's.
        return f"{street}, {_clean(row['MAILCITY'])}, TN {_clean(row.get('ZIP'))}".strip()
    return f"{street}, TN"


def choose(found: Dict[str, Dict[str, Any]], dot: Dict[str, Any], county: str) -> Optional[Dict[str, Any]]:
    """The one candidate tied to this trust deed, or None."""
    passed = []
    for pid, row in found.items():
        basis = "owner_and_legal" if legal_matches(row, dot) else "owner_and_deed" if deed_matches(row, dot) else None
        if basis:
            passed.append((pid, row, basis))
    if len(passed) != 1:
        return None
    pid, row, basis = passed[0]
    value = row.get("APPRAISAL")
    year = row.get("TAXYR")
    owner = " ".join(x for x in (_clean(row.get("OWNER")), _clean(row.get("OWNER2"))) if x)
    legal = ", ".join(x for x in (f"lot {_clean(row.get('LOT'))}" if _clean(row.get("LOT")) else "",
                                  _clean(row.get("SUBDIV"))) if x)
    return {"basis": basis, "address": address_of(row), "apn": pid, "owner": owner or None, "legal": legal or None,
            "land_use": _clean(row.get("PT")) or None,
            "total_appraisal": float(value) if isinstance(value, (int, float)) and value > 0 else None,
            "appraisal_tax_year": int(year) if isinstance(year, (int, float)) and year else None,
            "prior_appraisal": None, "owner_is_borrower": True, "source_url": LAYERS[county]}
