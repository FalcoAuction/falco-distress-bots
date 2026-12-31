"""
Match a Williamson County deed of trust to its parcel, from two free public
map layers that republish the county assessor's parcel table (the same two
williamson_assessor_bot reads):

  City of Brentwood, Hosted/CountyParcels: every parcel in the county with
  its owner, street and last deed book and page. Loaded 2025-04-07, so its
  value is the old appraisal and is kept only as prior_appraisal.

  City of Franklin, Maps/IDT layer 4: Franklin and Grassland, refreshed
  monthly, with the current total market value and the legal description.

The Register gives the borrower, the trust deed's book and page and the
subdivision and lot. A parcel is accepted only when it is in a borrower's
name and one more thing ties it to this loan:

  owner_and_legal   the Franklin layer's legal description carries the same
                    lot number and the subdivision's first word;
  owner_and_deed    the parcel's last deed is in the trust deed's book, at
                    most six pages before it (a purchase-money loan is
                    recorded right behind its deed).

Exactly one parcel must pass. A borrower with one parcel and nothing else
to check it against is a guess and is not matched, and a parcel already
sold out of the borrower's name is never returned. Outside the Franklin
layer there is no current value, so total_appraisal stays None.

Pure functions; the bot makes the two requests.
"""

from __future__ import annotations

import re
from typing import Any, Dict, List, Optional

from ._davidson_parcel_match import _COMPANY, _close, _first_word, _letters, _quote
from .williamson_assessor_bot import BRENTWOOD, FRANKLIN

COUNTY_FIELDS = ("parcel_id,prop_stree,owner1,owner2,deed_book,deed_page,total_valu,own_street,own_city,"
                 "own_state,own_zip,prop_type")
FRANKLIN_FIELDS = "PARCEL_ID,LEG_DESCRI,total_market,PROP_STREE,OWNER1,OWNER2,last_edited_date"
DEED_PAGE_GAP = 6


def _words(name: Optional[str]) -> List[str]:
    return [w for w in re.sub(r"[^A-Z0-9' ]", " ", (name or "").upper()).split() if w]


def owner_where(borrower: str) -> Optional[str]:
    """Brentwood-layer filter for one borrower, written 'SURNAME GIVEN' on
    both the Register and the assessor table."""
    words = [_quote(w) for w in _words(borrower)[:2]]
    if len(words) < 2 or len(words[0]) < 2 or len("".join(words)) < 5:
        return None
    like = f"{words[0]} {words[1]}%"
    return f"owner1 LIKE '{like}' OR owner2 LIKE '{like}'"


def parcels_where(parcel_ids: List[str]) -> Optional[str]:
    ids = ", ".join(f"'{_quote(p)}'" for p in parcel_ids if p)
    return f"PARCEL_ID IN ({ids})" if ids else None


def name_is_borrower(owner: Optional[str], borrowers: List[str]) -> bool:
    theirs = _words(owner)
    if not theirs:
        return False
    for borrower in borrowers:
        ours = _words(borrower)
        if not ours:
            continue
        if _COMPANY.search(" ".join(ours)):
            if _close(_letters(borrower), _letters(owner or ""), 0.9):
                return True
            continue
        if len(ours) >= 2 and len(theirs) >= 2 and _close(ours[0], theirs[0], 0.85) and (
                _close(ours[1], theirs[1], 0.8) or ours[1].startswith(theirs[1]) or theirs[1].startswith(ours[1])):
            return True
    return False


def _rows(features: List[Dict[str, Any]], key: str) -> Dict[str, Dict[str, Any]]:
    out: Dict[str, Dict[str, Any]] = {}
    for feature in features or []:
        row = feature.get("attributes") or feature
        pid = " ".join(str(row.get(key) or "").split())
        if not pid:
            continue
        # The Franklin layer repeats parcels; keep the copy with a legal description.
        if pid not in out or (row.get("LEG_DESCRI") and not out[pid].get("LEG_DESCRI")):
            out[pid] = row
    return out


def candidates(features: List[Dict[str, Any]], borrowers: List[str]) -> Dict[str, Dict[str, Any]]:
    """County parcels with a house number in a borrower's name, by parcel id."""
    return {pid: row for pid, row in _rows(features, "parcel_id").items()
            if re.match(r"^[1-9]\d*[A-Z]?\s+\S", " ".join(str(row.get("prop_stree") or "").split()))
            and (name_is_borrower(row.get("owner1"), borrowers) or name_is_borrower(row.get("owner2"), borrowers))}


def legal_matches(legal: Optional[str], lot: Optional[str], subdivision: Optional[str]) -> bool:
    word = _first_word(subdivision)
    number = re.fullmatch(r"0*(\d+)([A-Z]?)", (lot or "").strip().upper())
    text = (legal or "").upper()
    if not word or not number or not text:
        return False
    return bool(re.search(rf"\bLOT\s+0*{number.group(1)}{number.group(2)}\b", text)
                and re.search(rf"\b{re.escape(word)}\b", text))


def deed_matches(row: Dict[str, Any], dot: Dict[str, Any]) -> bool:
    try:
        gap = int(dot.get("page")) - int(row.get("deed_page"))
    except (TypeError, ValueError):
        return False
    return str(row.get("deed_book") or "").strip() == str(dot.get("book") or "").strip() and 0 <= gap <= DEED_PAGE_GAP


def address_of(row: Dict[str, Any]) -> str:
    street = " ".join(str(row.get("prop_stree") or "").split())
    mail = " ".join(str(row.get("own_street") or "").split())
    if mail and mail == street and row.get("own_city"):
        # Owner-occupied: the mailing city and ZIP are the property's.
        return f"{street}, {str(row['own_city']).strip()}, TN {str(row.get('own_zip') or '').strip()}".strip()
    return f"{street}, TN"


def choose(county: Dict[str, Dict[str, Any]], franklin: List[Dict[str, Any]], dot: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """The one candidate tied to this trust deed, or None."""
    current = _rows(franklin, "PARCEL_ID")
    passed = []
    for pid, row in county.items():
        city = current.get(pid) or {}
        basis = ("owner_and_legal" if legal_matches(city.get("LEG_DESCRI"), dot.get("lot"), dot.get("subdivision"))
                 else "owner_and_deed" if deed_matches(row, dot) else None)
        if basis:
            passed.append((pid, row, city, basis))
    if len(passed) != 1:
        return None
    pid, row, city, basis = passed[0]
    value = city.get("total_market")
    prior = row.get("total_valu")
    owner = " & ".join(" ".join(str(x).split()) for x in (row.get("owner1"), row.get("owner2")) if x and str(x).strip())
    return {"basis": basis, "address": address_of(row), "apn": pid, "owner": owner or None,
            "legal": " ".join(str(city.get("LEG_DESCRI") or "").split()) or None, "land_use": None,
            "total_appraisal": float(value) if isinstance(value, (int, float)) and value > 0 else None,
            "prior_appraisal": float(prior) if isinstance(prior, (int, float)) and prior > 0 else None,
            "owner_is_borrower": True, "source_url": FRANKLIN if city else BRENTWOOD}
