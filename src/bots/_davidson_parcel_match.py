"""
Find the street address for a Davidson register filing in Metro
Nashville's public parcel layer (maps.nashville.gov, Cadastral/Parcels
layer 0; free, no login, the same service davidson_parcels reads).

The register gives lot (or unit), subdivision and the borrowers, never a
street. The parcel layer gives, per parcel:
  Owner      "THIGPEN, JAMES AUSTIN"
  LegalDesc  "LOT 524 AVONDALE PH 3 SEC 1"   ("UNIT A-301 ..." for condos)
  PropAddr / PropCity / PropZip, APN, TotlAppr, LUDesc

  OwnInstr   "DB-20241004 0077133": the deed the owner took title by,
             which is register instrument 202410040077133

A parcel is accepted only on one of these, checked in order:
  deed_instrument        the only parcel whose owner's deed is the deed the
                         deed of trust cross-references (a purchase loan);
  legal_description      the only parcel whose legal description equals the
                         register's lot and subdivision once both are
                         written the same way (PHASE -> PH and so on);
  lot_and_owner          the only parcel with that lot in a subdivision
                         starting with the same word whose owner is a
                         borrower;
  owner_and_subdivision  the only parcel owned by a borrower whose legal
                         description names the subdivision.
Anything else is no match: the lead keeps no address rather than a guess.
The owner name alone is never enough, and the assessor misspells names
("JONES, TATKIA" for Tatika Jones), so names are compared loosely and only
ever alongside the legal description.

Pure functions only; no network. The bot makes the requests.
"""

from __future__ import annotations

import re
from difflib import SequenceMatcher
from typing import Any, Dict, List, Optional

LAYER = "https://maps.nashville.gov/arcgis/rest/services/Cadastral/Parcels/MapServer/0/query"
FIELDS = "Owner,OwnDate,OwnInstr,PropAddr,PropCity,PropZip,LegalDesc,LUDesc,TotlAppr,APN"

_SWAPS = (
    (r"\bPHASE\b", "PH"), (r"\bSECTIONS?\b|\bSECT\b", "SEC"), (r"\bREVISIONS?\b|\bREVISED\b", "REV"),
    (r"\bCONDOMINIUMS?\b|\bCONDOS?\b", "COND"), (r"\bSUBDIVISION\b|\bSUBD?\b", ""), (r"\bADDITION\b|\bADDN\b", "ADD"),
    (r"\bRESUBDIVISION\b|\bRESUBD?\b", "RESUB"), (r"\bTOWNHOMES?\b|\bTOWNHOUSES?\b", "TOWNHOMES"),
)
_COMPANY = re.compile(r"\b(?:LLC|L L C|INC|CORP|CORPORATION|LP|LLP|LTD|TRUST|TRUSTEES?|COMPANY|CO|PARTNERS|PARTNERSHIP|"
                      r"HOLDINGS|PROPERTIES|INVESTMENTS|GROUP|CHURCH|ASSOCIATION)\b")


def normalize_legal(text: Optional[str]) -> str:
    """One spelling for a legal description from either source."""
    out = re.sub(r"[.,;]", " ", (text or "").upper().replace("'", ""))
    for pattern, word in _SWAPS:
        out = re.sub(pattern, word, out)
    return re.sub(r"\s+", " ", out).strip()


def _first_word(subdivision: Optional[str]) -> Optional[str]:
    """The subdivision's leading word, used to narrow the search."""
    for word in normalize_legal(subdivision).split():
        return word if len(word) >= 3 else None
    return None


def _quote(value: str) -> str:
    return re.sub(r"[%_]", "", value).replace("'", "''")


def _lot_label(lot: Optional[str], unit: Optional[str]) -> Optional[str]:
    if lot and re.fullmatch(r"[\w-]{1,8}", lot.strip()):
        return f"LOT {lot.strip().upper()}"
    if unit and re.fullmatch(r"[\w-]{1,8}", unit.strip()):
        return f"UNIT {unit.strip().upper()}"
    return None


def legal_where(lot: Optional[str], unit: Optional[str], subdivision: Optional[str]) -> Optional[str]:
    """Parcels with this lot (or unit) in a subdivision starting with the same word."""
    label, word = _lot_label(lot, unit), _first_word(subdivision)
    if not (label and word):
        return None
    return f"LegalDesc LIKE '{_quote(label)} {_quote(word)}%'"


def deed_where(dot_xrefs: List[Dict[str, Any]]) -> Optional[str]:
    """Parcels whose owner took title by a deed the deed of trust
    cross-references. Register instrument 202410040077133 is the parcel
    layer's 'DB-20241004 0077133'."""
    deeds = [x["instrument"] for x in dot_xrefs or []
             if (x.get("code") or "").startswith("DEED") and re.fullmatch(r"\d{15}", x.get("instrument") or "")]
    if not deeds:
        return None
    return " OR ".join(f"OwnInstr LIKE '%-{d[:8]} {d[8:]}'" for d in deeds[:3])


def choose_by_deed(features: List[Dict[str, Any]], borrowers: List[str]) -> Optional[Dict[str, Any]]:
    rows = _usable(features)
    return _result(rows[0], "deed_instrument", borrowers) if len(rows) == 1 else None


def _letters(value: str) -> str:
    return re.sub(r"[^A-Z0-9]", "", (value or "").upper())


def _name_parts(name: str, comma: bool) -> Optional[tuple]:
    """(surname, first given name). The register writes 'JONES TATIKA', the
    assessor 'JONES, TATKIA'."""
    name = re.sub(r"\s+", " ", (name or "").upper()).strip()
    if comma:
        if "," not in name:
            return None
        surname, _, rest = name.partition(",")
        given = re.split(r"[ &]", rest.strip())
    else:
        surname, *given = name.split(" ")
    given = [g for g in given if g]
    # "LASSEN-GREENE" and "LASSEN - GREENE" are one surname.
    return (_letters(surname), given[0]) if _letters(surname) and given else None


def owner_where(borrower: str) -> Optional[str]:
    name = re.sub(r"\s+", " ", (borrower or "").upper()).strip()
    if _COMPANY.search(name):
        words = [_quote(w) for w in re.sub(r"[^A-Z0-9 ]", " ", name).split()[:2]]
        return f"Owner LIKE '{' '.join(words)}%'" if len(words) == 2 and len("".join(words)) >= 5 else None
    parts = _name_parts(name, comma=False)
    if not parts or len(parts[0]) < 2 or len(parts[1]) < 2:
        return None
    surname = "%".join(_quote(p) for p in re.split(r"[^A-Z0-9']+", name.split(" ")[0]) if p)
    return f"Owner LIKE '{surname}%, {_quote(parts[1])}%'" if "%" in surname else f"Owner LIKE '{surname}, {_quote(parts[1])}%'"


def _close(a: str, b: str, floor: float) -> bool:
    return a == b or SequenceMatcher(None, a, b).ratio() >= floor


def owner_is_borrower(owner: Optional[str], borrowers: List[str]) -> bool:
    # Companies: the whole name, punctuation aside ("HVH HYDES, LLC").
    if any(_COMPANY.search((b or "").upper()) and _close(_letters(b), _letters(owner or ""), 0.9) for b in borrowers):
        return True
    theirs = _name_parts(owner or "", comma=True)
    if not theirs:
        return False
    for borrower in borrowers:
        ours = _name_parts(borrower, comma=False)
        if ours and _close(ours[0], theirs[0], 0.85) and (
                _close(ours[1], theirs[1], 0.8) or ours[1].startswith(theirs[1]) or theirs[1].startswith(ours[1])):
            return True
    return False


def address_of(parcel: Dict[str, Any]) -> Optional[str]:
    """'2009 LEEDS LN, NASHVILLE, TN 37221', or None without a house number."""
    street = re.sub(r"\s+", " ", parcel.get("PropAddr") or "").strip()
    if not re.match(r"^[1-9]\d*[A-Z]?\s+\S", street):
        return None
    city = (parcel.get("PropCity") or "").strip()
    tail = " ".join(p for p in ("TN", (parcel.get("PropZip") or "").strip()) if p)
    return ", ".join(p for p in (street, city, tail) if p)


def _usable(features: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    seen, out = set(), []
    for feature in features or []:
        row = feature.get("attributes") or feature
        key = row.get("APN") or (row.get("PropAddr"), row.get("LegalDesc"))
        if address_of(row) and key not in seen:
            seen.add(key)
            out.append(row)
    return out


def _result(parcel: Dict[str, Any], basis: str, borrowers: List[str]) -> Dict[str, Any]:
    return {"basis": basis, "address": address_of(parcel), "apn": (parcel.get("APN") or "").strip() or None,
            "owner": (parcel.get("Owner") or "").strip() or None, "legal": (parcel.get("LegalDesc") or "").strip() or None,
            "land_use": parcel.get("LUDesc"), "total_appraisal": parcel.get("TotlAppr"),
            "owner_is_borrower": owner_is_borrower(parcel.get("Owner"), borrowers)}


def choose_by_legal(features: List[Dict[str, Any]], lot: Optional[str], unit: Optional[str],
                    subdivision: Optional[str], borrowers: List[str]) -> Optional[Dict[str, Any]]:
    """Pick from the legal_where() results, or None when it is not certain."""
    rows = _usable(features)
    want = normalize_legal(f"{_lot_label(lot, unit)} {subdivision}")
    exact = [r for r in rows if normalize_legal(r.get("LegalDesc")) == want]
    if len(exact) == 1:
        return _result(exact[0], "legal_description", borrowers)
    owned = [r for r in (exact or rows) if owner_is_borrower(r.get("Owner"), borrowers)]
    if len(owned) == 1:
        return _result(owned[0], "lot_and_owner", borrowers)
    return None


def choose_by_owner(features: List[Dict[str, Any]], subdivision: Optional[str],
                    borrowers: List[str]) -> Optional[Dict[str, Any]]:
    """Pick from the owner_where() results: one parcel, owned by a borrower,
    whose legal description names the subdivision."""
    word = _first_word(subdivision)
    if not word:
        return None  # a name with nothing else to check it against is a guess
    rows = [r for r in _usable(features) if owner_is_borrower(r.get("Owner"), borrowers)
            and re.search(rf"\b{re.escape(word)}\b", normalize_legal(r.get("LegalDesc")))]
    return _result(rows[0], "owner_and_subdivision", borrowers) if len(rows) == 1 else None
