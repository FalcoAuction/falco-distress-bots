"""Is this the same house? The site's rule, for the bots.

property_key() is the site's propertyKey() (falco-site src/lib/same-property.ts)
line for line, so a pair the CRM shows as one property is a pair the bots
treat as one, and no other. Keep the two in step: tests/test_same_property.py
holds the site's own cases.

Two records are one house when their keys are equal: same house number,
street, street type, direction, unit and county. A record that leaves out the
street type, the direction or the unit does not match one that has it, and an
address with no real house number has no key at all: two rows for one house
cost less than one row for two houses.

Records that carry the same county parcel key (the staging table's
parcel_key, set by the database) are one house too when their addresses do
not say otherwise: same house number and unit, however the street is written
(same_home). Both need a usable address here; the site also lets a record
with no address join a parcel that shows one home, which a check made one
record at a time cannot know.

No network, no database: pure functions.
"""
from __future__ import annotations

import re
from typing import Any, Optional

_WORDS = {"street": "st", "avenue": "ave", "av": "ave", "road": "rd", "drive": "dr", "lane": "ln", "court": "ct",
          "circle": "cir", "cove": "cv", "place": "pl", "boulevard": "blvd", "highway": "hwy", "pike": "pk", "pke": "pk",
          "parkway": "pkwy", "trail": "trl", "terrace": "ter", "way": "wy", "north": "n", "south": "s", "east": "e",
          "west": "w"}
_DIRECTIONS = {"n", "s", "e", "w"}
_TYPES = set(_WORDS.values()) - _DIRECTIONS
_UNIT_WORD = re.compile(r"(apt|apartment|unit|ste|suite)")
_UNIT = re.compile(r"\b(?:apt|apartment|unit|ste|suite)\s+([a-z0-9-]+)")
_NUMBER = re.compile(r"[0-9]+[a-z]?")
_BARE_UNIT = re.compile(r"([a-z]|[0-9]{1,4}[a-z]?)")


def property_key(address: Any, county: Any) -> Optional[str]:
    """"<number street type direction>|<unit>|<county>", or None when the
    address has no real house number."""
    full = re.sub(r"#\s*", " unit ", re.sub(r"[.']", "", str(address or "").lower()))
    words = [_WORDS.get(w, w) for w in re.split(r"\s+", full.split(",")[0].strip())]
    if not _NUMBER.fullmatch(words[0]) or re.fullmatch(r"0+", words[0]) or len(words) < 2:
        return None

    def at(i: int) -> str:
        return words[i] if i < len(words) else ""
    # The street ends at its last type word, so a city run on without a comma drops off.
    end = next((i for i, w in enumerate(words) if i >= 2 and w in _TYPES), -1)
    if end < 0:
        end = len(words) - 1
    elif at(end + 1) in _TYPES or (words[end] == "hwy" and re.match(r"[0-9]", at(end + 1))):
        end += 1
    if at(end + 1) in _DIRECTIONS:
        end += 1
    # "1234 5th Ave A" and "1234 5th Ave B" are two homes on one split lot.
    bare = at(end + 1) if _BARE_UNIT.fullmatch(at(end + 1)) else ""
    named = _UNIT.search(full)
    unit = named.group(1) if named else bare
    street = words[:end + 1]
    kept = [w for i, w in enumerate(street)
            if not _UNIT_WORD.fullmatch(w) and not (i > 0 and _UNIT_WORD.fullmatch(street[i - 1]))]
    place = re.sub(r"\s+county$", "", str(county or "").lower()).strip()
    return "|".join([" ".join(kept), unit, place])


def home(key: str) -> str:
    """House number and unit of a property key."""
    street, unit = key.split("|")[:2]
    return f"{street.split(' ')[0]}|{unit}"


def same_home(a: Optional[str], b: Optional[str]) -> bool:
    """True when two property keys name the same house number and unit. For
    two records already known to share a parcel key."""
    return bool(a and b) and home(a) == home(b)
