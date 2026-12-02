"""Keep legacy Tennessee enrichment out of explicitly foreign property records."""
import re

_STATES = set("AL AK AZ AR CA CO CT DE DC FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE NV NH NJ NM NY NC ND OH OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY".split())
_NAMES = {"TENNESSEE": "TN", "COLORADO": "CO", "FLORIDA": "FL"}


def property_state(row):
    """Resolve property jurisdiction, not mailing state. None means conflicting evidence.

    Historical rows without state metadata retain their TN behavior. Explicit
    foreign states, state-prefixed sources and property ZIP suffixes never do.
    """
    raw = row.get("raw_payload") or {}
    if not isinstance(raw, dict):
        return None
    states = set()
    for value in (row.get("state"), raw.get("state")):
        if value:
            value = str(value).strip().upper()
            states.add(_NAMES.get(value, value))
    for key in ("co_public_report", "fl_public_report"):
        if raw.get(key):
            states.add(key[:2].upper())
    for value in (row.get("bot_source"), row.get("source"), row.get("pipeline_lead_key")):
        prefix = str(value or "").split("_", 1)[0].upper()
        if prefix in _STATES:
            states.add(prefix)
    card = raw.get("pilot_review")
    if isinstance(card, dict):
        for key in ("property_key", "owner_group_key"):
            prefix = str(card.get(key) or "").split("|", 1)[0].upper()
            if prefix in _STATES:
                states.add(prefix)
        if card.get("state"):
            value = str(card["state"]).strip().upper()
            states.add(_NAMES.get(value, value))
    address = str(row.get("property_address") or "").upper()
    match = re.search(r"\b([A-Z]{2})\s+\d{5}(?:-\d{4})?\s*$", address)
    if match and match[1] in _STATES:
        states.add(match[1])
    return next(iter(states)) if len(states) == 1 else None if states else "TN"


def is_tennessee(row):
    return property_state(row) == "TN"
