"""A second look at results still "unknown", from records already held.

Rows marked "no_sale_recorded" are looked at too: the county record held no
deed when the checks ended, and a deed listed since still closes the row as a
sale.

The county check in foreclosure_results asks one county record per lead and
stops about 120 days after the sale. This reads nothing new. It closes a row
only from two things the pipeline already wrote:

  * trustee_deeds: the trustee's deeds Shelby and Davidson recorded, which
    the weekly list already tied to the lead held at that exact street and
    ZIP. The per-lead check can miss one (six Register pages a run, a lead
    with no ZIP, a check schedule that ended before the deed was recorded).
  * foreclosure_results of another record of the same house: two notices of
    one sale are two leads, and only one of them may have matched.

What it will not do:

  * A listed deed keeps the grantee's kind, not the name, so it is a sale or
    nothing. The rules are _foreclosure_outcome.decide's own: a lender, or a
    price and (in Davidson, whose label family trusts share) an owner that is
    not a trust. No buyer is written.
  * Two records are one house only by the same street, unit and ZIP, or by
    the same parcel key where the street also agrees or each record's own
    document prints that parcel. A parcel key alone can come from a street
    lookup that kept the first of several parcels.
  * The deed must fall from the sale date to WINDOW_DAYS after it. Later
    than that it is more likely another foreclosure of the same house.
  * A copied result is never stronger than the one it was copied from.
  * The county check reads more than the list keeps (the deed's own page in
    Shelby), so it goes first: an open row is closed from the list only once
    its due check is GRACE_DAYS overdue, and nothing is closed from a deed
    the row's own county check has already read past without a result.

Pure: no network, no database, no files.
"""

from __future__ import annotations

import re
from datetime import date, timedelta
from typing import Any, Dict, Iterable, List, Optional, Tuple

from ._foreclosure_outcome import SOLD, decide
from ._preforeclosure_review import names_agree
from ._trustee_list_match import split_address
from ._value_guard import norm_county, parcel_forms

# Deeds are recorded one to six weeks after a sale; a contested one can take
# months. The county check stops at 120 days, this looks a little further.
WINDOW_DAYS = 180

# How long a due county check may stay unanswered before the list stands in.
GRACE_DAYS = 14
# Reasons under which the county check never got as far as reading a deed.
HOLDS = ("parcel_not_matched", "several_parcels", "no_usable_address", "no_current_county_source", "lead_record_gone")

LISTED = "listed_trustee_deed"
LISTED_SAME_HOUSE = "listed_trustee_deed_same_house"
SAME_HOUSE = "same_house_result"
CODES = (LISTED, LISTED_SAME_HOUSE, SAME_HOUSE)

# The label and reference the county check itself writes for the same deed,
# so two records proven by one deed still count as one sale on the site.
DEED_SOURCES = {"shelby": ("Shelby County Register of Deeds", "instrument {}", False),
                "davidson": ("Metro Nashville parcel record", "{}", True)}

_RESULT = ("outcome", "buyer", "price", "deed_date", "recorded_on", "evidence_source", "evidence_ref")
_LABEL = re.compile(r"[a-z_]{1,40}")


def place(lead: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Where a staged lead is: street identity, ZIP, parcel key, and whether
    its own document prints the parcel the key names. lead: county,
    property_address, parcel_key, parcel and notice_parcel (the two the
    document prints; a parcel found by a lookup proves nothing here)."""
    lead = lead or {}
    where = split_address(lead.get("property_address"))
    key = str(lead.get("parcel_key") or "").strip() or None
    county, _, number = (key or "").partition("|")
    forms = set()
    for printed in (lead.get("parcel"), lead.get("notice_parcel")):
        forms |= parcel_forms(printed, county or lead.get("county"))
    # Davidson's lettered parcels close with "CO" in the key (parcel_canonical).
    printed_key = bool(number) and (number in forms or county == "davidson" and number[:-2] in forms and number.endswith("CO"))
    return {"identity": where["identity"], "zip": where["zip"], "parcel_key": key, "document_parcel": printed_key}


def same_house(a: Dict[str, Any], b: Dict[str, Any]) -> Optional[str]:
    """'address', 'parcel' or None for two places."""
    if a["zip"] and b["zip"] and a["zip"] != b["zip"]:
        return None
    street = bool(a["identity"]) and a["identity"] == b["identity"]
    if street and a["zip"] and b["zip"]:
        return "address"
    if a["parcel_key"] and a["parcel_key"] == b["parcel_key"] and (street or a["document_parcel"] and b["document_parcel"]):
        return "parcel"
    return None


def _window(sale_date: str, day: Any) -> bool:
    day = str(day or "")[:10]
    return bool(day) and sale_date <= day <= (date.fromisoformat(sale_date) + timedelta(days=WINDOW_DAYS)).isoformat()


def _day(record: Dict[str, Any]) -> Optional[str]:
    return str(record.get("deed_date") or record.get("recorded_on") or "")[:10] or None


def _read_past(row: Dict[str, Any], record: Dict[str, Any]) -> bool:
    """True when the row's own county check read the county on or after the
    day this record was recorded and still found no result."""
    seen, day = row.get("last_checked_on"), str(record.get("recorded_on") or record.get("deed_date") or "")[:10]
    return bool(seen and day and seen >= day and row.get("reason") not in HOLDS)


def from_listed(row: Dict[str, Any], deeds: Iterable[Dict[str, Any]], owner: Any,
                today: date) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    """The result a listed trustee's deed supports, or why it supports none.

    deeds: trustee_deeds rows (county, instrument, recorded_on, deed_date,
    price, buyer_kind) already tied to this house, each with own=True when
    the weekly list tied it to this very lead."""
    found: List[Tuple[Dict[str, Any], Dict[str, Any]]] = []
    seen = past = False
    due = row.get("next_check_on")
    wait = bool(row.get("open") and due and today < date.fromisoformat(due) + timedelta(days=GRACE_DAYS))
    for deed in sorted(deeds, key=lambda d: (str(d.get("recorded_on")), str(d.get("instrument")))):
        source = DEED_SOURCES.get(norm_county(deed.get("county")))
        if not source or not deed.get("instrument") or not _window(row["sale_date"], _day(deed)):
            continue
        if _read_past(row, deed):
            past = True
            continue
        if wait:
            return None, "left_to_the_county_check"
        seen = True
        result = decide({"trustee_deed": True, "label_shared_with_trusts": source[2], "buyer": None,
                         "buyer_kind": deed.get("buyer_kind") or "unclear", "price": deed.get("price"),
                         "deed_date": deed.get("deed_date"), "recorded_on": deed.get("recorded_on"),
                         "source": source[0], "ref": source[1].format(deed["instrument"])}, row["sale_date"], owner)
        if result and result["outcome"] in SOLD:
            found.append((result, deed))
    if not found:
        return None, "listed_deed_not_conclusive" if seen else "county_check_read_past_the_deed" if past else None
    if len({result["outcome"] for result, _ in found}) > 1:
        return None, "listed_deeds_disagree"
    result, deed = found[0]
    return {**result, "reason": LISTED if deed.get("own") else LISTED_SAME_HOUSE}, None


def from_same_house(row: Dict[str, Any], results: Iterable[Dict[str, Any]], owner: Any) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    """The decided result of another record of the same house, copied as it
    stands. A sale outranks a plain change of owner: the lender selling the
    house on afterwards is a second deed, not a second ending."""
    sold, changed, outside, past = [], [], False, False
    for other in results:
        if other.get("outcome") not in SOLD + ("ownership_changed",):
            continue
        if not _window(row["sale_date"], _day(other)):
            outside = True
        elif _read_past(row, other):
            past = True
        elif other["outcome"] in SOLD:
            sold.append(other)
        # Without a buyer nothing shows a change; with this lead's own owner as
        # the buyer there was none.
        elif other.get("buyer") and not (owner and names_agree(other["buyer"], str(owner))):
            changed.append(other)
    pick = sold or changed
    if not pick:
        return None, "county_check_read_past_the_deed" if past else "same_house_result_outside_window" if outside else None
    if len({o["outcome"] for o in pick}) > 1:
        return None, "same_house_results_disagree"
    first = min(pick, key=lambda o: (_day(o) or "", str(o.get("evidence_ref"))))
    return {**{k: first.get(k) for k in _RESULT}, "reason": SAME_HOUSE}, None


def closed(row: Dict[str, Any], result: Dict[str, Any]) -> Dict[str, Any]:
    """The row decided. reason carries the evidence code; the site reads
    reason only on rows still unknown."""
    return {**row, **result, "open": False, "next_check_on": None}


def cause(row: Dict[str, Any], events: Iterable[Dict[str, Any]], refused: Optional[str] = None) -> str:
    """Why a row is still unknown, as one count label. A notice that the sale
    was cancelled or postponed is the likeliest reason no deed exists, so it
    is named first. It stays a cause: it is not written as an outcome."""
    kinds = {e.get("kind") for e in events if e.get("old_date") in (None, row["sale_date"])}
    label = refused or next((f"{k}_notice_seen" for k in ("cancelled", "postponed") if k in kinds), None) \
        or ("left_the_sale_list" if "not_listed" in kinds else None) or row.get("reason") or "not_checked"
    return label if _LABEL.fullmatch(str(label)) else "other"
