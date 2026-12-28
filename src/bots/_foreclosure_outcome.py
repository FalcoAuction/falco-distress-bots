"""What a county record says about how an advertised foreclosure ended.

Pure rules, no network and no database:

  * A deed dated before the sale is not a result.
  * Sold at foreclosure needs the county's own trustee's deed label, dated on
    or after the sale, on the exact parcel or address.
  * Any other transfer after the sale is "ownership changed". A lender as the
    new owner does not make it a trustee's deed.
  * Lender or third party is read from the printed grantee and nothing else.
    A name that could be either ("... Capital Trust") stays unclear.
  * No deed found is "unknown". Never "not sold", never "cancelled".
  * Once the last check has read the county's own record and it holds no deed
    from the sale date on, the row says so: "no_sale_recorded". That is what
    the record shows, not why. Postponed, cancelled and reinstated all look
    the same from here, and so does a deed not recorded yet.
"""

from __future__ import annotations

import re
from datetime import date, timedelta
from typing import Any, Dict, Optional

from ._preforeclosure_review import names_agree

# Days after the sale on which a lead is checked. Deeds are recorded one to
# six weeks after a sale and assessors post them later still.
CHECK_DAYS = (10, 21, 35, 50, 70, 95, 120)
SOLD = ("sold_lender", "sold_third_party", "sold_buyer_unclear")
# No deed from the sale date on, in a record read after the last check day.
NO_SALE = "no_sale_recorded"
# The one reason that can become NO_SALE: written only by the last check, and
# only when the county answered and nothing held the parcel match back.
NO_SALE_REASON = "no_deed_found"
# A deed dated on or after the sale that proves nothing (no names to compare,
# or the owner deeding to the same name). Something was recorded, so the row
# can never read "no sale recorded".
LATER_DEED = "later_deed_unclear"
# Readers that ask the county's own record on the day of the check. Hamilton
# and the Comptroller counties are read from a file saved earlier, so their
# last check cannot show the record as it stood that day; they stay unknown.
LIVE_READERS = ("shelby", "davidson", "rutherford")

_LENDER = re.compile(
    r"\b(BANK|BANCORP|MORTGAGE|MTG|LENDING|LOANS?|SERVICING|SAVINGS|CREDIT UNION|FSB|BACKED SECURITIES|SECURITIES|"
    r"FANNIE MAE|FREDDIE MAC|HOUSING DEVELOPMENT AGENCY|SECRETARY OF|VETERANS AFFAIRS|FINANCE OF AMERICA|HUD|"
    r"HOMEOWNERS?|CONDOMINIUMS?)\b", re.I)
_COULD_BE_EITHER = re.compile(
    r"\b(CAPITAL|TRUST|TRUSTEES?|FUND|FUNDING|FINANCE|FINANCIAL|ASSETS?|ACQUISITION|INVESTORS?|SECURITIZATION|INSURANCE|"
    r"CREDIT|ISSUER|DEBT|NOTES?|ASSOCIATION|ASSN)\b", re.I)


def buyer_kind(name: Any) -> str:
    """'lender' (a lender, its agency, or an owners association foreclosing
    its own lien), 'third_party' or 'unclear'."""
    text = str(name or "").strip()
    if not text or _COULD_BE_EITHER.search(text) and not _LENDER.search(text):
        return "unclear"
    return "lender" if _LENDER.search(text) else "third_party"


def decide(deed: Optional[Dict[str, Any]], sale_date: str, owner: Any = None) -> Optional[Dict[str, Any]]:
    """The result columns for one county record, or None when it says nothing.

    deed: trustee_deed (bool, the county's own label), buyer, price,
    deed_date, recorded_on, source, ref, and label_shared_with_trusts where
    the county's label also covers a family trust's trustee. buyer_kind
    stands in for the printed grantee where only its kind was kept
    (trustee_deeds); such a deed can be a sale and nothing weaker.
    """
    if not deed:
        return None
    day = deed.get("deed_date") or deed.get("recorded_on")
    if not day or day < sale_date:
        return None
    buyer = re.sub(r"\s+", " ", str(deed.get("buyer") or "")).strip() or None
    price = deed.get("price") if (deed.get("price") or 0) > 0 else None
    kept = deed.get("buyer_kind")
    kind = kept if kept in ("lender", "third_party", "unclear") else buyer_kind(buyer)
    # Some counties give a family trust's own trustee the same label. A lender
    # taking the house settles it; otherwise the deed must print a price and,
    # where the label is shared, the advertised owner must not be a trust.
    shared = deed.get("label_shared_with_trusts") and (not owner or re.search(r"\bTRUST(?:EES?)?\b|\bTRS?\b", str(owner), re.I))
    if deed.get("trustee_deed") and (kind == "lender" or price and not shared):
        outcome = {"lender": "sold_lender", "third_party": "sold_third_party", "unclear": "sold_buyer_unclear"}[kind]
    else:
        # Without both names nothing shows a change: people deed to themselves.
        if not buyer or not owner or names_agree(buyer, str(owner)):
            return None
        outcome = "ownership_changed"
    return {"outcome": outcome, "reason": None, "buyer": buyer, "price": price, "deed_date": deed.get("deed_date"),
            "recorded_on": deed.get("recorded_on"), "evidence_source": deed["source"], "evidence_ref": deed.get("ref")}


def next_check(sale_date: str, today: date) -> Optional[str]:
    """The next day to look, or None once the last one has passed."""
    sale = date.fromisoformat(sale_date)
    return next(((sale + timedelta(days=n)).isoformat() for n in CHECK_DAYS if sale + timedelta(days=n) > today), None)


NO_RESULT = {"reason": None, "buyer": None, "price": None, "deed_date": None, "recorded_on": None,
             "evidence_source": None, "evidence_ref": None}


def enrolled(row: Optional[Dict[str, Any]], seen: Dict[str, Any]) -> Dict[str, Any]:
    """One lead's record after one day's ranked list. seen: captured_on,
    rank, staging_id, bot_source, county, sale_date. Repeating a day changes
    nothing."""
    day, sale = str(seen["captured_on"])[:10], str(seen["sale_date"])[:10]
    if row is None:
        return {"staging_id": seen["staging_id"], "bot_source": seen["bot_source"], "county": seen.get("county"),
                "first_sale_date": sale, "sale_date": sale, "moved_count": 0, "first_seen_on": None, "first_ranked_on": day,
                "last_ranked_on": day, "best_rank": seen["rank"], "outcome": "pending", **NO_RESULT, "open": True,
                "checks": 0, "last_checked_on": None, "next_check_on": None}
    # Only forward: a day's list can lag a date the sources have already moved.
    row = redated(row, sale) if sale > row["sale_date"] else row
    return {**row, "last_ranked_on": max(row["last_ranked_on"], day), "best_rank": min(row["best_rank"], seen["rank"])}


def redated(row: Dict[str, Any], sale: Optional[str]) -> Dict[str, Any]:
    """The record under the date its sources give now. A later date is a
    move; an earlier one is a correction. A decided result never reopens."""
    if not sale or sale == row["sale_date"] or not row["open"]:
        return row
    return {**row, **NO_RESULT, "sale_date": sale, "moved_count": row["moved_count"] + (sale > row["sale_date"]),
            "checks": 0, "last_checked_on": None, "next_check_on": None}


def settled(row: Dict[str, Any], today: date) -> Dict[str, Any]:
    """Pending, moved or unknown, from the dates alone."""
    if not row["open"]:
        return row
    now = today.isoformat()
    if row["sale_date"] >= now:
        return {**row, "outcome": "moved" if row["first_sale_date"] < now else "pending", "reason": None}
    if row["outcome"] in ("pending", "moved"):
        row = {**row, "outcome": "unknown", "reason": "not_checked"}
    if row["next_check_on"] is None:
        first = date.fromisoformat(row["sale_date"]) + timedelta(days=CHECK_DAYS[0])
        row = {**row, "next_check_on": first.isoformat()}
    return row


def checked(row: Dict[str, Any], answer: Dict[str, Any], owner: Any, today: date) -> Dict[str, Any]:
    """The record after one county check. answer: {"unread": True}, {"hold":
    reason} or {"deed": {...} or None}. A county that could not be read
    leaves the schedule alone, so it is tried again next run."""
    if answer.get("unread"):
        return {**row, "reason": "source_not_read"}
    row = {**row, "checks": row["checks"] + 1, "last_checked_on": today.isoformat()}
    result = decide(answer.get("deed"), row["sale_date"], owner)
    if result:
        return {**row, **result, "open": False, "next_check_on": None}
    following = next_check(row["sale_date"], today)
    deed = answer.get("deed") or {}
    # Kept from check to check: Shelby's later checks do not read back to the sale.
    later = (deed.get("deed_date") or deed.get("recorded_on") or "") >= row["sale_date"] or row.get("reason") == LATER_DEED
    reason = answer.get("hold") or (LATER_DEED if later else "no_deed_yet" if following else NO_SALE_REASON)
    return {**row, "outcome": "unknown", "reason": reason, "open": following is not None, "next_check_on": following}


def no_sale_on_record(row: Dict[str, Any], reader: Any, today: date) -> bool:
    """True when a row may read NO_SALE: the checks have ended, the last one
    read a live county record on or after the last check day, and it left the
    plain "no deed" reason with no result. A hold, an unread source, a row
    never checked or an unclear later deed all keep their own reason."""
    if row.get("outcome") != "unknown" or row.get("reason") != NO_SALE_REASON or row.get("open") or row.get("next_check_on"):
        return False
    if reader not in LIVE_READERS or any(row.get(k) for k in ("buyer", "deed_date", "recorded_on", "evidence_ref")):
        return False
    try:
        last = (date.fromisoformat(str(row.get("sale_date"))[:10]) + timedelta(days=CHECK_DAYS[-1])).isoformat()
    except ValueError:
        return False
    return last <= str(row.get("last_checked_on") or "")[:10] <= today.isoformat()


def lead_check(deed: Dict[str, Any], leads: list) -> tuple:
    """Did we hold a foreclosure lead for this completed sale before it
    happened? leads: identity, zip, staged_on, sale_date, id. Returns ('had',
    id), ('missed', None) or ('unclear', None). A near address is unclear."""
    who = deed.get("identity")
    if not who or not deed.get("zip"):
        return "unclear", None
    near = [l for l in leads if l["identity"] and l["identity"]["number"] == who["number"] and l["zip"] in (deed["zip"], None)]
    exact = [l for l in near if l["identity"] == who and l["zip"]]
    before = [l for l in exact if l["staged_on"] <= min(l["sale_date"] or deed["recorded_on"], deed["recorded_on"])]
    if before:
        return "had", min(before, key=lambda l: l["staged_on"])["id"]
    if not deed.get("sure") or near and not exact:
        return "unclear", None
    return "missed", None
