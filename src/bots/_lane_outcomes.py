"""How a ranked estate, tax sale or code case lead ended, from what the lane
bots already store on the staged row.

foreclosure_results records endings for foreclosures with a sale date. This
does the same for three more lanes without reading any new source: every rule
below reads one small status the lane's own bot already wrote on its normal
run. Pure rules, no network and no database; the reads are lane_outcomes_bot.

What each source gives (the block, who writes it, and what a missing record
means there):

  code   nashville_codes     raw_payload.nashville_codes_review.status
                             The bot asks Metro for each stored case by number,
                             so a later run sees the same case again. A case
                             that is not returned is 'not_found', never closed.
                             A closed case is split by Metro's own result of
                             the last activity (last_activity_result in the
                             same block): see NASHVILLE_RESULTS.
         memphis_codes       raw_payload.memphis_codes_review.finding
                             Same: asked by incident number; 'not_returned'
                             stays open.
         chattanooga_codes   phone_metadata.chattanooga_case_review.status
                             The city file holds every case, open and closed,
                             and is read whole. 'not_found' stays open.
         mtn_cities_codes    phone_metadata.mt_juliet_issue_review.finding
                             Each stored request is asked for by id.
         johnson_city_bdsr   raw_payload.johnson_city_bdsr.stage
                             Board packets. Only a carried vote to remove the
                             case from the docket is an ending; a case missing
                             from a later agenda says nothing.
  tax    shelby_tax_sale     raw_payload.tax_status.status (_tax_tract_review)
                             The Trustee's whole current list, dated each run.
                             The bot retires nothing on a failed read, so
                             'removed' is a real change in the list.
         court_notices       the same block, written by cheatham_tax_sale for
                             Cheatham tracts from the posted notice.
         montgomery_tax_sale raw_payload.tax_sale.sold
                             Set only from the county's own result sheet, with
                             a buyer and a price.
  estate court_notices,      raw_payload.pilot_review (probate_pilot_review),
         tn_public_notice    which rechecks the county roll weekly for
                             Davidson estates with a matched parcel.

Not built, because nothing stored shows an ending:
  court sales (PARTITION, COURT_SALE)  one published notice, never read again
  bankruptcy                 the court feed is a 24 hour window of docket
                             entries; no case is read twice, and the two
                             events it does catch are staged as leads of
                             their own
  knoxville_poh              a case missing from a monthly agenda is not a
                             closure, and its city status is free text
  davidson_tax_sale          one rejection reason covers a passed date, a
                             cancelled sale and a parcel dropped from the list
  hamilton_tax_delinquent, tn_tax_delinquent, hardeman_tax_notice
                             capped or one-time lists; a parcel that is gone
                             may only have fallen under the cap

The shared class follows the foreclosure tiers in _rank_learning:
  good     the owner, or a buyer on the open market, resolved it
  bad      it ended by force against the owner
  neutral  it ended, and the record does not say which of those it was
  unknown  no ending seen. Never read as bad.
A parcel that left a sale list, a case closed with no stated reason and a
title that moved to a name the record does not classify are all neutral: the
foreclosure rules leave the same things out.

An ending is final here. A source that later says otherwise (a parcel put
back on a list) does not reopen the row. The one exception is reread(): a
Nashville case recorded closed before the result was read is looked at once
more, and only to say how it closed, never to reopen it.
"""

from __future__ import annotations

import re
from datetime import date, timedelta
from typing import Any, Dict, Optional, Tuple

RECHECK_DAYS = 7        # the lane bots refresh their blocks daily to weekly
TRACK_DAYS = 365        # after this an open row is left as it is

OPEN, UNKNOWN = "open", "unknown"
# outcome -> class. One place, so a class can be changed without touching a rule.
CLASS: Dict[str, str] = {
    OPEN: UNKNOWN,
    # estate
    "sold_listed": "good",          # sold through a broker: a market sale
    "transferred": "neutral",       # title left the decedent's name; to an heir or a buyer is not read
    "estate_closed": "neutral",
    "duplicate_row": "neutral",     # a repeat notice; the estate is tracked on another row
    # tax
    "sold_at_tax_sale": "bad",      # the county's result sheet names a buyer and a price
    "removed_before_sale": "neutral",   # paid or withdrawn; the list does not say which
    "sale_date_passed": UNKNOWN,    # the date passed and no result is read: not an ending
    # code
    "complied": "good",             # every open violation carries the city's correction date
    "case_closed": "neutral",       # closed by the city; complied or demolished is not stated
    "request_closed": "neutral",    # a citizen request was closed; never a verified case
    "docket_removed": "neutral",    # the board voted it off the docket; the reason is not read
    "not_a_case": "neutral",        # duplicate, or outside the city
}
VOCABULARY: Dict[str, Tuple[str, ...]] = {
    "estate": (OPEN, "transferred", "sold_listed", "estate_closed", "duplicate_row"),
    "tax": (OPEN, "sold_at_tax_sale", "removed_before_sale", "sale_date_passed"),
    "code": (OPEN, "complied", "case_closed", "request_closed", "docket_removed", "not_a_case"),
}

_BASE = "id,pipeline_lead_key,bot_source,distress_type"


def _block(column: str, path: str, status: str, day: str) -> str:
    return f"{_BASE},st:{column}->{path}->>{status},day:{column}->{path}->>{day}"


# reader -> the columns it needs: one status and one day, by JSON path, never a whole payload.
SELECT: Dict[str, str] = {
    "nashville": _block("raw_payload", "nashville_codes_review", "status", "checked_on")
                 + ",res:raw_payload->nashville_codes_review->>last_activity_result",
    "memphis": _block("raw_payload", "memphis_codes_review", "finding", "checked_on"),
    "chattanooga": _block("phone_metadata", "chattanooga_case_review", "status", "checked_on"),
    "mt_juliet": _block("phone_metadata", "mt_juliet_issue_review", "finding", "checked_on"),
    "johnson_city": f"{_BASE},st:raw_payload->johnson_city_bdsr->>stage,"
                    "day:raw_payload->johnson_city_bdsr->minutes_evidence->>meeting_on",
    "tax_status": _block("raw_payload", "tax_status", "status", "removed_on") + ",sale:raw_payload->tax_status->>sale_date",
    "montgomery": _block("raw_payload", "tax_sale", "sold", "sale_date"),
    "probate": _block("raw_payload", "pilot_review", "route", "reviewed_at")
               + ",by:raw_payload->pilot_review->>reviewed_by,manual:raw_payload->pilot_review->>manual,"
                 "why:raw_payload->pilot_review->>route_reason",
}
# (bot_source, distress type) -> (lane, reader)
SOURCES: Dict[Tuple[str, str], Tuple[str, str]] = {
    ("nashville_codes", "CODE_VIOLATION"): ("code", "nashville"),
    ("memphis_codes", "CODE_VIOLATION"): ("code", "memphis"),
    ("chattanooga_codes", "CODE_VIOLATION"): ("code", "chattanooga"),
    ("mtn_cities_codes", "CODE_VIOLATION"): ("code", "mt_juliet"),
    ("johnson_city_bdsr", "CODE_VIOLATION"): ("code", "johnson_city"),
    ("shelby_tax_sale", "TAX_LIEN"): ("tax", "tax_status"),
    ("court_notices", "TAX_LIEN"): ("tax", "tax_status"),
    ("montgomery_tax_sale", "TAX_LIEN"): ("tax", "montgomery"),
    ("court_notices", "PROBATE"): ("estate", "probate"),
    ("tn_public_notice", "PROBATE"): ("estate", "probate"),
}
DISTRESS_TYPES = tuple(sorted({kind for _, kind in SOURCES}))
BOT_SOURCES = tuple(sorted({source for source, _ in SOURCES}))

# reader -> status value -> outcome. Any value not listed leaves the row open.
_ENDINGS: Dict[str, Dict[str, str]] = {
    "nashville": {"inactive": "case_closed"},               # Metro status DONE or CLOSED
    "memphis": {"terminal_request": "case_closed"},         # city status Closed or Resolved
    "chattanooga": {"corrected": "complied", "closed": "case_closed", "duplicate": "not_a_case",
                    "outside_jurisdiction": "not_a_case"},
    "mt_juliet": {"closed_request": "request_closed"},
    "johnson_city": {"docket_removal_reported": "docket_removed"},
    "montgomery": {"true": "sold_at_tax_sale"},
}
# Status values that may be named in an evidence code. Anything else is
# written as 'other', so text from a source can never reach the table.
_KNOWN = {
    "nashville": ("open", "inactive", "not_found", "ambiguous_case", "identity_mismatch", "unrecognized"),
    "memphis": ("structural_request", "terminal_request", "other_request_type", "status_review", "disposition_review",
                "address_review", "identity_conflict", "ambiguous", "not_returned"),
    "chattanooga": ("active", "corrected", "closed", "duplicate", "outside_jurisdiction", "litigation_review",
                    "not_found", "identity_mismatch", "ambiguous", "unknown"),
    "mt_juliet": ("reported_building_condition", "other_request", "closed_request", "outside_codes", "unverified"),
    "johnson_city": ("hearing_listed", "docket_removal_reported"),
    "tax_status": ("listed", "postponed", "removed", "sale_held", "noticed", "unknown"),
    "montgomery": ("true", "false"),
    "probate": ("first_trace_review", "research_hold", "professional_relationship", "removed"),
}
# Metro's result of the last activity on a closed Nashville case -> (outcome,
# evidence label). Neither nashville_codes_bot nor Metro's feed defines these
# values, so only wording that is plain on its face is mapped:
#   complied      the result says the violation is resolved or the property
#                 compliant. It does not say who did the work; the city's own
#                 abatement results are worded differently ("Abate ...").
#   case_closed   everything else. A dismissal, a fine, court costs or a paid
#                 citation closes the case but is not the property being lost,
#                 and the words do not say whether the owner fixed anything.
# Nothing is classed bad: no result seen on a closed case says the city took
# or demolished the property. The court orders are named in the evidence code
# so they can be counted if a bad outcome is ever added to the table's list.
# The label is the only thing kept; a value not listed is 'inactive_other'.
NASHVILLE_RESULTS: Dict[str, Tuple[str, str]] = {
    "violation resolved": ("complied", "violation_resolved"),
    "ps - resolved without legal action": ("complied", "resolved_no_legal_action"),
    "compliant": ("complied", "compliant"),
    "ps - dismissal with just cost": ("case_closed", "dismissed_with_costs"),
    "ps - dismissal with fine & just cost": ("case_closed", "dismissed_with_fine"),
    "ps - dismissed no service": ("case_closed", "dismissed_no_service"),
    "ps - non-suit": ("case_closed", "non_suit"),
    "ps - paid": ("case_closed", "paid"),
    "ps - retire": ("case_closed", "retired"),
    "admin close": ("case_closed", "admin_close"),
    "hub transferred": ("case_closed", "transferred_elsewhere"),
    "not compliant": ("case_closed", "not_compliant"),
    "ps - mandatory injunction": ("case_closed", "court_order"),
    "ps - mandatory injunction plus fine": ("case_closed", "court_order"),
    "ps - show cause / contempt order": ("case_closed", "court_order"),
    "ps - writ of attachment": ("case_closed", "court_order"),
}
# What a row closed before the result was read carries, and what reread()
# leaves behind so the same row is never picked twice.
NASHVILLE_UNREAD = "nashville:inactive"
NASHVILLE_NO_RESULT = "nashville:inactive_no_result"
NASHVILLE_NOT_CLOSED_NOW = "nashville:closed_then_not_inactive"
REREAD_SOURCE = "nashville_codes"

PROBATE_REVIEWER = "probate_pilot_review"       # _probate_control.REVIEWER
# The reviewer's own fixed sentences (_probate_control). Only the opening words
# are compared; the rest of the sentence can name a person and is never kept.
_PROBATE_REMOVED = (
    ("Parcel transferred out of the decedent's name", "transferred", "transferred"),
    ("The property was sold through", "sold_listed", "sold_listed"),
    ("The estate was reported closed", "estate_closed", "estate_closed"),
    ("Repeat publication of the same estate", "duplicate_row", "repeat_notice"),
)
_EVIDENCE = re.compile(r"[a-z0-9_:.]{1,60}")


def source_for(bot_source: Any, distress_type: Any) -> Optional[Tuple[str, str]]:
    """(lane, reader) for a ranked row, or None when no outcome is built for it."""
    return SOURCES.get((str(bot_source or ""), str(distress_type or "").upper()))


def _day(value: Any) -> Optional[date]:
    try:
        return date.fromisoformat(str(value or "")[:10])
    except ValueError:
        return None


def _code(reader: str, value: Any) -> str:
    text = str(value if value is not None else "").strip().lower()
    code = f"{reader}:{text if text in _KNOWN[reader] else ('none' if not text else 'other')}"
    return code if _EVIDENCE.fullmatch(code) else f"{reader}:other"


def ending(reader: str, seen: Dict[str, Any]) -> Tuple[str, str, Optional[str]]:
    """(outcome, evidence code, the source's own day or None) for one staged
    row as SELECT[reader] returns it. 'open' when nothing has ended."""
    status = str(seen.get("st") if seen.get("st") is not None else "").strip().lower()
    code = _code(reader, status)
    if reader == "tax_status":
        if status == "removed":
            # First seen already off the list: when and why it left is not known.
            return ("removed_before_sale", code, seen["day"]) if _day(seen.get("day")) else (OPEN, "tax_status:removed_undated", None)
        if status == "sale_held":
            return ("sale_date_passed", code, seen.get("sale")) if _day(seen.get("sale")) else (OPEN, "tax_status:sale_held_undated", None)
        return OPEN, code, None
    if reader == "probate":
        if status != "removed":
            return OPEN, code, None
        if seen.get("by") != PROBATE_REVIEWER or str(seen.get("manual") or "").lower() == "true":
            return OPEN, "probate:removed_by_another_reviewer", None      # free wording: not read
        why = str(seen.get("why") or "")
        for opening, outcome, label in _PROBATE_REMOVED:
            if why.startswith(opening):
                return outcome, f"probate:{label}", seen.get("day")
        return OPEN, "probate:removed_other", None
    outcome = _ENDINGS.get(reader, {}).get(status)
    if reader == "nashville" and outcome:
        outcome, code = nashville_closed(seen.get("res"))
    return (outcome, code, seen.get("day")) if outcome else (OPEN, code, None)


def nashville_closed(result: Any) -> Tuple[str, str]:
    """(outcome, evidence code) for a closed Nashville case from the result of
    its last activity. No result stored reads as before: closed, reason unknown."""
    text = " ".join(str(result if result is not None else "").lower().split())
    if not text:
        return "case_closed", NASHVILLE_UNREAD
    outcome, label = NASHVILLE_RESULTS.get(text, ("case_closed", "inactive_other"))
    return outcome, f"nashville:{label}"


def enrolled(ranked: Dict[str, Any], lane: str, lead_key: Any, today: date) -> Dict[str, Any]:
    """A new, open record for a lead first seen on a ranked list. ranked:
    captured_on, staging_id, bot_source, county."""
    day = today.isoformat()
    return {"staging_id": ranked["staging_id"], "pipeline_lead_key": str(lead_key or "")[:80], "lane": lane,
            "bot_source": ranked["bot_source"], "county": (str(ranked.get("county") or "").strip()[:60] or None),
            "first_ranked_on": str(ranked["captured_on"])[:10], "outcome": OPEN, "outcome_class": UNKNOWN,
            "observed_on": None, "evidence": None, "open": True, "first_checked_on": day, "last_checked_on": day,
            "next_check_on": None}


def checked(row: Dict[str, Any], reader: str, seen: Optional[Dict[str, Any]], today: date) -> Dict[str, Any]:
    """The record after one look at the staged row. seen is None when the row
    could not be read: that says nothing, so the record only moves its dates."""
    if not row["open"]:
        return row
    day = today.isoformat()
    first = _day(row["first_ranked_on"]) or today
    tracking = (today - first).days <= TRACK_DAYS
    waiting = {**row, "last_checked_on": day, "open": tracking,
               "next_check_on": (today + timedelta(days=RECHECK_DAYS)).isoformat() if tracking else None}
    if seen is None:
        return {**waiting, "evidence": "staged_row_not_read"}
    outcome, code, when = ending(reader, seen)
    if outcome == OPEN or outcome not in VOCABULARY[row["lane"]]:
        return {**waiting, "evidence": code}
    observed = _day(when)
    # The source's own day when it gives a usable one, else the day we saw it.
    observed = observed if observed and observed <= today else today
    return {**row, "outcome": outcome, "outcome_class": CLASS[outcome], "observed_on": observed.isoformat(),
            "evidence": code, "open": False, "last_checked_on": day, "next_check_on": None}


def reread(row: Dict[str, Any], seen: Optional[Dict[str, Any]], today: date) -> Dict[str, Any]:
    """A Nashville case recorded closed before its result was read, after one
    more look at the staged row. It can only say how the case closed: the
    ending, its day and the row staying closed are kept. Every answer but a
    failed read changes the evidence code, so a row is reread once."""
    if (row.get("open") or row.get("outcome") != "case_closed" or row.get("evidence") != NASHVILLE_UNREAD
            or row.get("bot_source") != REREAD_SOURCE or seen is None):
        return row
    outcome, code, _ = ending("nashville", seen)
    if outcome == OPEN:
        # The staged case is no longer shown closed. An ending is final, so
        # the row keeps it and only records that the result could not be read.
        outcome, code = "case_closed", NASHVILLE_NOT_CLOSED_NOW
    elif code == NASHVILLE_UNREAD:
        code = NASHVILLE_NO_RESULT
    return {**row, "outcome": outcome, "outcome_class": CLASS[outcome], "evidence": code,
            "last_checked_on": today.isoformat()}


def tally(rows) -> Dict[str, Dict[str, int]]:
    """lane -> outcome -> count. Nothing else from a row."""
    out: Dict[str, Dict[str, int]] = {}
    for row in rows:
        lane = out.setdefault(row["lane"], {})
        lane[row["outcome"]] = lane.get(row["outcome"], 0) + 1
    return {lane: dict(sorted(counts.items())) for lane, counts in sorted(out.items())}
