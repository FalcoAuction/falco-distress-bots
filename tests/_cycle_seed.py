"""The seeded database for tests/test_seeded_cycle.py.

One small, consistent dataset that a whole cycle of bots runs against. Every
person, street, phone number and parcel number here is invented: the names
and streets are made-up words, the phone numbers are in the 555-01xx range
kept for fiction, and no parcel number has a real county's format. The repo is
public; keep it that way when adding a row.

Each staging row stands for one situation that matters (STATE says which), so
a failure can name the situation and not only an id. Dates are worked out from
the day the test runs, so the sale dates stay "in range" and the old rows stay
old.
"""
from __future__ import annotations

import copy
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.bots._pilot_review import build_review, debt, source  # noqa: E402

STAGING = "homeowner_requests_staging"
LIVE = "homeowner_requests"

# Made-up words. The log check looks for these, so none may be a word a bot
# would print for another reason.
SURNAMES = ("Vextaby", "Quillfeather", "Drumlowe", "Farrowmist", "Oakenquist", "Pellamoor", "Sundrake", "Thistlewane",
            "Umberfold", "Wexcombe", "Yarrowby", "Zennifer", "Brackenlow", "Corvanth", "Dellamuir", "Eskerwood",
            "Fennimarsh", "Garrowick", "Hollowmere", "Ingledusk", "Jessamoor", "Kestrelby", "Lorrimund", "Marrowgate",
            "Nettlecombe", "Orrinvale", "Pennywhist", "Quenby", "Rookhollow", "Saltmarrow", "Tindlewick",
            "Ullesmere", "Varrowind", "Wickenholt",
            "Alderquill", "Bexcombe", "Cindermoor", "Dapplewick", "Emberlyn", "Foxhallow", "Glimmerby", "Harrowind")
STREET = "Seedling"                       # every street is "<Word>seed <Kind>" or carries this word


def rid(n: int) -> str:
    return f"00000000-0000-4000-8000-{n:012d}"


def _day(today: date, offset: int) -> str:
    return (today + timedelta(days=offset)).isoformat()


def _stamp(now: datetime, days_ago: float) -> str:
    return (now - timedelta(days=days_ago)).isoformat()


# name -> (number, what the row stands for)
STATE = {
    "clean":        (1, "a clean foreclosure, valued, sale date in range"),
    "noValue":      (2, "a foreclosure with a sale date in range and no value"),
    "rejected":     (3, "a rejected row that every enricher would otherwise work"),
    "rejectedLoan": (4, "a rejected row with a recorded loan and a value"),
    "probateHold":  (5, "an estate on a probate contact hold"),
    "reviewHold":   (6, "a foreclosure whose review card is a research hold"),
    "dnc":          (7, "a code case with a phone flagged do not call"),
    "twinA":        (8, "one of two records of the same house (notice)"),
    "twinB":        (9, "the other record of the same house (a second notice, surname first)"),
    "taxSale":      (10, "a tax sale row"),
    "codeCase":     (11, "a city code case"),
    "loan":         (12, "a foreclosure with a recorded loan amount and date"),
    "untouchedA":   (13, "a row no scanner has touched"),
    "untouchedB":   (14, "a row no scanner has touched, company owner"),
    "untouchedC":   (15, "a row no scanner has touched, no owner name"),
    "oldSale":      (16, "an old row whose sale date has passed"),
    "oldNoDate":    (17, "an old row with no sale date"),
    "promoted":     (18, "a promoted row with its live copy"),
    "ready":        (19, "a foreclosure that meets the promotion rule"),
    "hud":          (20, "an agency inventory row (never promoted)"),
    "florida":      (21, "a row outside Tennessee"),
    "verified":     (22, "a hand-verified row that meets the promotion rule"),
    "holdLoan":     (23, "a research hold with a recorded loan and a value"),
    "removedLoan":  (24, "a card marked removed with a recorded loan and a value"),
    "codePhone":    (25, "a code case with a trusted phone"),
    "estateFree":   (26, "an estate with no hold"),
    "dncCard":      (27, "a first-trace card whose owner said do not call"),
    "optedOut":     (28, "a first-trace card whose owner texted STOP"),
    "cardClean":    (29, "a first-trace card with nothing against it"),
    "generalTax":   (30, "a county-wide tax notice that names no property"),
    "misfiled":     (31, "a trustee's sale filed under taxes, with no owner or date yet"),
    "rejectedTrustee":   (32, "a rejected row from a trustee's own sale list"),
    "rejectedCode":      (33, "a rejected city code case with a phone"),
    "rejectedEstate":    (34, "a rejected estate"),
    "rejectedContinued": (35, "a rejected row graded as foreclosed whose sale date is in the future"),
    "continued":    (36, "a row graded as foreclosed whose sale was moved to a future date"),
    "graded":       (37, "a row graded a month ago as waiting for data, which now has a value"),
    "dncReady":     (38, "a foreclosure that meets the promotion rule, with a phone flagged do not call"),
    "lotA":         (39, "one of two records on one county parcel (street written in full)"),
    "lotB":         (40, "the other record on that parcel (street type left off)"),
}
NAMES = list(STATE)
ID = {name: rid(number) for name, (number, _) in STATE.items()}
WHO = {rid(number): f"{name} ({what})" for name, (number, what) in STATE.items()}
LIVE_ID = {"promoted": rid(9018), "workedLive": rid(9030)}

REJECTED = ("rejected", "rejectedLoan", "rejectedTrustee", "rejectedCode", "rejectedEstate", "rejectedContinued")
# Rows whose holds a bot must never clear, and where each hold is kept.
HOLDS = {
    "probateHold": [("raw_payload", "probate_review", "contact_hold"), ("raw_payload", "probate_review", "contact_hold_scope"),
                    ("raw_payload", "probate_review", "contact_hold_reasons"), ("raw_payload", "pilot_review", "route")],
    "reviewHold": [("raw_payload", "pilot_review", "route")],
    "holdLoan": [("raw_payload", "pilot_review", "route")],
    "removedLoan": [("raw_payload", "pilot_review", "route")],
    "dnc": [("phone_metadata", "dnc"), ("phone_metadata", "batchdata_skip_trace", "primary_dnc")],
    "dncReady": [("phone_metadata", "dnc"), ("phone_metadata", "batchdata_skip_trace", "primary_dnc")],
}

STAGING_COLUMNS = (
    "id", "bot_source", "pipeline_lead_key", "scraper_run_id", "staging_status", "staged_at", "reviewed_at", "reviewed_by",
    "rejection_reason", "property_address", "county", "full_name", "owner_name_records", "email", "phone",
    "alternate_phones", "property_value", "property_value_source", "property_value_as_of", "year_built",
    "mortgage_balance", "trustee_sale_date", "distress_type", "admin_notes", "raw_payload", "phone_metadata",
    "source_url", "priority_score", "pretrace_generation",
    "parcel_key",       # set by the database (site migration 20261226000100); a seed row sets it by hand
)
LIVE_COLUMNS = (
    "id", "source", "pipeline_lead_key", "created_at", "status", "property_address", "county", "full_name",
    "owner_name_records", "email", "phone", "alternate_phones", "property_value", "property_value_source", "year_built",
    "mortgage_balance", "trustee_sale_date", "sale_date_last_seen_at", "distress_type", "admin_notes", "raw_payload",
    "phone_metadata", "priority_score", "property_value_as_of", "submitted_at", "last_contacted_at",
    "skiptrace_fetched_at",
)


def _card(row, now, route, loans=(), lane="pre_foreclosure", by="preforeclosure_review"):
    """A review card as the lane bots build it (build_review validates it), for
    the row's own owner, address and sale date, checked yesterday."""
    today = now.date()
    checked = _day(today, -1)
    listed = source("Trustee sale list (seed)", None, checked)
    county = source("Davidson County Register of Deeds index, deed of trust instrument SEED0001", None, checked)
    owner = row.get("owner_name_records") or row.get("full_name")
    deadline = row.get("trustee_sale_date")
    card = build_review(
        lane=lane, route=route, route_reason="Seeded for the cycle test.", reviewed_by=by, county=row["county"],
        owner_names=[owner], today=today,
        event={"what": "Sale advertised", "status": "active", "checked_on": checked, "source": listed},
        asset={"description": "Home", "parcel": f"SEED-PARCEL-{row['id'][-3:]}", "address": row["property_address"],
               "tie": "The notice names this street", "source": county},
        decider={"name": owner, "role": "owner of record", "basis": "county record", "verified": True, "source": county},
        economics={"deadline": deadline, "deadline_kind": "Trustee sale date" if deadline else None,
                   "value": row.get("property_value"), "value_basis": "county appraisal", "value_is_estimate": True,
                   "value_source": county,
                   "known_debt": [debt("mortgage_original", amount, day, county, "Not a payoff.", loan_date=day) for amount, day in loans],
                   "unknowns": ["payoff"]},
        availability={"evidence": "No transfer found", "checked_on": checked, "first_call_question": "Is the loan still behind?",
                      "verify_next": ["Recheck the sale list"] if route == "research_hold" else []},
    )
    card["reviewed_at"] = _stamp(now, 1)
    return card


def staging(now: datetime):
    today = now.date()
    rows = []

    def add(name, **columns):
        number = STATE[name][0]
        surname = SURNAMES[number]
        row = {column: None for column in STAGING_COLUMNS}
        row.update({
            "id": ID[name], "bot_source": "tn_public_notice", "pipeline_lead_key": key_of(name),
            "scraper_run_id": rid(7000 + number), "staging_status": "pending", "staged_at": _stamp(now, 6),
            "property_address": f"{100 + number} {name.capitalize()}seed Lane, Nashville, TN 37000",
            "county": "Davidson", "owner_name_records": f"ORLIN {surname.upper()}", "distress_type": "PRE_FORECLOSURE",
            "raw_payload": {"body": f"NOTICE OF SALE {STREET} {number}", "scraped_at": _stamp(now, 6)},
            "pretrace_generation": 1,
        })
        card = columns.pop("card", None)
        row.update(columns)
        if card:
            row["raw_payload"] = {**row["raw_payload"], "pilot_review": _card(row, now, **card)}
        rows.append(row)
        return row

    valued = {"property_value": 310000, "property_value_source": "davidson_assessor",
              "property_value_as_of": _day(today, -40)}
    seen = lambda days=1: {"notice_tracking": {"last_seen_at": _stamp(now, days), "last_seen_by": "tn_public_notice"}}

    add("clean", trustee_sale_date=_day(today, 21), phone_metadata=seen(), **valued)
    add("noValue", trustee_sale_date=_day(today, 10), phone_metadata=seen())
    add("rejected", staging_status="rejected", rejection_reason="not a sale notice", trustee_sale_date=_day(today, 12),
        reviewed_at=_stamp(now, 3), reviewed_by="operator")
    add("rejectedLoan", staging_status="rejected", rejection_reason="duplicate of another record",
        trustee_sale_date=_day(today, 15), reviewed_at=_stamp(now, 3), reviewed_by="operator",
        card={"route": "first_trace_review", "loans": [(180000.0, "2019-06-03")]}, **valued)
    add("probateHold", bot_source="court_notices", distress_type="PROBATE", full_name="Estate of Orlin Drumlowe",
        raw_payload={"body": "NOTICE TO CREDITORS", "probate_review": {
            "stage": "letters_issued", "contact_hold": True, "contact_hold_scope": "owner_seller_solicitation",
            "contact_hold_reasons": ["sale_authority_unverified"], "sale_authority_verified": False}},
        card={"route": "research_hold", "lane": "probate", "by": "probate_pilot_review"}, **valued)
    add("reviewHold", trustee_sale_date=_day(today, 18), phone_metadata=seen(),
        card={"route": "research_hold"}, **valued)
    add("dnc", bot_source="nashville_codes", distress_type="CODE_VIOLATION", phone="6155550107",
        phone_metadata={"dnc": True, "batchdata_skip_trace": {"primary_dnc": True, "primary_confidence": 0.9}},
        raw_payload={"body": "CODE CASE", "case_number": "SEED-CASE-7"}, **valued)
    # The same house from two records, both meeting the promotion rule. The
    # second prints the owner surname first, as lists and county rolls do. Both
    # are newspaper notices: a row from a trustee's own list is put on a
    # research hold while that list is unread (as it is here, with the network
    # off), and a held card is not promoted, which would hide the pair.
    twin = {"property_address": "808 Twinseed Court, Nashville, TN 37000", "trustee_sale_date": _day(today, 25),
            "mortgage_balance": 130000}
    signal = {"mortgage_signal": {"source": "nashville_ledger_extracted", "amount": 130000}}
    add("twinA", owner_name_records="ORLIN UMBERFOLD", phone_metadata={**seen(), **signal}, **twin, **valued)
    add("twinB", owner_name_records="UMBERFOLD ORLIN",
        phone_metadata={**seen(2), **signal}, **twin, **valued)
    add("taxSale", bot_source="davidson_tax_sale", distress_type="TAX_SALE", trustee_sale_date=_day(today, 30),
        raw_payload={"body": "DELINQUENT TAX SALE", "parcel": "SEED-PARCEL-10"}, **valued)
    add("codeCase", bot_source="nashville_codes", distress_type="CODE_VIOLATION",
        raw_payload={"body": "CODE CASE", "case_number": "SEED-CASE-11"})
    add("loan", trustee_sale_date=_day(today, 20), phone_metadata=seen(),
        card={"route": "first_trace_review", "loans": [(205000.0, "2018-04-16")]}, **valued)
    add("untouchedA", staged_at=_stamp(now, 0.2))
    add("untouchedB", staged_at=_stamp(now, 0.2), owner_name_records="SEEDLING HOLDINGS LLC")
    add("untouchedC", staged_at=_stamp(now, 0.2), owner_name_records=None)
    add("oldSale", staged_at=_stamp(now, 220), trustee_sale_date=_day(today, -190), phone_metadata=seen(200), **valued)
    add("oldNoDate", staged_at=_stamp(now, 300), bot_source="nashville_codes", distress_type="CODE_VIOLATION")
    add("promoted", staging_status="promoted", reviewed_at=_stamp(now, 20), reviewed_by="auto_promoter",
        trustee_sale_date=_day(today, 14), mortgage_balance=150000,
        phone_metadata={**seen(), "mortgage_signal": {"source": "nashville_ledger_extracted", "amount": 150000}}, **valued)
    add("ready", trustee_sale_date=_day(today, 16), mortgage_balance=140000,
        phone_metadata={**seen(), "mortgage_signal": {"source": "nashville_ledger_extracted", "amount": 140000}}, **valued)
    add("hud", bot_source="hud_reo", distress_type="REO", phone="6155550120",
        phone_metadata={"phone_resolver": {"source": "county_record", "confidence": 0.9}}, **valued)
    add("florida", county="Pinellas", property_address="121 Floridaseed Lane, Largo, FL 33000",
        raw_payload={"body": "NOTICE", "state": "FL"}, trustee_sale_date=_day(today, 9))
    add("verified", staging_status="verified", reviewed_at=_stamp(now, 1), reviewed_by="operator",
        trustee_sale_date=_day(today, 19), mortgage_balance=120000,
        phone_metadata={**seen(), "mortgage_signal": {"source": "nashville_ledger_extracted", "amount": 120000}}, **valued)
    add("holdLoan", trustee_sale_date=_day(today, 22), phone_metadata=seen(),
        card={"route": "research_hold", "loans": [(190000.0, "2017-09-11")]}, **valued)
    add("removedLoan", trustee_sale_date=_day(today, 23), phone_metadata=seen(),
        card={"route": "removed", "loans": [(175000.0, "2016-02-08")]}, **valued)
    add("codePhone", bot_source="nashville_codes", distress_type="CODE_VIOLATION", phone="6155550125",
        phone_metadata={"phone_resolver": {"source": "county_record", "confidence": 0.9}},
        raw_payload={"body": "CODE CASE", "case_number": "SEED-CASE-25"}, **valued)
    add("estateFree", bot_source="court_notices", distress_type="PROBATE", full_name="Estate of Orlin Nettlecombe",
        raw_payload={"body": "NOTICE TO CREDITORS"}, **valued)
    add("dncCard", trustee_sale_date=_day(today, 24), phone_metadata=seen(), card={"route": "first_trace_review"}, **valued)
    add("optedOut", trustee_sale_date=_day(today, 26), phone_metadata=seen(), card={"route": "first_trace_review"}, **valued)
    add("cardClean", trustee_sale_date=_day(today, 27), phone_metadata=seen(), card={"route": "first_trace_review"}, **valued)
    # Two rows the notice re-reader has not seen: it rejects the first and repairs the second.
    add("generalTax", distress_type="TAX_LIEN", property_address=None, owner_name_records=None, staged_at=_stamp(now, 0.1),
        raw_payload={"excerpt": "TAXPAYERS The 2026 Real and Personal Property taxes are now due and payable. These "
                                "taxes may be paid at the Trustee's Office in the Seedling County Administration Building"})
    sale = today + timedelta(days=28)
    add("misfiled", distress_type="TAX_LIEN", owner_name_records=None, staged_at=_stamp(now, 0.1),
        raw_payload={"excerpt": f"TS#: SEED-31 Notice Of Substitute Trustee's Sale Whereas, Orlin {SURNAMES[31]}, unmarried "
                                'man by Deed of Trust (the "Deed of Trust"), dated 9/21/2023 and of record in Deed Book '
                                "9999, Page(s) 1-9, in Register's Office of Davidson County, Tennessee. Sale at public "
                                f"auction will be on {sale.month}/{sale.day}/{sale.year} on or about 10:00 AM"})
    no = {"staging_status": "rejected", "rejection_reason": "seeded as rejected", "reviewed_at": _stamp(now, 3),
          "reviewed_by": "operator"}
    add("rejectedTrustee", bot_source="brock_scott_trustee", trustee_sale_date=_day(today, 17), phone_metadata=seen(), **no)
    add("rejectedCode", bot_source="nashville_codes", distress_type="CODE_VIOLATION", phone="6155550133",
        phone_metadata={"phone_resolver": {"source": "county_record", "confidence": 0.9}}, **no, **valued)
    add("rejectedEstate", bot_source="court_notices", distress_type="PROBATE", full_name="Estate of Orlin Cindermoor", **no, **valued)
    foreclosed = lambda: {**seen(), "decision_engine": {"action": "REJECT_FORECLOSED", "decided_at": _stamp(now, 30)}}
    add("rejectedContinued", trustee_sale_date=_day(today, 13), priority_score=0, phone_metadata=foreclosed(), **no, **valued)
    add("continued", trustee_sale_date=_day(today, 13), priority_score=0, phone_metadata=foreclosed(), **valued)
    add("graded", priority_score=55, trustee_sale_date=_day(today, 29),
        phone_metadata={**seen(), "decision_engine": {"action": "HOLD_FOR_DATA", "decided_at": _stamp(now, 30)}}, **valued)
    # Promoted (a foreclosure is not gated on its phone): the flag must reach the live copy.
    add("dncReady", trustee_sale_date=_day(today, 31), mortgage_balance=125000, phone="6155550138",
        phone_metadata={**seen(), "mortgage_signal": {"source": "nashville_ledger_extracted", "amount": 125000},
                        "dnc": True, "batchdata_skip_trace": {"primary_dnc": True, "primary_confidence": 0.9}}, **valued)
    # One parcel, one house number, the street written two ways: the address
    # rule keeps these apart (one names no street type), the parcel key joins them.
    lot = {"trustee_sale_date": _day(today, 32), "mortgage_balance": 135000, "parcel_key": "davidson|SEEDPARCEL39"}
    lot_signal = {"mortgage_signal": {"source": "nashville_ledger_extracted", "amount": 135000}}
    add("lotA", property_address="139 Lotseed Lane, Nashville, TN 37000", phone_metadata={**seen(), **lot_signal}, **lot, **valued)
    add("lotB", property_address="139 Lotseed, Nashville, TN 37000", owner_name_records="FOXHALLOW ORLIN",
        phone_metadata={**seen(2), **lot_signal}, **lot, **valued)
    return rows


def key_of(name):
    return f"seedkey{STATE[name][0]:033d}"


def live(now: datetime):
    """The live copy of the promoted row, and one lead the operator is working."""
    source = next(r for r in staging(now) if r["id"] == ID["promoted"])
    base = {column: None for column in LIVE_COLUMNS}
    copy_of = {**base, **{k: copy.deepcopy(v) for k, v in source.items() if k in LIVE_COLUMNS},
               "id": LIVE_ID["promoted"], "source": "bot", "created_at": _stamp(now, 20), "submitted_at": _stamp(now, 20), "status": "new",
               "admin_notes": "bot_source=tn_public_notice", "sale_date_last_seen_at": _stamp(now, 1)}
    worked = {**base, "id": LIVE_ID["workedLive"], "source": "form", "created_at": _stamp(now, 50), "submitted_at": _stamp(now, 50), "status": "contacted",
              "property_address": "930 Formseed Lane, Nashville, TN 37000", "county": "Davidson",
              "full_name": "Orlin Quenby", "phone": "6155550130", "distress_type": None}
    return [copy_of, worked]


def health(now: datetime):
    """A finished run of each source the day before, so the watchdog has a history."""
    rows = []
    for n, source in enumerate(("tn_public_notice", "nashville_codes", "court_notices", "davidson_tax_sale",
                                "brock_scott_trustee", "hud_reo"), start=1):
        rows.append({"id": rid(5000 + n), "bot_source": source, "run_id": rid(5100 + n), "started_at": _stamp(now, 1),
                     "finished_at": _stamp(now, 0.99), "status": "ok", "fetched_count": 5, "parsed_count": 5,
                     "staged_count": 2, "duplicate_count": 3, "error_message": None, "notes": None,
                     "created_at": _stamp(now, 1)})
    return rows


RANKED = ("clean", "loan", "twinA", "taxSale", "codeCase", "estateFree", "noValue", "cardClean")


def ranked(now: datetime):
    """Yesterday's ranked list (lead_opportunities): the top of what the site scored."""
    day = _day(now.date(), -1)
    rows = []
    by_id = {r["id"]: r for r in staging(now)}
    for rank, name in enumerate(RANKED, start=1):
        s = by_id[ID[name]]
        rows.append({"captured_on": day, "rank": rank, "staging_id": s["id"], "bot_source": s["bot_source"],
                     "distress_type": s["distress_type"], "county": s["county"], "property_address": s["property_address"],
                     "owner_name": s["owner_name_records"] or s["full_name"], "property_value": s["property_value"] or 0,
                     "expected_fee": 1000.0 - rank, "fit": 0.9, "fit_label": "seed", "score": float(100 - rank),
                     "sale_date": s["trustee_sale_date"], "contact": None})
    return rows


def crm(now: datetime):
    """What the operator's side holds: one owner who said do not call, one who texted STOP."""
    return {
        "dialer_lead_workflow": [
            {"listing_slug": key_of("dncCard"), "status": "closed_lost", "next_action": None, "last_contact_at": _stamp(now, 4),
             "attempt_count": 1, "closed_lost_reason": "do_not_call", "updated_at": _stamp(now, 4)}],
        "dialer_activities": [
            {"id": "seed-activity-1", "listing_slug": key_of("dncCard"), "outcome": "do_not_call", "channel": "call",
             "occurred_at": _stamp(now, 4)}],
        "sms_outreach_state": [
            {"id": rid(8001), "listing_slug": key_of("optedOut"), "to_phone": "6155550128", "status": "opted_out", "step": 1,
             "max_steps": 3, "next_send_at": None, "last_sent_at": _stamp(now, 5), "angles_used": [],
             "enrolled_at": _stamp(now, 6), "updated_at": _stamp(now, 5)}],
        "outreach_suppressions": [],
    }


def tables(now: datetime | None = None):
    now = now or datetime.now(timezone.utc)
    return {
        STAGING: staging(now), LIVE: live(now), "bot_run_health": health(now), "lead_opportunities": ranked(now),
        "lead_field_provenance": [],
        "automation_controls": [{"name": "paid_data", "enabled": False}, {"name": "outreach", "enabled": False}],
        "pretrace_context_state": [{"singleton": True, "generation": 1}],
        "sale_date_events": [], "foreclosure_results": [], "trustee_deeds": [], "lane_outcomes": [],
        "crm_today_feedback": [], "crm_calls": [],
        **crm(now),
    }


# Column lists. The tables that have a migration in the site repo
# (supabase/migrations) are copied from it and say which one. The two lead
# tables and bot_run_health predate the migrations: their lists are the
# columns the bots themselves name, so for those a wrong column in a bot is
# only caught when it disagrees with the other bots.
COLUMNS = {
    STAGING: STAGING_COLUMNS, LIVE: LIVE_COLUMNS,
    "bot_run_health": ("id", "bot_source", "run_id", "started_at", "finished_at", "status", "fetched_count", "parsed_count",
                       "staged_count", "duplicate_count", "error_message", "notes", "created_at"),
    # 20261108_lead_opportunities.sql
    "lead_opportunities": ("captured_on", "rank", "staging_id", "bot_source", "distress_type", "county", "property_address",
                           "owner_name", "property_value", "expected_fee", "fit", "fit_label", "score", "sale_date", "contact"),
    # migrations/0042_lead_field_provenance.sql (this repo)
    "lead_field_provenance": ("id", "lead_id", "field_name", "value", "source", "confidence", "fetched_at", "metadata"),
    # 20261201000400_durable_execution_guards.sql
    "automation_controls": ("name", "enabled"),
    # 20261128000300_pretrace_invalidation.sql
    "pretrace_context_state": ("singleton", "generation"),
    # 20261224000100_sale_events_and_results.sql
    "sale_date_events": ("id", "event_key", "staging_id", "kind", "old_date", "new_date", "source", "seen_at"),
    "foreclosure_results": ("staging_id", "bot_source", "county", "first_sale_date", "sale_date", "moved_count",
                            "first_seen_on", "first_ranked_on", "last_ranked_on", "best_rank", "outcome", "reason", "buyer",
                            "price", "deed_date", "recorded_on", "evidence_source", "evidence_ref", "open", "checks",
                            "last_checked_on", "next_check_on", "updated_at"),
    "trustee_deeds": ("county", "instrument", "recorded_on", "deed_date", "address", "price", "buyer_kind", "lead_check",
                      "staging_id", "checked_on"),
    # 20261228000300_lane_outcomes.sql
    "lane_outcomes": ("staging_id", "pipeline_lead_key", "lane", "bot_source", "county", "first_ranked_on", "outcome",
                      "outcome_class", "observed_on", "evidence", "open", "first_checked_on", "last_checked_on",
                      "next_check_on", "updated_at"),
    # 20261228000100_today_feedback.sql
    "crm_today_feedback": ("id", "recorded_by", "created_at", "day", "lead_id", "pipeline_lead_key", "verdict", "reason",
                           "note", "card_position", "lead_rank", "ranked_day", "days_to_sale", "sale_window", "proof",
                           "value_flag", "next_action"),
    # 20261128000500_crm_calls.sql, 20261128000600_crm_calls_list.sql
    "crm_calls": ("id", "call_sid", "listing_slug", "staging_id", "direction", "to_phone", "from_phone", "owner_label",
                  "call_status", "dial_status", "duration_seconds", "voicemail", "recording_sid", "recording_duration",
                  "recording_channels", "recording_deleted_at", "transcript", "ai_status", "ai_result", "ai_error",
                  "log_note", "activity_id", "prior_workflow", "applied_workflow", "sms_draft_id", "email_draft",
                  "dnc_applied", "undone_at", "created_at", "updated_at", "inbox_kind", "inbox_id"),
    # 20260709_sms_outreach_state.sql
    "sms_outreach_state": ("id", "listing_slug", "to_phone", "status", "step", "max_steps", "next_send_at", "last_sent_at",
                           "angles_used", "enrolled_at", "updated_at"),
    # No migration: the columns pretrace_check_bot reads.
    "dialer_lead_workflow": ("listing_slug", "status", "next_action", "last_contact_at", "attempt_count",
                             "closed_lost_reason", "updated_at"),
    "dialer_activities": ("id", "listing_slug", "outcome", "channel", "occurred_at"),
    "outreach_suppressions": ("email", "reason"),
}
UNIQUE = {
    "lead_field_provenance": [["id"]], "automation_controls": [["name"]], "sale_date_events": [["id"], ["event_key"]],
    "foreclosure_results": [["staging_id"]], "trustee_deeds": [["county", "instrument"]],
    "lane_outcomes": [["staging_id"]], "lead_opportunities": [["captured_on", "rank"]],
}
PRIMARY = {"automation_controls": "name", "foreclosure_results": "staging_id", "lane_outcomes": "staging_id",
           "lead_opportunities": "rank", "pretrace_context_state": "singleton", "dialer_lead_workflow": "listing_slug",
           "outreach_suppressions": "email"}
DEFAULTS = {
    "foreclosure_results": {"moved_count": 0, "outcome": "pending", "open": True, "checks": 0},
    "lane_outcomes": {"outcome": "open", "outcome_class": "unknown", "open": True},
}

_LANE_WORDS = {
    ("estate", "open"), ("estate", "transferred"), ("estate", "sold_listed"), ("estate", "estate_closed"),
    ("estate", "duplicate_row"), ("tax", "open"), ("tax", "sold_at_tax_sale"), ("tax", "removed_before_sale"),
    ("tax", "sale_date_passed"), ("code", "open"), ("code", "complied"), ("code", "case_closed"), ("code", "request_closed"),
    ("code", "docket_removed"), ("code", "not_a_case")}
_RESULT_WORDS = {"pending", "unknown", "moved", "sold_lender", "sold_third_party", "sold_buyer_unclear", "ownership_changed",
                 "no_sale_recorded"}


def _need(row, *columns):
    return next((f"{c} is null" for c in columns if row.get(c) is None), None)


def _lane_outcome(r):
    """The checks of 20261228000300_lane_outcomes.sql."""
    import re
    return (_need(r, "staging_id", "pipeline_lead_key", "lane", "bot_source", "first_ranked_on", "outcome", "outcome_class",
                  "open", "first_checked_on", "last_checked_on")
            or ((r["lane"], r["outcome"]) not in _LANE_WORDS and f"({r['lane']}, {r['outcome']}) is not in the vocabulary")
            or (r["outcome_class"] not in ("good", "bad", "neutral", "unknown") and "outcome_class")
            or (r["outcome"] == "open" and r["outcome_class"] != "unknown" and "an open outcome must be unknown")
            or (r["outcome"] != "open" and r["observed_on"] is None and "an ending needs a day")
            or (r["outcome"] != "open" and r["open"] and "an ending must be closed")
            or (r["last_checked_on"] < r["first_checked_on"] and "check order")
            or (r["evidence"] is not None and not re.fullmatch(r"[a-z0-9_:.]{1,60}", r["evidence"]) and "evidence format")
            or None)


def _foreclosure_result(r):
    """20261224000100_sale_events_and_results.sql and 20261229000200_sale_no_record_outcome.sql."""
    return (_need(r, "staging_id", "bot_source", "first_sale_date", "sale_date", "moved_count", "first_ranked_on",
                  "last_ranked_on", "best_rank", "outcome", "open", "checks")
            or (r["outcome"] not in _RESULT_WORDS and f"outcome {r['outcome']}")
            or (r["outcome"] == "no_sale_recorded" and not (
                r["open"] is False and r["next_check_on"] is None and r["reason"] == "no_deed_found"
                and r["last_checked_on"] is not None and r["buyer"] is None and r["deed_date"] is None
                and r["recorded_on"] is None and r["evidence_ref"] is None) and "no_sale_recorded shape")
            or None)


def _sale_event(r):
    return (_need(r, "event_key", "staging_id", "kind", "source")
            or (r["kind"] not in ("moved", "postponed", "cancelled", "not_listed") and f"kind {r['kind']}") or None)


def _trustee_deed(r):
    return (_need(r, "county", "instrument", "recorded_on", "buyer_kind", "lead_check", "checked_on")
            or (r["buyer_kind"] not in ("lender", "third_party", "unclear") and "buyer_kind")
            or (r["lead_check"] not in ("had", "missed", "unclear") and "lead_check") or None)


def _staging(r):
    return _need(r, "id", "bot_source", "pipeline_lead_key", "staging_status")


# What the database would refuse. A refused write raises, as it would there.
CHECKS = {"lane_outcomes": _lane_outcome, "foreclosure_results": _foreclosure_result, "sale_date_events": _sale_event,
          "trustee_deeds": _trustee_deed, STAGING: _staging,
          "automation_controls": lambda r: r.get("name") not in ("paid_data", "outreach") and "name" or None}
