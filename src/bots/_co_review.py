"""NED intake into the same five-question review used by Tennessee lanes."""
from __future__ import annotations

from ._base import BotBase, LeadPayload
from ._pilot_review import build_review, debt, source


def make_lead(spec, case, today, assessor=None):
    assessor = assessor or {"status": "not_checked"}
    matched = assessor.get("status") == "matched"
    match = (assessor.get("match") or {}) if matched else {}
    src = source("County Public Trustee NED report", case["source_url"], case.get("report_date") or case.get("ned_date"))
    owner = case.get("current_owner") or " / ".join(case.get("borrowers") or [])
    amount = case.get("reported_current_amount")
    debts = ([debt("other", amount, case.get("amount_as_of"), src,
                   "Report's Current Amount for this loan, not a payoff; original note is a separate historical observation")]
             if amount is not None else [])
    value = match.get("assessor_actual_value")
    assessor_src = source("Jefferson County assessor, CC BY 4.0", assessor.get("source_url"), assessor.get("checked_on")) if matched else None
    parcel = match.get("parcel_id") if matched else case.get("parcel_id")
    verify = ["Confirm the current sale or continuance on the public trustee's current report for this exact case",
              "Confirm the exact parcel and owner on an independent county record, comparing every named owner",
              "Apply existing lead_quality ranking and the shared pretrace check after evidence review"]
    if not matched:
        verify.insert(1, "Resolve assessor access or exact address match; do not substitute a Tennessee county record")
    if not case.get("address"):
        verify.insert(0, "Read the recorded legal description to identify the property; no address was printed")
    if case.get("legal_incomplete"):
        verify.insert(0, "Read the missing legal-description exhibit before asserting the affected parcel")
    review = build_review(
        lane="pre_foreclosure", route="research_hold", reviewed_by="co_ned_review", state="CO",
        county=spec["county"], owner_names=[owner] if owner else [], today=today,
        route_reason="Recorded NED is an early signal. Original sale date is not current sale confirmation; TN evidence and ranking gates remain open.",
        event={"what": "Notice of Election and Demand recorded " + str(case.get("ned_date") or "(date missing)"),
               "status": "unknown", "checked_on": case.get("report_date") or case.get("ned_date"), "source": src},
        asset={"description": "Property printed in the public trustee's NED report", "parcel": parcel,
               "address": case.get("address"), "tie": ("Published street address" if case.get("address") else "No street address printed; legal-description review required") + ("; exact assessor match" if matched else "; parcel not independently confirmed"), "source": src},
        decider={"name": owner, "role": "Report-listed owner; authority unverified", "basis": "County report Current Owner caption, not a current deed or signer check", "verified": False, "source": src},
        economics={"deadline": None, "deadline_kind": None, "value": value,
                   "value_basis": "County actual value; assessment vintage unknown" if value is not None else None,
                   "value_is_estimate": True, "value_source": assessor_src, "known_debt": debts,
                   "unknowns": ["Current sale status", "Current title and signer", "Payoff and other liens", "Net equity"]},
        availability={"evidence": "Dated filing report only. Re-reading it does not confirm the sale is active.",
                      "checked_on": case.get("report_date") or case.get("ned_date"), "conflicts": [],
                      "first_call_question": "Have you worked anything out with the lender since this filing?",
                      "verify_next": verify})
    raw = {"state": "CO", "co_public_report": True, "kind": "pre_foreclosure", "county": spec["county"],
           "case_number": case["foreclosure_number"], "filed": case.get("ned_date"),
           "ned_recorded_date": case.get("ned_date"), "original_sale_date": case.get("original_sale_date"),
           "source_checked_on": today.isoformat(), "source_url": case["source_url"],
           "co_ned": case, "co_assessor": assessor, "pilot_review": review,
           "research_hold": True, "contact_allowed": False,
           "determination": {"strategy": "TN five-question review, lead_quality and pretrace_check",
                             "current_sale_confirmed": False, "ranked": False,
                             "rollout": "research_only_pending_guard_deployment"}}
    # Historical report debt/date and assessor candidates stay raw. They cannot
    # silently become the current debt, current deadline or ranked valuation.
    return LeadPayload(bot_source=spec["bot_source"],
        pipeline_lead_key=BotBase.make_lead_key(spec["bot_source"], case["case_key"]),
        property_address=case.get("address"), county=spec["county"], full_name=owner or None,
        owner_name_records=None, distress_type="FORECLOSURE", source_url=case["source_url"],
        admin_notes="Colorado NED research hold. See pilot_review for the same determination gates as Tennessee.", raw_payload=raw)
