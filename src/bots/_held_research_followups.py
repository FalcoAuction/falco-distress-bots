"""Fact-specific free research plans. A plan is never qualification evidence."""
from __future__ import annotations

from datetime import date

from ._held_research import card_for, digest, eligible

VERSION = 1

# Ordered paths describe both implemented readers and remaining coverage gaps.
# Never substitute a paid vendor or interpret a missing search result as clearance.
PATHS = {
    "parcel_owner": ("county_assessor", "county_parcel_history", "recorded_deed"),
    "event_outcome": ("trustee_calendar", "county_tax_sale", "recorded_sale_deed", "court_order"),
    "signing_authority": ("recorded_signature", "corporate_filing", "court_order", "county_business_license"),
    "recorded_debt": ("recorded_mortgage", "recorded_assignment", "recorded_release"),
    "tax_balance": ("county_tax_balance", "county_payment_history"),
    "listing_contract": ("permitted_broker_listing", "seller_or_broker_confirmation"),
    "value": ("county_assessor", "exact_parcel_recorded_sale"),
    "public_contact": ("public_business_record", "verified_business_website"),
    "payoff": ("lender_payoff_request",),
    "willingness": ("owner_conversation",),
}
QUESTIONS = {
    "parcel_owner": "Which current deed and county parcel establish every owner of this exact asset?",
    "event_outcome": "Is the event still active, postponed, paid, withdrawn or completed on this exact asset?",
    "signing_authority": "Which dated instrument or order names the person and their capacity to sign for this asset?",
    "recorded_debt": "Which mortgages and liens attach to this parcel, and which have instrument-linked releases?",
    "tax_balance": "What is unpaid on this parcel now, separately from mortgage debt?",
    "listing_contract": "Is this asset listed, under contract or otherwise committed? Public silence proves none of these.",
    "value": "What exact-parcel value is supported, with its basis and observation date?",
    "public_contact": "Does a permitted public source tie this phone or email to the actual owner or company?",
    "payoff": "What dated payoff does each lender quote, including fees and junior liens?",
    "willingness": "Does the authorized owner want to sell and consider an auction?",
}


def mapping(value):
    return value if isinstance(value, dict) else {}


def followups(row, today, *, after=None, checks=()):
    """Persist alongside the immutable attempt, without asserting new facts.

    Existing card facts are explicitly labelled stored evidence, not reverified.
    Missing-reader paths stay parked until an adapter or material evidence changes.
    """
    if not eligible(row):
        return []
    card = after or card_for(row)
    asset, event = mapping(card.get("asset")), mapping(card.get("event"))
    decider, economics = mapping(card.get("decider")), mapping(card.get("economics"))
    values = {
        "parcel_owner": {"asset": asset, "decider": decider},
        "event_outcome": event,
        "signing_authority": decider,
        "recorded_debt": [d for d in (economics.get("known_debt") or [])
                          if isinstance(d, dict) and d.get("kind") != "delinquent_tax"],
        "tax_balance": [d for d in (economics.get("known_debt") or [])
                        if isinstance(d, dict) and d.get("kind") == "delinquent_tax"],
        "listing_contract": card.get("availability"),
        "value": {"amount": economics.get("value"), "basis": economics.get("value_basis"),
                  "source": economics.get("value_source"), "is_estimate": economics.get("value_is_estimate")},
        "public_contact": {"phone": row.get("phone"), "email": row.get("email")},
    }
    deadline = economics.get("deadline") or row.get("trustee_sale_date")
    if isinstance(deadline, dict):
        deadline = deadline.get("date")
    try:
        expired = date.fromisoformat(str(deadline)[:10]) < today
    except ValueError:
        expired = False
    out = []
    for fact, paths in PATHS.items():
        attempts = [c for c in checks if fact in c.get("facts", ())]
        direct = fact in {"payoff", "willingness"}
        item = {"id": digest([row["id"], fact, VERSION])[:24], "fact": fact,
                "question": QUESTIONS[fact], "source_order": list(paths),
                "status": "direct_confirmation" if direct else "unresolved",
                "stored_evidence": values.get(fact), "checks": attempts,
                "production_clearance": False,
                "retry_when": "material evidence or an approved free reader changes",
                "coverage": "No automatic reader for the remaining paths; no search was claimed."}
        if attempts:
            item["coverage"] = "See the dated checks. A source read alone does not resolve this fact."
        if fact == "value" and economics.get("value") is not None and economics.get("value_basis"):
            src = mapping(economics.get("value_source"))
            if src.get("url") and src.get("date") and asset.get("parcel"):
                item["status"] = "stored_evidence_available"
        if fact == "parcel_owner" and asset.get("parcel") and decider.get("verified"):
            src = mapping(decider.get("source"))
            if src.get("url") and src.get("date"):
                item["status"] = "stored_evidence_available"
        if direct:
            item["coverage"] = "Public records cannot establish this; no outreach is performed."
        if fact == "event_outcome" and expired:
            item["question"] = f"The advertised date {deadline} has passed. Find the actual outcome; do not assume a sale."
        if fact == "signing_authority":
            item["limitation"] = "Mailing contacts and business-license owners do not establish signing authority."
        if fact == "recorded_debt":
            item["limitation"] = "Recorded principal is not current debt. Name-only releases cannot clear a parcel lien."
        out.append(item)
    return out
