"""Default-off Florida court review and conservative parcel candidates."""
from __future__ import annotations

import os
import sqlite3
from datetime import date
from pathlib import Path

from ._fl_roll import DATA_DIR, FlRoll, parcel_tag
from ._pilot_review import build_review, source


def enabled():
    return os.environ.get("FALCO_FL_EXPANSION_ENABLED", "0") == "1"


def cached_roll():
    path = Path(DATA_DIR) / "roll.sqlite"
    if not path.exists():
        return None
    return FlRoll(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True))


def review_case(lead, case, roll=None):
    """Mailing addresses and name-only matches never establish lawsuit situs.

    Values, owner of record and mailing addresses stay on sourced candidate
    parcels until a reviewer ties the instrument/estate inventory to the asset.
    This card uses the existing lead_quality research-hold gate.
    """
    probate = case["kind"] == "probate"
    names = [case["decedent"]] if probate else case["owners"]
    candidates = {}
    if roll:
        for name in names:
            for parcel in roll.parcels_of(name, lead.county):
                candidates[parcel["parcel_id"]] = parcel_tag(parcel)
    tags = list(candidates.values())
    roll_sources = []
    if roll and tags:
        from ._fl_roll import TARGET_COUNTIES, county_key
        co = TARGET_COUNTIES[county_key(lead.county)]
        roll_sources = [dict(r) for r in roll.db.execute(
            "SELECT name, modified FROM source WHERE kind = 'NAL' AND co_no = ?", (co,))]
    lead.property_address = None
    lead.property_value = None
    lane = "probate" if probate else "cre" if case.get("occupancy") == "commercial" else "pre_foreclosure"
    checked = date.today().isoformat()
    src = source("Clerk new-case export", lead.source_url, checked)
    lead.raw_payload.update(state="FL", court_subject_unverified=True,
                            parcel_candidates=tags, parcel_candidate_count=len(tags), parcel_candidate_basis="owner_name_only",
                            parcel_roll_sources=roll_sources)
    lead.raw_payload["pilot_review"] = build_review(
        lane=lane, route="research_hold", reviewed_by="fl_court_source",
        route_reason="Court filing verified; subject parcel and authority to sell require review.",
        county=lead.county, owner_names=names, state="FL",
        event={"what": case.get("citrus_case_type") or case["case_type"], "status": "unknown",
               "checked_on": checked, "source": src},
        asset={"description": f"{len(tags)} owner-name parcel candidate(s)",
               "tie": "Name matches are candidates, not confirmation of the case's property.", "source": src},
        decider={"name": case.get("petitioner") if probate else names[0],
                 "role": "petitioner" if probate else "defendant", "verified": False,
                 "basis": "Party in filing; ownership and sale authority unverified.", "source": src},
        economics={"value_is_estimate": True, "unknowns": ["Subject property", "Current mortgage payoff", "Other liens"]},
        availability={"checked_on": checked, "verify_next": [
            "Match the complaint/legal description or estate inventory to a parcel.",
            "Check current case disposition, recorded ownership and sale authority.",
            "Verify value, liens, payoff and any sale deadline."]})
    return lead
