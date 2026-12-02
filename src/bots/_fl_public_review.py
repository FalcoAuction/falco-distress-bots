"""Published Florida filings and sale lists remain sourced research records."""
from __future__ import annotations

import re
from datetime import date

from ._base import BotBase, LeadPayload
from ._fl_roll import TARGET_COUNTIES, county_key, parcel_tag
from ._pilot_review import build_review, debt, source


def eligible(case, today):
    if str(case.get("case_status", "")).upper() in {"CLOSED", "DISPOSED", "DISMISSED"}:
        return False
    if str(case.get("status", "")).lower() in {"cancelled", "canceled", "sold", "closed", "postponed"}:
        return False
    field = "sale_date" if case["kind"] == "foreclosure_sale" else "filed"
    try:
        when = date.fromisoformat(case.get(field, ""))
    except (ValueError, TypeError):
        return False
    delta = (when - today).days
    # Today's sales may have already ended. Never present them as open.
    return 0 < delta <= 180 if field == "sale_date" else -90 <= delta <= 0


def make_lead(spec, case, today, roll=None):
    county = spec["county"]
    names = case.get("owner_candidates") or case.get("owners") or case.get("defendants") or []
    names = [n for n in names if isinstance(n, str) and n.strip()]
    tags, matched = {}, None
    co = county_key(county)
    if roll and co:
        # Exact county parcel identifiers only. Do not use the general helper's
        # Orlando section/range permutation for unrelated county reports.
        pid = (case.get("parcel_id") or "").strip()
        if pid:
            rows = roll.db.execute("SELECT * FROM parcel WHERE co_no = ? AND parcel_id = ? LIMIT 2",
                                   (TARGET_COUNTIES[co], pid)).fetchall()
            if not rows:
                normalized = re.sub(r"[\s\-.]", "", pid).upper()
                rows = roll.db.execute("SELECT * FROM parcel WHERE co_no = ? AND "
                    "upper(replace(replace(replace(parcel_id, '-', ''), '.', ''), ' ', '')) = ? LIMIT 2",
                    (TARGET_COUNTIES[co], normalized)).fetchall()
            matched = dict(rows[0]) if len(rows) == 1 else None
        if matched is None and not pid and case.get("property_address"):
            matched = roll.parcel_at(county, case["property_address"])
            unit = re.search(r"(?:UNIT|APT|STE|#)\s*#?\s*([A-Z0-9-]+)", case["property_address"].upper())
            if matched and unit:
                actual = re.search(r"(?:UNIT|APT|STE|#)\s*#?\s*([A-Z0-9-]+)", (matched.get("situs") or "").upper())
                if not actual or actual[1] != unit[1]:
                    matched = None
        if matched:
            tags[matched["parcel_id"]] = parcel_tag(matched)
        else:
            for name in names:
                for p in roll.parcels_of(name, county):
                    tags[p["parcel_id"]] = parcel_tag(p)
    parcel = parcel_tag(matched) if matched else None
    checked = today.isoformat()
    src = source("Clerk published foreclosure report", case["source_url"], checked)
    roll_sources = [dict(r) for r in roll.db.execute(
        "SELECT name, modified FROM source WHERE kind='NAL' AND co_no=?", (TARGET_COUNTIES[co],))] if roll and co else []
    raw = {**case, "state": "FL", "fl_public_report": True, "source_checked_on": checked,
           "court_subject_unverified": not bool(parcel), "subject_ownership_unverified": True,
           "parcel_candidates": list(tags.values()), "parcel_candidate_count": len(tags),
           "parcel_candidate_basis": "published_parcel_or_address" if parcel else "owner_name_only",
           "parcel_roll_sources": roll_sources, "fl_parcel": parcel,
           "access_reviewed_on": spec["reviewed_on"], "access_basis": spec["access_basis"]}
    sale = case.get("sale_date")
    address = case.get("property_address") or (parcel or {}).get("situs")
    value = (parcel or {}).get("just_value")
    record_owner = (parcel or {}).get("owner")
    roll_src = source("Florida DOR assessment roll", "https://floridarevenue.com/property/Pages/DataPortal_RequestAssessmentRollGISData.aspx", checked)
    raw["pilot_review"] = build_review(
        lane="cre" if parcel and not parcel["residential"] else "pre_foreclosure",
        route="research_hold", reviewed_by="fl_public_foreclosure",
        route_reason="Published foreclosure signal; current title, case status and authority to sell require review.",
        county=county, owner_names=[record_owner] if record_owner else names, state="FL", today=today,
        event={"what": case.get("case_type", "Foreclosure report"), "status": "unknown", "checked_on": checked, "source": src},
        asset={"description": address or f"{len(tags)} parcel candidate(s)", "address": address,
               "parcel": (parcel or {}).get("parcel_id"),
               "tie": "Published property matched to assessment roll; title unverified." if parcel else "Published parties or address require parcel confirmation.", "source": src},
        decider={"name": record_owner or (names[0] if names else "Unknown"), "role": "owner on assessment roll" if record_owner else "named party",
                 "verified": False, "basis": "A report or assessment roll does not establish current sale authority.", "source": roll_src if parcel else src},
        economics={"value": value, "value_is_estimate": True, "value_basis": "DOR just value, not current market value", "value_source": roll_src if parcel else None,
                   "deadline": sale, "deadline_kind": "Published judicial sale" if sale else None,
                   "known_debt": [debt("judgment", case["judgment_amount"], checked, src, "Published judgment, not current payoff or total liens.")] if case.get("judgment_amount") else [],
                   "unknowns": ["Current title", "Current payoff and other liens", "Current sale status", "Owner consent"]},
        availability={"checked_on": checked, "verify_next": ["Confirm current docket and sale status.", "Match complaint/legal description to parcel and current title.", "Verify payoff, competing liens and owner sale authority."]})
    key = re.sub(r"[^A-Z0-9]", "", case["case_number"].upper())
    if sale:
        key += "|" + sale
    return LeadPayload(bot_source=spec["name"], pipeline_lead_key=BotBase.make_lead_key(spec["name"], key),
                       county=county, property_address=address, property_value=value,
                       owner_name_records=record_owner, full_name=names[0] if names else None,
                       trustee_sale_date=sale, distress_type="FORECLOSURE" if sale else "LIS_PENDENS",
                       source_url=case["source_url"], admin_notes=f"{county} {case['case_number']}: published {'sale' if sale else 'filing'}; research hold.", raw_payload=raw)
