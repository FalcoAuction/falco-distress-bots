"""
Review cards for Davidson appointments of substitute trustee
(davidson_substitute_trustee_bot).

The bot has already done the paid-for reading: the appointment, the deed of
trust it forecloses (original loan and date) and, from Metro's free parcel
layer, the street, parcel, owner of record and appraisal, on the strict keys
in _davidson_parcel_match. This module makes no request. It turns what is on
the staged row into the shared pilot_review card and links a sale notice
staged later for the same borrower, with the Register index linker.

The bar is the one the Shelby and Register index paths hold:

  - Owner counts as confirmed only when the Metro parcel's owner of record is
    the borrower. A different owner is a conflict and holds.
  - No certain parcel match: the property is not identified and the card holds.
  - No advertised sale date: "Early filing" research hold, with one exception
    Patrick set on 2026-12-31 (Davidson, then Shelby and Williamson). An early filing goes to
    first trace when the owner of record is the borrower, the parcel is an
    exact match, the deed of trust's loan is read, and the county appraisal
    less the loan's scheduled balance leaves EARLY_TRACE_MIN_EQUITY or more.
    Everything else about the bar is the same, and the pretrace check still
    decides whether a trace is bought.
  - The lender and the trustee are never the owner or the decider.

The same card serves Williamson appointments read from TitleSearcher
(titlesearcher_substitute_trustee_bot): a Place carries the county's source
names, and the early-trace exception applies there too. Wilson and Maury
appointments come from the same bot; each row's county picks its Place.
"""

from __future__ import annotations

from datetime import date, timedelta
from typing import Any, Dict, List, NamedTuple, Optional

from ._davidson_parcel_match import LAYER
from ._davidson_portal import BASE
from ._pilot_review import build_review, debt, source
from ._preforeclosure_review import (APPOINTMENT_QUIET_DAYS, EARLY_TRACE_MIN_EQUITY, LANE, LINK_KEY, REVIEWER,
                                     SALE_UNKNOWNS, _day, _money, is_entity, lead_time, paper_equity, split_names)
from ._register_index_review import (CONFIRMED, NOTICE_COLUMNS, NOTICE_LOOKBEHIND_DAYS, NOTICE_SOURCES,
                                     _county_spellings, link_notice, notice_identity)

TABLE = "homeowner_requests_staging"
BOT_SOURCE = "davidson_substitute_trustee"
COUNTY = "Davidson"
ROW_COLUMNS = "id,pipeline_lead_key,county,property_address,source_url,staging_status,staged_at,raw_payload"


class Place(NamedTuple):
    """The words and sources that differ by county. The rules do not."""
    key: str             # prefix of the run counts
    county: str
    bot_source: str
    register: str        # the Register source, as a card names it
    base: str            # its address
    layer_name: str      # the parcel source, as a card names it
    layer: str           # its address, when the staged match does not carry one
    parcel: str          # "Metro parcel"
    parcel_full: str     # "Metro Nashville parcel"
    assessor: str
    value_basis: str
    ties: Dict[str, str]
    early_trace: bool    # Patrick's 2026-12-31 exception (see _preforeclosure_review)


TIES = {
    "deed_instrument": "The Metro parcel record's last deed is the deed cross-referenced on deed of trust instrument {dot}",
    "legal_description": "The lot and subdivision on deed of trust instrument {dot} match exactly one Metro parcel",
    "lot_and_owner": ("The lot on deed of trust instrument {dot} and the borrower's name match exactly one Metro parcel"),
    "owner_and_subdivision": ("The borrower's name and the subdivision on deed of trust instrument {dot} match exactly "
                              "one Metro parcel"),
}


DAVIDSON = Place(
    key="davidson", county=COUNTY, bot_source=BOT_SOURCE,
    register="Davidson County Register of Deeds subscriber portal", base=BASE,
    layer_name="Metro Nashville parcel layer", layer=LAYER, parcel="Metro parcel", parcel_full="Metro Nashville parcel",
    assessor="Metro assessor",
    value_basis="Metro Nashville assessor total appraisal for the parcel. A county appraisal, not a market value",
    ties=TIES, early_trace=True)

WILLIAMSON = Place(
    key="williamson", county="Williamson", bot_source="titlesearcher_substitute_trustee",
    register="Williamson County Register of Deeds index on TitleSearcher", base="https://www.titlesearcher.com",
    layer_name="Williamson County assessor parcel table, as published in the Franklin and Brentwood parcel layers",
    layer="https://maps.brentwoodtn.gov/arcgis/rest/services/Hosted/CountyParcels/FeatureServer/0/query",
    parcel="county parcel", parcel_full="Williamson County parcel", assessor="Williamson County assessor",
    value_basis=("Williamson County assessor total market value, as published in the City of Franklin parcel layer. "
                 "A county appraisal, not a market value"),
    ties={
        "owner_and_legal": ("The borrower's name and the lot and subdivision on deed of trust instrument {dot} match "
                            "exactly one county parcel"),
        "owner_and_deed": ("The borrower's name matches exactly one county parcel whose last deed is recorded just "
                           "ahead of deed of trust instrument {dot}"),
    }, early_trace=True)


_STATE_TIES = {
    "owner_and_legal": ("The borrower's name and the lot and subdivision on deed of trust instrument {dot} match "
                        "exactly one county parcel"),
    "owner_and_deed": ("The borrower's name matches exactly one county parcel whose last deed is recorded just "
                       "ahead of deed of trust instrument {dot}"),
}

# Wilson and Maury come from the same TitleSearcher bot; a row's county says
# which card it gets. Maury's layer carries the 2025 tax year's appraisal.
WILSON = Place(
    key="wilson", county="Wilson", bot_source="titlesearcher_substitute_trustee",
    register="Wilson County Register of Deeds index on TitleSearcher", base="https://www.titlesearcher.com",
    layer_name="Wilson County assessor parcel table, as published in the county's parcel layer",
    layer="https://services2.arcgis.com/0lW6bjFI0RIjy5uB/arcgis/rest/services/Wilson_Parcels/FeatureServer/0/query",
    parcel="county parcel", parcel_full="Wilson County parcel", assessor="Wilson County assessor",
    value_basis=("Wilson County assessor total appraisal, as published in the county's parcel layer. "
                 "A county appraisal, not a market value"),
    ties=_STATE_TIES, early_trace=True)

MAURY = Place(
    key="maury", county="Maury", bot_source="titlesearcher_substitute_trustee",
    register="Maury County Register of Deeds index on TitleSearcher", base="https://www.titlesearcher.com",
    layer_name="Maury County assessor parcel table, as published in the City of Columbia parcel layer",
    layer="https://services6.arcgis.com/ubRvNDgGwwJuZMcL/arcgis/rest/services/Parcels/FeatureServer/1/query",
    parcel="county parcel", parcel_full="Maury County parcel", assessor="Maury County assessor",
    value_basis=("Maury County assessor total appraisal for the 2025 tax year, as published in the City of Columbia "
                 "parcel layer. A county appraisal more than a year old, not a market value"),
    ties=_STATE_TIES, early_trace=True)

TITLESEARCHER_PLACES = (WILLIAMSON, WILSON, MAURY)


def roll_for_link(raw: Dict[str, Any]) -> Dict[str, Any]:
    """The parcel match in the shape the Register index notice linker reads."""
    parcel = raw.get("parcel_match") if isinstance(raw.get("parcel_match"), dict) else {}
    if not parcel.get("address") or not parcel.get("owner_is_borrower"):
        return {}
    return {"status": CONFIRMED, "parcel_count": 1, "situs": parcel["address"]}


def davidson_card(row: Dict[str, Any], link: Dict[str, Any], today: date,
                  notice_carded: bool = False, ranked: Optional[bool] = None, place: Place = DAVIDSON) -> Dict[str, Any]:
    """Card for one appointment. row: id, property_address,
    source_url, raw (the staging raw_payload)."""
    raw = row.get("raw") or {}
    p = place
    instrument = str(raw.get("instrument") or "")
    recorded = _day(raw.get("recorded"))
    borrowers = split_names(raw.get("borrowers"))
    borrower_text = ", ".join(borrowers) or None
    lender = (raw.get("lenders") or [None])[0]
    trustees = ", ".join(raw.get("substitute_trustees") or [])
    parcel = raw.get("parcel_match") if isinstance(raw.get("parcel_match"), dict) else {}
    ref = raw.get("deed_of_trust") if isinstance(raw.get("deed_of_trust"), dict) else {}
    loan = raw.get("loan") if isinstance(raw.get("loan"), dict) else {}
    read_on = _day(raw.get("dot_checked_at"))
    address = parcel.get("address") or row.get("property_address")
    apn = parcel.get("apn") or raw.get("parcel_id")
    owner = parcel.get("owner") if parcel.get("owner_is_borrower") else None
    register = source(f"{p.register}, appointment of substitute trustee, "
                      f"instrument {instrument}. Behind a sign-in; look it up by instrument number",
                      row.get("source_url") or p.base, recorded)
    metro = source(f"{p.layer_name}, parcel {apn or 'not matched'}", parcel.get("source_url") or p.layer, read_on)
    age = (today - date.fromisoformat(recorded)).days if recorded else None
    linked = link.get("status") == "linked"

    what = f"Appointment of substitute trustee recorded {recorded or 'on an unknown date'} ({p.county} instrument {instrument})"
    if lender:
        what += f" for {lender}"
    if trustees:
        what += f", naming {trustees}"
    what += ". This is the step a lender takes before advertising a foreclosure sale."
    if linked:
        what += (f" A sale notice ({link['notice_id']}) was first advertised {link['first_advertised']}"
                 + (f", with the sale set for {link['sale_date']}." if link.get("sale_date") else ".")
                 + (f" The appointment was recorded {lead_time(link)}." if lead_time(link) else ""))
    else:
        what += " No sale notice for this loan has been found yet."
    passed = linked and bool(link.get("sale_date")) and link["sale_date"] < today.isoformat()
    status = "resolved" if passed else ("active" if linked or age is None or age <= APPOINTMENT_QUIET_DAYS else "unknown")

    if parcel.get("address"):
        tie = p.ties.get(parcel.get("basis"), "Matched to one " + p.parcel + " from deed of trust instrument {dot}").format(
            dot=ref.get("instrument") or "(not numbered)")
        description = "Real property securing the loan under the substitute trustee"
        if parcel.get("land_use"):
            description += f" ({str(parcel['land_use']).strip().lower()})"
        asset_src = metro
    else:
        tie, asset_src, description = "", None, "Property not yet identified"

    economics: Dict[str, Any] = {"deadline": link.get("sale_date") if linked else None,
                                 "deadline_kind": "Advertised trustee sale" if linked and link.get("sale_date")
                                 else "Unknown. No sale date advertised yet"}
    if parcel.get("total_appraisal"):
        economics.update(value=float(parcel["total_appraisal"]), value_is_estimate=False, value_source=metro,
                         value_basis=p.value_basis)
    if loan.get("original_amount"):
        dot_src = source(f"{p.register}, deed of trust instrument "
                         f"{ref.get('instrument') or '(not numbered)'}", p.base, _day(loan.get("loan_date")))
        economics["known_debt"] = [debt("mortgage_original", float(loan["original_amount"]), _day(loan.get("loan_date")),
                                        dot_src, "Original loan amount on the recorded deed of trust. Not a payoff.",
                                        loan_date=_day(loan.get("loan_date")))]
    else:
        economics["known_debt"] = []
    unknowns = list(SALE_UNKNOWNS)
    if not linked:
        unknowns.insert(0, "Sale date. None advertised yet")
    unknowns.append("Whether the default has been cured since the appointment")
    if not economics["known_debt"]:
        unknowns.append("Original loan amount (deed of trust page not read)")
    economics["unknowns"] = unknowns

    conflicts: List[str] = []
    verify: List[str] = []
    hold: Optional[str] = None
    early: Optional[str] = None
    if link.get("status") == "conflict":
        hold = "A published notice is tied to this appointment but describes a different property: " + link["reason"]
        conflicts.append(link["reason"])
        verify.append("Read the notice and the deed of trust and settle which parcel the appointment covers")
    if parcel.get("address") and not owner:
        conflicts.append(f"The {p.parcel} record is in the name of {parcel.get('owner') or 'no owner'}; the borrower "
                         f"on the appointment is {borrower_text or 'not identified'}")
        hold = hold or (f"The owner of record on the {p.parcel} and the borrower on the appointment are different "
                        "names, so who can sell is not settled")
        verify.append("Check the Register for a deed out of the borrower or an estate before treating either as the seller")
    if owner:
        decider = {"name": owner, "verified": not conflicts,
                   "role": f"Owner of record on the {p.parcel} and borrower on the appointment",
                   "basis": (f"{p.parcel_full} {apn} is in this name, and the Register indexes "
                             f"{borrower_text} as borrower on the appointment. No deed or title search has been done."),
                   "source": metro}
    else:
        decider = {"name": borrower_text, "verified": False,
                   "role": "Borrower on the appointment (Register index)" if borrower_text else "Not identified",
                   "basis": ("Named as a grantor on the appointment in the Register index. Present ownership is not "
                             "confirmed by a county record." if borrower_text
                             else "The Register index names no borrower on this filing."),
                   "source": register}

    if not hold:
        if not parcel.get("address"):
            if ref.get("instrument") and not raw.get("dot_checked_at"):
                hold = f"Deed of trust instrument {ref['instrument']} is referenced but its Register page has not been read yet"
                verify.append("The next scheduled run reads the deed of trust page")
            else:
                hold = (f"The deed of trust gives no lot and subdivision that match exactly one {p.parcel}, and no "
                        "deed number ties it to one, so the property is not identified")
                verify.append("Wait for the published sale notice, which names the street, or read the recorded "
                              "deed of trust image")
        elif any(is_entity(n) for n in [owner] + borrowers):
            hold = "The owner is a company. Who signs for it is not established"
            verify.append("Look up the entity with the Tennessee Secretary of State for its registered agent and members")
        elif economics.get("value") is None:
            hold = "Owner and parcel are verified, but there is no sourced value yet"
            verify.append(f"Read the parcel's appraisal on the {p.assessor} record")
        elif not economics.get("deadline"):
            # Patrick's rule, same as the Shelby path: an early filing with no
            # advertised sale date is research, however well verified.
            loan_text = (f", original loan {_money(economics['known_debt'][0]['amount'])} (not a payoff)"
                         if economics["known_debt"] else "")
            equity = paper_equity(economics["value"], loan)
            facts = (f"owner {owner} on the {p.parcel} matches the borrower, parcel {apn}, "
                     f"county appraisal {_money(economics['value'])}{loan_text}")
            if p.early_trace and equity is not None and equity >= EARLY_TRACE_MIN_EQUITY and status == "active":
                # Patrick's 2026-12-31 exception for Davidson (see the module note).
                early = (f"Early filing cleared for first trace before a sale date: {facts}, about {equity:.0%} "
                         f"equity on paper after the loan's scheduled balance of "
                         f"{_money(loan.get('amortized_balance') or loan['original_amount'])}. No sale date is "
                         "advertised yet")
            else:
                short = ("the 30% early-trace rule is not extended to this county" if not p.early_trace
                         and equity is not None and equity >= EARLY_TRACE_MIN_EQUITY and status == "active"
                         else "the loan amount is not read, so equity cannot be worked out" if equity is None
                         else "the appointment is too old to count as current" if equity >= EARLY_TRACE_MIN_EQUITY
                         else f"about {equity:.0%} equity on paper, under the {EARLY_TRACE_MIN_EQUITY:.0%} needed "
                              "to trace before a sale date")
                hold = (f"Early filing: {facts}; {short}. No sale date is advertised yet"
                        + (". Not on the ranked list (a ranking rule such as the fee floor excludes it, or it is not ranked yet)"
                           if ranked is False else ""))
                verify.append("Promote when a sale notice or trustee calendar date appears for this loan")
        elif ranked is False and not (linked and notice_carded):
            hold = ("Owner, parcel and value are verified, but the record is not on the ranked list (it fails a ranking "
                    "rule such as the expected fee floor, or the nightly ranking has not picked it up yet)")
            verify.append("Recheck after the next nightly ranking")
    if not borrower_text and not owner:
        verify.append("Read the recorded appointment for the borrower's name")

    availability = {
        "evidence": ((f"The {p.parcel} record still carries {owner}, so no transfer shows on the county record. "
                      if owner else "")
                     + ("A sale is advertised but has not happened. " if linked and (link.get("sale_date") or "") >= today.isoformat()
                        else "The advertised sale date has passed. " if passed
                        else "No sale has been advertised for this loan in the notices held here. ")
                     + "Listing status has not been checked.").strip(),
        "checked_on": read_on or today.isoformat(), "conflicts": conflicts,
        "first_call_question": ("A substitute trustee was appointed on your loan"
                                + (f" with {lender}" if lender else "") + f" on {recorded}. "
                                "Have you been able to work anything out with the lender since then?"),
        "verify_next": verify + ["Check for an active listing or contract before buying contact data",
                                 "Check the Register for a release, a new deed or a trustee's deed since the appointment"],
    }
    common = dict(lane=LANE, reviewed_by=REVIEWER, county=p.county, owner_names=[owner] if owner else borrowers,
                  today=today,
                  event={"what": what, "status": status, "checked_on": today.isoformat(), "source": register},
                  asset={"description": description, "parcel": apn, "address": address, "tie": tie, "source": asset_src},
                  decider=decider, economics=economics, availability=availability)
    if linked and notice_carded:
        return build_review(route="removed", route_reason=(
            f"Duplicate of the sale notice record for the same loan (notice {link['notice_id']}, record "
            f"{link['staging_id']}). {link['basis']}. Work that card; it carries the sale date."
            + (f" The appointment was recorded {lead_time(link)}." if lead_time(link) else "")), **common)
    if passed:
        return build_review(route="removed", route_reason=(
            f"The linked sale notice ({link['notice_id']}) was set for {link['sale_date']}, which has passed, and no "
            "later date is published. The pre-sale window is closed."), **common)
    if hold:
        return build_review(route="research_hold", route_reason=hold, **common)
    if early:
        return build_review(route="first_trace_review", route_reason=early + ".", **common)
    return build_review(route="first_trace_review", route_reason=(
        f"Foreclosure filing with the borrower confirmed as owner of record on the {p.parcel}, an exact parcel, "
        f"a county appraisal and a sale advertised for {economics['deadline']}."), **common)


def review_davidson(bot, client, today: date, only: Optional[set], sales: Dict[str, Dict[str, Any]],
                    linked_to: Dict[str, Dict[str, Any]], patches: Dict[str, Dict[str, Any]],
                    plan: List[Dict[str, Any]], counts: Dict[str, int], place: Place = DAVIDSON) -> None:
    """Cards for one county's staged appointments, added to the caller's batch.
    A failure here adds nothing and leaves the caller's other cards alone."""
    from ._base import BotTimeout

    mine: Dict[str, Any] = {"patches": {}, "plan": [], "counts": dict(counts), "linked": {}}
    try:
        _review(bot, client, today, only, sales, mine["linked"], mine["patches"], mine["plan"], mine["counts"], place)
    except BotTimeout:
        raise
    except Exception as exc:  # noqa: BLE001
        bot.logger.warning("%s appointment review failed (%s); no %s card changed", place.county,
                           type(exc).__name__, place.county)
        counts[f"{place.key}_failed"] = 1
        return
    counts.update(mine["counts"])
    patches.update(mine["patches"])
    plan.extend(mine["plan"])
    for key, value in mine["linked"].items():
        linked_to.setdefault(key, value)


def _review(bot, client, today: date, only: Optional[set], sales: Dict[str, Dict[str, Any]],
            linked_to: Dict[str, Dict[str, Any]], patches: Dict[str, Dict[str, Any]],
            plan: List[Dict[str, Any]], counts: Dict[str, int], place: Place = DAVIDSON) -> None:
    k = place.key
    counts.update({f"{k}_appointments": 0, f"{k}_owner_confirmed": 0, f"{k}_linked": 0, f"{k}_early": 0,
                   f"{k}_early_trace": 0})
    cutoff = (today - timedelta(days=bot.appointment_lookback_days)).isoformat()
    rows = bot._page(lambda: client.table(TABLE).select(ROW_COLUMNS).eq("bot_source", place.bot_source)
                     .in_("staging_status", ["pending", "promoted"]).gte("staged_at", cutoff))
    rows = [r for r in rows if isinstance(r.get("raw_payload"), dict) and (only is None or r["id"] in only)
            # Several counties share one bot; a row without a county is the place's own.
            and (r.get("county") or place.county).strip().lower() == place.county.lower()]
    if not rows:
        return
    recorded = [d for d in (_day(r["raw_payload"].get("recorded")) for r in rows) if d]
    since = (date.fromisoformat(min(recorded)) - timedelta(days=NOTICE_LOOKBEHIND_DAYS)).isoformat() if recorded else cutoff
    spellings = _county_spellings(place.county)
    notices: List[Dict[str, Any]] = []
    for name in NOTICE_SOURCES:
        found = bot._page(lambda: client.table(TABLE).select(NOTICE_COLUMNS).eq("bot_source", name)
                          .in_("county", spellings).in_("staging_status", ["pending", "promoted"]).gte("staged_at", since))
        notices.extend(notice_identity(r) for r in found)
    ranked = bot._ranked(client, [r["id"] for r in rows])

    for row in sorted(rows, key=lambda r: (r["raw_payload"].get("recorded") or "", r["id"]), reverse=True):
        counts[f"{k}_appointments"] += 1
        raw = dict(row["raw_payload"])
        patch: Dict[str, Any] = {}
        link = link_notice({"county": place.county, "borrowers": raw.get("borrowers"), "recorded": raw.get("recorded"),
                            "trustees": raw.get("substitute_trustees"), "roll": roll_for_link(raw)}, notices)
        if roll_for_link(raw):
            counts[f"{k}_owner_confirmed"] += 1
        if link["status"] == "linked":
            counts[f"{k}_linked"] += 1
            linked_to.setdefault(link["staging_id"], {**link, "instrument": raw.get("instrument")})
        if link["status"] != "none" and raw.get(LINK_KEY) != link:
            raw[LINK_KEY] = patch[LINK_KEY] = link
        card = davidson_card({**row, "raw": raw}, link, today,
                             notice_carded=link.get("staging_id") in sales and (only is None or link.get("staging_id") in only),
                             ranked=row["id"] in ranked, place=place)
        if card["route_reason"].startswith("Early filing cleared"):
            counts[f"{k}_early_trace"] += 1
        elif card["route"] == "research_hold" and card["route_reason"].startswith("Early filing"):
            counts[f"{k}_early"] += 1
        bot._plan_card(row["id"], raw.get("pilot_review"), card, patch, counts)
        if patch:
            patches[row["id"]] = patch
            plan.append({"id": row["id"], "kind": f"{k}_appointment", "instrument": raw.get("instrument"),
                         "keys": sorted(patch), "route": (patch.get("pilot_review") or raw.get("pilot_review") or {}).get("route"),
                         "link": link["status"]})
