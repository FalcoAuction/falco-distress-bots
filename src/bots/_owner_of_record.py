"""Owner of record for a staged row, from county records FALCO already holds.

One finding per row, stored at raw_payload.owner_of_record:

  status      matched      one county record, tied to this row's property
              unconfirmed  a county record is on the row, but the way it was
                           matched does not prove one parcel (see BULK)
              not_matched  no usable record, with the reason
  owner       the name as the county prints it (matched only)
  role        what the name is: owner on the roll, taxpayer on the bill,
              grantee on the last recorded sale
  source, source_label, read_on, parcel
  match       parcel_exact      the county parcel is the parcel the row's own
                                document prints
              address_one_parcel  the street has exactly one county parcel
              reviewed_record   a county record a person already reviewed
  name_check  the county name against the name in the notice or filing:
              same_person, same_surname, different, entity_owner, cannot_tell

Several parcels at one street are never a match. A record found by searching
the county for the notice's own name is not used: it would prove the name
with itself.

Name rules are the repo's own, not new ones:
  _probate_control.name_tie        first and last lead an owner segment, middle
                                   initial and Jr/Sr must not conflict
  _owner_lookup.parse_person / person_segments
  _preforeclosure_review.names_agree / split_names / is_entity / _surname_of
Parcel rules are _value_guard.parcel_forms / _doc_parcels / _parcel_conflict /
address_unit; street identity is _comptroller.street_key_from_lead.

Pure: no network, no database, no files.
"""

from __future__ import annotations

import re
from datetime import date, timedelta
from typing import Any, Dict, Iterable, List, Optional

from . import _owner_lookup as owner_lookup
from ._comptroller import street_key_from_lead
from ._preforeclosure_review import _surname_of, is_entity, names_agree, split_names
from ._probate_control import name_tie
from ._value_guard import _doc_parcels, _parcel_conflict, address_unit, iso_day, norm_county, parcel_forms

KEY = "owner_of_record"
WRITER = "owner_of_record"
VERSION = 1

# A matched finding is read again after this long; anything else sooner,
# because an assessor bot may have attached a record to the row since.
RECHECK_MATCHED_DAYS = 60
RECHECK_OTHER_DAYS = 7
# A county record read longer ago than this is flagged, not dropped.
STALE_DAYS = 120

ROLE_ROLL = "owner on the county roll"
ROLE_BILL = "taxpayer on the county realty bill"
ROLE_GRANTEE = "grantee on the last recorded sale in the county parcel layer"

# How a stored block was matched to the row by the bot that wrote it.
#   one     that bot refuses two parcels at one street
#   bulk    it may keep the first of several results, or one of several
#           parcels under one owner; the block cannot show which happened
ONE, BULK, REVIEWED = "one", "bulk", "reviewed"

_GENERATION = {"JR", "SR", "II", "III", "IV"}
_ESTATE = re.compile(r"\b(ESTATE|EST OF|HEIRS|DECEASED|DECD)\b")
_TRUST = re.compile(r"\b(TRUST|TRUSTEE|TRUSTEES|TRS|TR)\b")


# ── Names ───────────────────────────────────────────────────────────────────


def _clean(text: Any) -> str:
    return re.sub(r"\s+", " ", re.sub(r"[^A-Z0-9 ]", " ", str(text or "").upper())).strip()


def entity_kind(name: Any) -> Optional[str]:
    """estate, trust or company when the name is not a living person's."""
    text = _clean(name)
    if not text:
        return None
    if _ESTATE.search(text):
        return "estate"
    if _TRUST.search(text):
        return "trust"
    if is_entity(text) or owner_lookup._ENTITY_RE.search(text):
        return "company"
    return None


def notice_names(names: Any) -> List[str]:
    """Each party as one string, from a string or a list of strings."""
    if isinstance(names, (list, tuple)):
        out: List[str] = []
        for n in names:
            out += split_names(n) if isinstance(n, str) else []
        return out
    return split_names(names) if isinstance(names, str) else []


def _words(name: Any) -> List[str]:
    return [w for w in _clean(name).split() if w not in ("AND", "ETUX", "ETVIR", "ETAL", "ET", "UX", "VIR", "AL")]


def _generation(names: Iterable[Any]) -> set:
    return {w for n in names for w in _words(n) if w in _GENERATION}


def _initials(names: Iterable[Any]) -> set:
    return {w for n in names for w in _words(n) if len(w) == 1}


def _owner_surnames(owner: str) -> set:
    out = {s for s in (_surname_of(part) for part in split_names(owner)) if s}
    if owner == owner.upper():      # a roll line: every segment leads with the surname
        out |= {seg[0] for seg in owner_lookup.person_segments(owner) if seg and len(seg[0]) > 1}
    return out - _GENERATION


def _notice_surnames(name: str) -> set:
    """Where the surname may sit. A notice in capitals with no comma can be in
    either order, so both ends count; a first name is then never compared with
    a first name, because the county side is read in roll order."""
    if "," in name or name != name.upper():
        found = _surname_of(name)
        return {found} if found else set()
    words = [w for w in _words(name) if len(w) > 1 and w not in _GENERATION]
    return {words[0], words[-1]} if len(words) >= 2 else set()


def compare_names(owner: Any, names: Any) -> Dict[str, Any]:
    """The county's owner line against the party named in the notice."""
    owner_text = " ".join(str(owner or "").split())
    parties = notice_names(names)
    if not owner_text:
        return {"outcome": "cannot_tell", "basis": "no_county_name"}
    kind = entity_kind(owner_text)
    if kind:
        out = {"outcome": "entity_owner", "entity_kind": kind}
        if parties:
            # "ESTATE OF <the borrower>" and an LLC that is itself the notice party.
            out["names_notice_party"] = bool(names_agree(owner_text, parties))
        return out
    if not parties:
        return {"outcome": "cannot_tell", "basis": "no_name_on_the_notice"}
    people = [n for n in parties if not entity_kind(n)]
    if not people:
        return {"outcome": "different", "basis": "notice_names_an_entity"}
    if not any(len([w for w in _words(n) if len(w) > 1]) >= 2 for n in people):
        return {"outcome": "cannot_tell", "basis": "notice_name_incomplete"}

    near = False
    segments = owner_lookup.person_segments(owner_text)
    for n in people:
        tie = name_tie(n, owner_text)
        if tie != "none":
            return {"outcome": "same_person", "basis": tie}
        person = owner_lookup.parse_person(n)
        if person and any(seg[:2] == [person.last, person.first] for seg in segments):
            near = True     # first and last agree; the middle initial or Jr/Sr does not
    if near:
        return {"outcome": "same_surname", "basis": "first_and_last_agree_middle_or_generation_differs"}
    if names_agree(owner_text, people):
        mine, theirs = _generation([owner_text]), _generation(people)
        # A "Sr." printed on one side only is the same man (see _owner_lookup.segment_person).
        if mine != theirs and (mine | theirs) != {"SR"}:
            return {"outcome": "same_surname", "basis": "generation_differs"}
        a, b = _initials([owner_text]), _initials(people)
        if a and b and not (a & b):
            return {"outcome": "same_surname", "basis": "initial_differs"}
        return {"outcome": "same_person", "basis": "two_name_words"}
    theirs = set().union(*[_notice_surnames(n) for n in people])
    if _owner_surnames(owner_text) & theirs:
        return {"outcome": "same_surname", "basis": "surname_only"}
    return {"outcome": "different", "basis": "no_shared_name"}


# ── Stored county blocks ────────────────────────────────────────────────────


def _d(value: Any) -> Dict[str, Any]:
    return dict(value) if isinstance(value, dict) else {}


def _candidate(block, rule, owner, parcel, source, label, read_on=None, county=None, address=None,
               role=ROLE_ROLL, method=None, note=None) -> Optional[Dict[str, Any]]:
    owner = " ".join(str(owner or "").split())
    if not owner:
        return None
    return {"block": block, "rule": rule, "owner": owner, "parcel": str(parcel).strip() if parcel else None,
            "source": source, "label": label, "read_on": iso_day(read_on), "county": norm_county(county),
            "address": address, "role": role, "method": method, "note": note}


def candidates(row: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Every county record on the row that prints an owner, strongest first."""
    raw, meta = _d(row.get("raw_payload")), _d(row.get("phone_metadata"))
    out: List[Optional[Dict[str, Any]]] = []

    seed = _d(raw.get("preforeclosure_evidence"))
    out.append(_candidate("preforeclosure_evidence", REVIEWED, seed.get("owner"), seed.get("parcel"), "county_parcel_review",
                          seed.get("label") or "County parcel record, reviewed", seed.get("observed_on"),
                          role=seed.get("role") or ROLE_ROLL))

    for key in ("trustee_list_parcel", "code_case_parcel"):
        check = _d(raw.get(key))
        if check.get("status") == "matched":
            bill = check.get("source") == "shelby_trustee_assessment_estimate"
            out.append(_candidate(key, ONE, check.get("owner"), check.get("parcel"), check.get("source"),
                                  check.get("owner_source") or "County parcel record",
                                  check.get("owner_as_of") or check.get("checked_on"), check.get("county"),
                                  check.get("record_address"), ROLE_BILL if bill else ROLE_ROLL,
                                  check.get("match_method")))

    bill = _d(raw.get("appointment_county_evidence"))
    if bill.get("status", "verified_assessment") in ("verified_assessment", "matched", "assessment_unverified"):
        out.append(_candidate("appointment_county_evidence", ONE, bill.get("roll_owner"), bill.get("parcel_id"),
                              "shelby_trustee_bill", "Shelby County Trustee current-year realty bill",
                              bill.get("checked_on"), "shelby", bill.get("location"), ROLE_BILL, bill.get("match_method")))
    review = _d(meta.get("shelby_trustee_value_review"))
    if review.get("status") == "verified_assessment":
        out.append(_candidate("shelby_trustee_value_review", ONE, review.get("owner"), review.get("parcel_id"),
                              "shelby_trustee_bill", "Shelby County Trustee current-year realty bill",
                              review.get("checked_on"), "shelby", review.get("location"), ROLE_BILL,
                              review.get("match_method")))

    ruth = _d(raw.get("rutherford_arcgis"))
    # This layer's stored name is the Grantee of the last recorded sale, which
    # the county also lists apart from its Owner fields. Said as what it is.
    out.append(_candidate("rutherford_arcgis", ONE, ruth.get("owner"), ruth.get("parcel_id"), "rutherford_assessor",
                          "Rutherford County parcel layer", ruth.get("checked_at"), "rutherford",
                          ruth.get("property_address"), ROLE_GRANTEE))
    mont = _d(raw.get("montgomery_gis"))
    out.append(_candidate("montgomery_gis", ONE, mont.get("owner"), mont.get("parcel_id"), "montgomery_gis",
                          "Montgomery County parcel layer", mont.get("checked_at"), "montgomery",
                          mont.get("property_address")))
    will = _d(raw.get("williamson_inigo"))
    old = will.get("source_layer") == "brentwood"
    out.append(_candidate("williamson_inigo", ONE, will.get("owner"), will.get("parcel_id"), "williamson_assessor",
                          "Williamson County assessor table, as published in the City of "
                          + ("Brentwood parcel layer (loaded 2025-04-07)" if old else "Franklin parcel layer"),
                          "2025-04-07" if old else will.get("checked_at"), "williamson", will.get("property_address"),
                          note="layer_loaded_2025_04_07" if old else None))

    ham = _d(raw.get("hamilton_assessor"))
    out.append(_candidate("hamilton_assessor", BULK, ham.get("owner"), ham.get("parcel") or ham.get("parcel_id"),
                          "hamilton_assessor", "Hamilton County Assessor weekly export",
                          ham.get("file_date") or _d(raw.get("hamilton_roll_valuation")).get("assessor_file_date"),
                          "hamilton", ham.get("property_address")))
    metro = _d(raw.get("metro_parcel"))
    out.append(_candidate("metro_parcel", BULK, metro.get("owner"), metro.get("parcel") or metro.get("apn"),
                          "metro_nashville_parcels", "Metro Nashville parcel record",
                          meta.get("metro_parcel_checked"), "davidson"))
    pad = _d(raw.get("padctn"))
    out.append(_candidate("padctn", BULK, pad.get("owner"), pad.get("parcel"), "davidson_assessor",
                          "Davidson County Assessor property search", pad.get("checked_at"), "davidson"))
    comp = _d(raw.get("comptroller_parcel"))
    # Only the street match. The owner_name and debtor_name methods found the
    # parcel by searching for the notice's own name.
    if comp.get("method") in ("address", "dickson_tax_parcel", "wilson_tax_parcel"):
        out.append(_candidate("comptroller_parcel", BULK, comp.get("owner"), comp.get("parcelid"), "comptroller",
                              "Tennessee Comptroller county assessment roll", str(comp.get("version") or "")[-10:],
                              comp.get("county") or row.get("county"), comp.get("address"), method=comp.get("method")))
    return [c for c in out if c]


def _same_street(a: Any, b: Any) -> Optional[bool]:
    """None when either side is not a numbered street address."""
    ka, kb = street_key_from_lead(a), street_key_from_lead(b)
    return None if not ka or not kb else ka == kb


def _doc_forms(row: Dict[str, Any]) -> set:
    return {f for p in _doc_parcels(_d(row.get("raw_payload"))) for f in parcel_forms(p, row.get("county"))}


def _judge(row: Dict[str, Any], c: Dict[str, Any]) -> Dict[str, Any]:
    """One stored record against the row: matched, unconfirmed or the reason not."""
    county = norm_county(row.get("county"))
    if county and c["county"] and county != c["county"]:
        return {"status": "not_matched", "reason": "record_is_in_another_county"}
    if c["parcel"] and _parcel_conflict(row, c["parcel"], c["county"] or county):
        return {"status": "not_matched", "reason": "parcel_differs_from_the_document"}
    if c["parcel"] and (_doc_forms(row) & parcel_forms(c["parcel"], c["county"] or county)):
        return {"status": "matched", "match": "parcel_exact"}
    if c["rule"] == REVIEWED:
        return {"status": "matched", "match": "reviewed_record"}
    if c["rule"] == BULK:
        return {"status": "unconfirmed", "reason": "bulk_street_match_not_confirmed_to_one_parcel"}
    if c["address"]:
        # Two of the county layers were searched by the first street word only.
        if _same_street(row.get("property_address"), c["address"]) is False:
            return {"status": "not_matched", "reason": "street_differs"}
        unit = address_unit(row.get("property_address"))
        if unit and address_unit(c["address"]) != unit:
            return {"status": "not_matched", "reason": "unit_not_on_the_county_record"}
    return {"status": "matched", "match": "address_one_parcel"}


def _stale(read_on: Optional[str], today: str) -> bool:
    try:
        return (date.fromisoformat(today) - date.fromisoformat(str(read_on))).days > STALE_DAYS
    except (TypeError, ValueError):
        return False


def _row_names(row: Dict[str, Any]) -> tuple:
    """The party the notice or filing names, and where it was read. Never
    owner_name_records: that column is usually filled from the same county."""
    borrowers = _d(row.get("raw_payload")).get("borrowers")
    if notice_names(borrowers):
        return borrowers, "borrowers"
    if notice_names(row.get("full_name")):
        return row.get("full_name"), "full_name"
    return None, None


def _base(status: str, today: str, **fields: Any) -> Dict[str, Any]:
    out = {"status": status, "checked_on": today, "written_by": WRITER, "v": VERSION}
    out.update({k: v for k, v in fields.items() if v not in (None, "", [])})
    return out


def _matched(row, today, *, owner, parcel, source, label, read_on, role, match, via, note=None) -> Dict[str, Any]:
    names, where = _row_names(row)
    check = compare_names(owner, names)
    if where:
        check["compared_with"] = where
    return _base("matched", today, owner=owner, role=role, parcel=parcel, source=source, source_label=label,
                 read_on=read_on, read_date_known=bool(read_on), stale=_stale(read_on, today) or None, match=match,
                 via=via, note=note, name_check=check)


def from_blocks(row: Dict[str, Any], today: str) -> Optional[Dict[str, Any]]:
    """The finding the row's own stored county records support, or None when
    it holds none. The first matched record wins; a parcel conflict or an
    unconfirmed bulk match is reported only when nothing matched."""
    fallback = None
    for c in candidates(row):
        verdict = _judge(row, c)
        if verdict["status"] == "matched":
            return _matched(row, today, owner=c["owner"], parcel=c["parcel"], source=c["source"], label=c["label"],
                            read_on=c["read_on"], role=c["role"], match=verdict["match"], via="row:" + c["block"],
                            note=c["note"])
        rank = 2 if verdict["status"] == "unconfirmed" else 1
        if fallback is None or rank > fallback[0]:
            fallback = (rank, _base(verdict["status"], today, reason=verdict["reason"], source=c["source"],
                                    via="row:" + c["block"], read_on=c["read_on"]))
    return fallback[1] if fallback else None


# ── One-parcel county answers (local roll or county lookup) ─────────────────

_HELD = {"ambiguous_address": "several_parcels_at_this_street", "ambiguous_parcels": "several_parcels_at_this_street",
         "duplicate_county_parcel_key": "several_parcels_at_this_street",
         "no_county_address": "no_parcel_at_this_street", "no_single_parcel": "no_single_parcel_at_this_street",
         "invalid_address": "no_usable_address", "street_name_differs": "street_differs", "zip_differs": "zip_differs"}


def from_county_answer(row: Dict[str, Any], found: Dict[str, Any], today: str, via: str) -> Optional[Dict[str, Any]]:
    """A finding from one answer in the shape _trustee_list_owner's readers
    give (matched / held / unavailable). None for unavailable: a read that
    failed says nothing about the property and is tried again."""
    status = found.get("status")
    if status == "unavailable" or status not in ("matched", "held"):
        return None
    source = found.get("source")
    if status == "held":
        reason = _HELD.get(str(found.get("reason")), str(found.get("reason") or "not_settled"))
        return _base("not_matched", today, reason=reason, source=source, via=via,
                     candidate_count=len(found.get("candidate_parcels") or []) or None)
    owner = " ".join(str(found.get("owner") or "").split())
    parcel = str(found.get("parcel") or "").strip() or None
    county = norm_county(row.get("county"))
    if not owner:
        return _base("not_matched", today, reason="county_record_names_no_owner", source=source, via=via, parcel=parcel)
    if parcel and _parcel_conflict(row, parcel, county):
        return _base("not_matched", today, reason="parcel_differs_from_the_document", source=source, via=via)
    exact = bool(parcel and _doc_forms(row) & parcel_forms(parcel, county))
    if not exact:
        if _same_street(row.get("property_address"), found.get("record_address")) is False:
            return _base("not_matched", today, reason="street_differs", source=source, via=via)
        unit = address_unit(row.get("property_address"))
        if unit and address_unit(found.get("record_address")) != unit:
            return _base("not_matched", today, reason="unit_not_on_the_county_record", source=source, via=via)
    return _matched(row, today, owner=owner, parcel=parcel, source=source,
                    label=found.get("owner_source") or "County parcel record", read_on=iso_day(found.get("observed_on")),
                    role=found.get("role") or (ROLE_BILL if source == "shelby_trustee_assessment_estimate" else ROLE_ROLL),
                    match="parcel_exact" if exact else "address_one_parcel", via=via)


def no_source(today: str, reason: str) -> Dict[str, Any]:
    return _base("not_matched", today, reason=reason)


# ── Which rows, and which stored findings may be replaced ───────────────────


def locked(prior: Any) -> bool:
    """True for a finding this step must leave alone: anything it did not
    write itself, and anything a person has reviewed or set."""
    if not isinstance(prior, dict) or not prior:
        return False
    if prior.get("written_by") != WRITER:
        return True
    return any(prior.get(k) for k in ("reviewed_by", "reviewed_at", "set_by", "locked", "hand_set"))


def due(prior: Any, today: str) -> bool:
    if not isinstance(prior, dict) or not prior:
        return True
    if locked(prior):
        return False
    days = RECHECK_MATCHED_DAYS if prior.get("status") == "matched" else RECHECK_OTHER_DAYS
    try:
        return date.fromisoformat(today) - date.fromisoformat(str(prior.get("checked_on"))[:10]) >= timedelta(days=days)
    except (TypeError, ValueError):
        return True


def ordered(rows: Iterable[Dict[str, Any]], today: str) -> List[Dict[str, Any]]:
    """Rows in working order: a sale still ahead, soonest first; then ranked
    rows by rank; then the newest."""
    def key(row):
        sale = iso_day(row.get("trustee_sale_date"))
        ahead = bool(sale and sale >= today)
        rank = row.get("rank")
        return (0 if ahead else 1, sale if ahead else "", rank if isinstance(rank, (int, float)) else 10 ** 9)
    newest = sorted(rows, key=lambda r: str(r.get("staged_at") or ""), reverse=True)
    return sorted(newest, key=key)      # stable: newest first inside each group


def tally(counts: Dict[str, int], finding: Optional[Dict[str, Any]]) -> None:
    """Counts only. Nothing from a finding that could identify a person or a
    property goes into a count key."""
    if not finding:
        counts["deferred"] = counts.get("deferred", 0) + 1
        return
    status = finding["status"]
    counts[status] = counts.get(status, 0) + 1
    if status == "matched":
        for key in ("match:" + finding["match"], "source:" + str(finding.get("source")),
                    "name:" + finding["name_check"]["outcome"]):
            counts[key] = counts.get(key, 0) + 1
        if finding.get("stale"):
            counts["matched_stale_record"] = counts.get("matched_stale_record", 0) + 1
    else:
        key = "reason:" + str(finding.get("reason"))
        counts[key] = counts.get(key, 0) + 1
