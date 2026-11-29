"""
County owner of record for a row on a trustee firm's own sale list.

A firm list prints a street, a city, a ZIP and a county. It prints no
borrower and no parcel. So the owner can only come from the county record
for the exact parcel, and only when the street settles on one parcel:

  86 Comptroller counties   the state's county roll (local index), a street
                            that has exactly one parcel in the county
  Shelby                    the County Trustee's current realty bill, a street
                            that has one billed parcel (_shelby_trustee_value)
  Hamilton                  the County Assessor's weekly export, by street
  Davidson                  Metro Nashville's public parcel layer (the one
                            davidson_parcels_bot reads), one parcel at the
                            exact street and the same ZIP
  Knox                      no permitted county source (see
                            code_case_values_bot): held, says so
  Rutherford, Williamson, Montgomery, Chester, Hickman
                            outside the state files, and no one-parcel county
                            check exists for them: held, says so

Shelby and Hamilton use code_case_values_bot's readers unchanged (one parcel
or nothing). Nothing here matches more loosely than they do: the bulk street
match in comptroller_parcels (which keeps the first of several parcels when
the owner agrees, and retries with words dropped) is not used. Two parcels at
one street, a unit the county record does not show, a different ZIP: held
with the reason. Every value passes _value_guard.require_value_evidence, and
the owner is recorded only when that same gate passes for the parcel.

What is stored: raw_payload.trustee_list_parcel, the same shape as
code_case_parcel. A county read that fails stores nothing and is tried again.
"""

from __future__ import annotations

import json
import re
import sqlite3
from datetime import date, datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Dict, Optional

from ._comptroller import _record, county_key, street_key_from_lead
from ._trustee_list_match import street_identity
from ._value_guard import BASIS, require_value_evidence

KEY = "trustee_list_parcel"
# An owner check older than this is read again while the row is on the list.
RECHECK_DAYS = 7
# A card stops relying on a check this old.
CHECK_STALE_DAYS = 21

ROOT = Path(__file__).resolve().parents[2]
COMPTROLLER_DB = ROOT / "data" / "comptroller" / "index.sqlite"
COMPTROLLER_STATE = ROOT / "data" / "comptroller" / "refresh_state.json"
COMPTROLLER_URL = "https://comptroller.tn.gov/content/dam/cot/pa/documents/landuse/maps/parcel-maps-data/"

# Counties outside the Comptroller files with no one-parcel reader here.
NOT_BUILT = ("rutherford", "williamson", "montgomery", "chester", "hickman")
NO_SOURCE = "no_permitted_county_source"
NOT_BUILT_REASON = "no_exact_county_source"

HOLD_TEXT = {
    "ambiguous_address": "More than one parcel sits at this street in the {county} County record{parcels}, so the "
                         "owner of record is not established",
    "ambiguous_parcels": "More than one parcel is billed at this street in {county} County{parcels}, so the owner of "
                         "record is not established",
    "no_county_address": "The {county} County record has no parcel at this street as the trustee's list spells it",
    "no_current_match": "No current {county} County realty bill was found for this street",
    "street_name_differs": "The {county} County record spells this street differently, so the parcel is not settled",
    "zip_differs": "The {county} County parcel at this street is in a different ZIP than the trustee's list prints",
    "unit_not_matched": "The trustee's list names a unit and the {county} County record for this street does not "
                        "show that unit",
    "unit_requires_parcel": "The street has units and the trustee's list prints no parcel number to pick one",
    "conflicting_current_bills": "The parcel at this street has more than one current bill or billed name",
    "detail_identity_conflict": "The county bill detail page does not match its own search result",
    "duplicate_county_parcel_key": "The county file lists this parcel number more than once",
    "invalid_address": "The street on the trustee's list is not a usable address",
    NO_SOURCE: "No permitted county record can be read for {county} County (the county's parcel search is closed to "
               "automated reading), so the owner of record is not established",
    NOT_BUILT_REASON: "{county} County is outside the state's county roll files and no exact-parcel county check is "
                      "built for it, so the owner of record is not established",
}


def held(reason: str, **extra: Any) -> Dict[str, Any]:
    return {"status": "held", "reason": reason, **{k: v for k, v in extra.items() if v}}


def unavailable(reason: str) -> Dict[str, Any]:
    return {"status": "unavailable", "reason": reason}


def norm_county(county: Any) -> str:
    c = re.sub(r"\s+county$", "", str(county or "").strip().lower())
    return {"de kalb": "dekalb", "vanburen": "van buren"}.get(c, c)


def _comptroller_names() -> Dict[str, str]:
    from .comptroller_refresh import COUNTIES
    return {county_key(name): name for name in COUNTIES}


def path_for(county: Any) -> str:
    """Which county record answers for this county: comptroller, shelby,
    hamilton, davidson, or the reason there is none."""
    c = norm_county(county)
    if c in ("shelby", "hamilton", "davidson"):
        return c
    if c == "knox":
        return NO_SOURCE
    if county_key(c) in _comptroller_names():
        return "comptroller"
    return NOT_BUILT_REASON


# ── County readers ──────────────────────────────────────────────────────────


def _roll_day(name: str, today: str) -> str:
    """The day the state posted this county's file, else the index's date."""
    try:
        stamp = json.loads(COMPTROLLER_STATE.read_text(encoding="utf-8"))[name]
        return parsedate_to_datetime(stamp).date().isoformat()
    except (OSError, ValueError, KeyError, TypeError):
        try:
            return datetime.fromtimestamp(COMPTROLLER_DB.stat().st_mtime, timezone.utc).date().isoformat()
        except OSError:
            return today


def comptroller_record(address: Any, county: Any, today: str) -> Dict[str, Any]:
    """The one parcel at this street in the county's roll, or the reason
    there is none. Same rule as code_case_values_bot's roll reader: one row
    for the county and street key, never the first of several."""
    ck = county_key(norm_county(county))
    if not COMPTROLLER_DB.exists():
        return unavailable("county_roll_not_loaded")
    con = sqlite3.connect(str(COMPTROLLER_DB))
    con.row_factory = sqlite3.Row
    try:
        if not con.execute("SELECT 1 FROM parcels WHERE county=? LIMIT 1", (ck,)).fetchone():
            return unavailable("county_roll_not_loaded")
        key = street_key_from_lead(address)
        if not key:
            return held("invalid_address")
        rows = con.execute("SELECT * FROM parcels WHERE county=? AND street_key=?", (ck, key)).fetchall()
    finally:
        con.close()
    if not rows:
        return held("no_county_address")
    if len(rows) > 1:
        return held("ambiguous_address", candidate_parcels=sorted(r["parcelid"] for r in rows))
    record = _record(rows[0])
    name = _comptroller_names()[ck]
    return {"status": "matched", "parcel": record["parcelid"], "record_address": record["address"],
            "owner": record["owner"], "owner_source": "Tennessee Comptroller county assessment roll",
            "value": record["appraisal"], "source": "comptroller", "observed_on": _roll_day(name, today),
            "source_url": COMPTROLLER_URL + name + ".zip", "match_method": "unique_county_street"}


def metro_key(address: Any) -> Optional[str]:
    """'5224 Horsestall Drive, Nashville, TN 37211' -> '5224 HORSESTALL DR',
    the way Metro prints PropAddr. None without a house number."""
    found = street_identity(str(address or "").split(",")[0])
    return f"{found['number']} {found['street']}" if found and found["street"] else None


def _zip(address: Any) -> Optional[str]:
    m = re.search(r"\b(\d{5})(?:-\d{4})?\s*$", str(address or ""))
    return m.group(1) if m else None


def davidson_record(reader, address: Any, today: str) -> Dict[str, Any]:
    """The one Metro parcel at this exact street, or the reason there is
    none. One request. Unlike the bulk Davidson enricher, two parcels at one
    street are never collapsed, whoever owns them."""
    from .davidson_parcels_bot import FIELDS, LAYER, _sql_list
    key = metro_key(address)
    if not key:
        return held("invalid_address")
    res = reader.fetch(LAYER, method="POST", data={"where": f"PropAddr IN ({_sql_list([key])})", "outFields": FIELDS,
                                                    "returnGeometry": "false", "f": "json"})
    if res is None or res.status_code != 200:
        return unavailable("county_read_failed")
    try:
        body = res.json()
    except ValueError:
        return unavailable("county_read_failed")
    if not isinstance(body, dict) or body.get("error") or not isinstance(body.get("features"), list):
        return unavailable("county_read_failed")
    rows = [f.get("attributes") or {} for f in body["features"]]
    if not rows:
        return held("no_county_address")
    parcels = sorted({str(r.get("STANPAR")) for r in rows if r.get("STANPAR")})
    if len(rows) != 1 or len(parcels) != 1:
        return held("ambiguous_address", candidate_parcels=parcels)
    r = rows[0]
    situs = re.sub(r"\s+", " ", str(r.get("PropAddr") or "")).strip()
    want, theirs = _zip(address), str(r.get("PropZip") or "").strip()[:5]
    if want and theirs and want != theirs:
        return held("zip_differs", candidate_parcels=parcels, candidate_address=f"{situs} {theirs}")
    return {"status": "matched", "parcel": parcels[0], "record_address": situs, "owner": r.get("Owner"),
            "owner_source": "Metro Nashville parcel record", "value": r.get("TotlAppr"),
            "source": "metro_nashville_parcels", "observed_on": today, "source_url": LAYER,
            "match_method": "unique_county_address"}


def county_found(reader, row: Dict[str, Any], today: str) -> Dict[str, Any]:
    """The county's answer for one list row. `reader` is a
    code_case_values_bot.CodeCaseValuesBot: its fetch, and its Shelby and
    Hamilton readers, used as they are."""
    path = path_for(row.get("county"))
    if path in (NO_SOURCE, NOT_BUILT_REASON):
        return held(path)
    if path == "comptroller":
        return comptroller_record(row.get("property_address"), row.get("county"), today)
    if path == "davidson":
        return davidson_record(reader, row.get("property_address"), today)
    shim = {"bot_source": row.get("bot_source"), "pipeline_lead_key": row.get("pipeline_lead_key"),
            "property_address": row.get("property_address"), "raw_payload": {}}
    return reader._shelby(shim, today) if path == "shelby" else reader._hamilton_county(shim, today)


# ── The gate: what may be stored for one row ────────────────────────────────


def gate(row: Dict[str, Any], found: Dict[str, Any], today: str) -> Dict[str, Any]:
    """The evidence to store and the columns that may be set, from one county
    answer. Pure. Mirrors code_case_values_bot.decide for a row whose county
    is its own: `write` is empty unless the parcel passes the value guard,
    and the owner is kept only when it does."""
    county = norm_county(row.get("county"))
    entry = {"id": row.get("id"), "county": county, "property_address": row.get("property_address"),
             "status": found["status"], "reason": found.get("reason"), "evidence": None, "write": {}}
    if found["status"] == "unavailable":
        return entry  # nothing recorded: the row is read again next run
    evidence = {"status": found["status"], "checked_on": found.get("checked_on") or today, "county": county}
    for key in ("reason", "candidate_parcels", "candidate_address", "parcel", "record_address", "match_method",
                "source", "source_url", "owner", "owner_source", "tax_year", "assessed_value", "tax_class"):
        if found.get(key) not in (None, "", []):
            evidence[key] = found[key]
    if found["status"] == "matched":
        value = found.get("value")
        value = int(round(float(value))) if value and float(value) > 0 else None
        patch = {"property_value": value or 1, "property_value_source": found["source"]}
        guard_row = {"county": row.get("county"), "property_address": row.get("property_address"), "raw_payload": {}}
        reason = require_value_evidence(patch, guard_row, parcel=found.get("parcel"), county=county,
                                        observed_on=found.get("observed_on"), basis=found.get("basis"),
                                        record_address=found.get("record_address"))
        if reason:
            evidence.update(status="held", reason=reason)
            evidence.pop("owner", None)
            evidence.pop("owner_source", None)
            entry.update(status="held", reason=reason)
        else:
            day = patch["property_value_as_of"]
            owner = " ".join(str(found.get("owner") or "").split())
            if owner:
                evidence.update(owner=owner, owner_as_of=day)
                if not row.get("owner_name_records"):
                    entry["write"]["owner_name_records"] = owner
            else:
                evidence.pop("owner", None)
                evidence.pop("owner_source", None)
            if value:
                evidence.update(value=value, value_basis=found.get("basis") or BASIS[found["source"]],
                                value_as_of=day)
                if not row.get("property_value"):
                    entry["write"].update(property_value=value, property_value_source=found["source"],
                                          property_value_as_of=day)
    entry["evidence"] = evidence
    return entry


def due(prior: Any, today: str) -> bool:
    """True when a row has no county check or the one it has is old."""
    try:
        return not isinstance(prior, dict) or (
            date.fromisoformat(today) - date.fromisoformat(prior["checked_on"]) >= timedelta(days=RECHECK_DAYS))
    except (KeyError, TypeError, ValueError):
        return True


def check_entry(reader, row: Dict[str, Any], today: str) -> Dict[str, Any]:
    """Plan entry for one row. A failed read gives an entry with no
    evidence, so nothing is stored."""
    try:
        found = county_found(reader, row, today)
    except Exception:  # noqa: BLE001  a failed read changes nothing
        found = unavailable("county_read_failed")
    return gate(row, found, today)


def apply_entry(client, table: str, row: Dict[str, Any], entry: Dict[str, Any], bot_source: str) -> Dict[str, bool]:
    """Write one plan entry. The stored procedure merges the evidence key and
    sets the value only where the row has none; the owner update is refused
    if an owner arrived in the meantime."""
    done = {"evidence": False, "value": False, "owner": False}
    write = entry.get("write") or {}
    payload: Dict[str, Any] = {"id": row["id"]}
    if entry.get("evidence") and entry["evidence"] != row.get("prior"):
        payload["raw_patch"] = {KEY: entry["evidence"]}
    if write.get("property_value") and not row.get("property_value"):
        payload.update({k: write[k] for k in ("property_value", "property_value_source", "property_value_as_of")})
    if len(payload) > 1:
        if int(client.rpc("apply_staging_enrichment", {"p_rows": [payload]}).execute().data or 0) != 1:
            return done
        done["evidence"] = "raw_patch" in payload
        done["value"] = "property_value" in payload
    if write.get("owner_name_records") and not row.get("owner_name_records"):
        data = (client.table(table).update({"owner_name_records": write["owner_name_records"]})
                .eq("id", row["id"]).eq("bot_source", bot_source)
                .is_("owner_name_records", "null").execute().data)
        done["owner"] = bool(data)
    return done


# ── What a card may say about a check ───────────────────────────────────────


def card_evidence(check: Any, today: date) -> Optional[Dict[str, Any]]:
    """A matched, recent check as the owner, parcel and value a sale card
    reads. None for a held, missing or old check."""
    if not isinstance(check, dict) or check.get("status") != "matched" or not check.get("owner") or not check.get("parcel"):
        return None
    try:
        if (today - date.fromisoformat(str(check.get("checked_on"))[:10])).days >= CHECK_STALE_DAYS:
            return None
    except ValueError:
        return None
    bill = check.get("source") == "shelby_trustee_assessment_estimate"
    return {"owner": check["owner"], "parcel": check["parcel"], "value": check.get("value"),
            "value_basis": check.get("value_basis"), "estimate": bill, "url": check.get("source_url"),
            "on": str(check.get("owner_as_of") or check.get("checked_on"))[:10],
            "label": f"{check.get('owner_source') or 'County parcel record'}, parcel {check['parcel']}, the only "
                     "parcel at this street",
            "role": "taxpayer on the county realty bill" if bill else "owner on the county roll", "independent": True}


def card_hold(check: Any, county: Any, today: date) -> str:
    """Why a list row has no county owner a card can rely on."""
    name = norm_county(county).title() or "the"
    if not isinstance(check, dict):
        path = path_for(county)
        if path in (NO_SOURCE, NOT_BUILT_REASON):
            return HOLD_TEXT[path].format(county=name)
        return "The county owner check has not run for this record yet, so the owner of record is not established"
    if check.get("status") == "matched":
        if not check.get("owner"):
            return f"The {name} County record for this street names no owner"
        return (f"The county owner check was last made on {check.get('checked_on')}. It is too old to rely on for a "
                "current owner")
    reason = str(check.get("reason") or "")
    parcels = check.get("candidate_parcels") or []
    text = HOLD_TEXT.get(reason)
    if not text:
        return f"The {name} County check did not settle on one parcel for this street ({reason or 'no reason recorded'})"
    return text.format(county=name, parcels=f" ({', '.join(str(p) for p in parcels[:4])})" if parcels else "")
