"""Auto-promoter — moves staging leads to live (homeowner_requests)
without manual /admin/staging review.

Eligibility (the "no human review needed" gate — every condition must
pass):
  - county in Tennessee
  - owner_name_records OR full_name set
  - property_address set
  - mortgage_balance set AND from a defensible source (ROD-verified,
    nashville_ledger extracted,
    or amortized:* — written by mortgage_amortizer)
  - property_value (AVM) set
  - distress_type set (not null)
  - non-foreclosure: trusted owner phone or a named professional contact
  - review card (raw_payload.pilot_review), when there is one, is not
    routed "removed" or "research_hold"
  - NOT a duplicate of an existing live lead (match by
    pipeline_lead_key OR property_address+owner_name)
  - NOT the same house as a live lead, however the owner or the street is
    written (_same_property: same normalized address and county, or same
    county parcel key with the same house number and unit). Such a row
    stays where it is and phone_metadata.auto_promoter says which live
    lead it duplicates.

For each promotable staging lead:
  1. INSERT into homeowner_requests with translated columns
     (bot_source → source; drop staging-only fields)
  2. UPDATE staging row: staging_status='promoted', reviewed_at=now,
     reviewed_by='auto_promoter'
  3. record_field provenance entry for mortgage_balance with the
     actual data source (rod_lookup, hmda_match, etc.)

Idempotent — re-running skips already-promoted leads.

Run via:
  python -m src.bots.auto_promoter_bot

Env:
  FALCO_AUTO_PROMOTE_SAMPLE  (=1 for dry-run, no writes)
  FALCO_AUTO_PROMOTE_MAX     (default 500)
"""
from __future__ import annotations

import os
import sys
import traceback as tb
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set

from ._base import BotBase, _supabase
from ._provenance import record_field
from ._address import is_natural_person
from ._paid import paid_data_enabled
from ._same_property import home, property_key
from ._slim_read import phone_metadata_now
from ._field_confidence import phone_trust
from ._warn_gate import is_tn_warn
from ._land_qualification import land_gate
from ._free_data import entity_eligible, inventory_or_complaint_hold, johnson_board_research, professional_contact_ready
from ._twilio_lookup import (
    get_twilio_client,
    normalize_phone_e164,
    is_lookup_stale,
    lookup_phone_safe,
)


# All 41 Middle TN counties (free enrichment; paid bots keep their own lists).
from ._regions import TN_COUNTIES as FOCUS_COUNTIES  # noqa: E402  (statewide since 2026-11-20)

# Distress types where mortgage data IS the pitch (we walk through equity
# math, payoff scenarios, etc.). These keep the strict defensible-mortgage
# gate.
MORTGAGE_REQUIRED_DISTRESS = {
    "PRE_FORECLOSURE", "PREFORECLOSURE", "TRUSTEE_NOTICE", "LIS_PENDENS",
    "FORECLOSURE", "NOD", "SOT", "SUBSTITUTION_OF_TRUSTEE",
    "NOTICE_OF_DEFAULT", "BANKRUPTCY",
    # Bankruptcy events that free the lender to foreclose (bankruptcy_events_bot).
    "BK_DISMISSED", "BK_DISMISSAL_MOTION", "BK_STAY_RELIEF", "BK_ABANDONED",
}

# For non-foreclosure distress (DEMOLITION, CODE_VIOLATION, TAX_LIEN,
# PROBATE, FSBO), the conversation is about the cost commitment / liability
# / liquidity, not the mortgage. Free-and-clear owners are MORE attractive,
# not less. Promote on: phone + address + distress + owner name.


def _normalize_county(c: Optional[str]) -> str:
    if not c:
        return ""
    return c.lower().strip().replace(" county", "").strip()


def _is_defensible(pm: Dict[str, Any]) -> tuple:
    """Return (defensible: bool, source_label: str) for a phone_metadata blob."""
    if not isinstance(pm, dict):
        return False, ""
    if pm.get("rod_lookup"):
        return True, "ustitlesearch_rod"
    sig = pm.get("mortgage_signal") or {}
    if not isinstance(sig, dict):
        sig = {}
    src = sig.get("source")
    if src == "ustitlesearch_rod":
        return True, "ustitlesearch_rod"
    if src == "nashville_ledger_extracted":
        return True, "nashville_ledger_extracted"
    # A balance scheduled from a recorded deed of trust the lane card cites
    # (register index or published notice) is an estimate from a recorded fact.
    amortized = pm.get("mortgage_balance_amortized") or {}
    if isinstance(amortized, dict) and amortized.get("source") == "recorded_deed_of_trust" and amortized.get("source_label"):
        return True, "recorded_deed_of_trust"
    # HMDA identifies a possible origination, never a verified current balance.
    return False, ""


# Review card routes (_pilot_review.ROUTES) that keep a row out of the live
# table: "removed" is out of pursuit, "research_hold" has a named fact still
# unchecked. The other routes, and a row with no card, promote as before.
REVIEW_REFUSED = ("removed", "research_hold")


def review_refusal(row: Dict[str, Any]) -> Optional[str]:
    """The route of the row's review card when that route refuses promotion,
    else None. Read on every run and stored nowhere, so a row whose hold
    lifts is promoted by the next run."""
    raw = row.get("raw_payload")
    card = raw.get("pilot_review") if isinstance(raw, dict) else None
    route = card.get("route") if isinstance(card, dict) else None
    return route if route in REVIEW_REFUSED else None


# Where a staged row says it was not promoted because its house is already
# live: phone_metadata[NOTE_KEY] = {"not_promoted": HOUSE_LIVE, "live_key",
# "live_id", "matched_on": "address" | "parcel", "noted_at"}. The row keeps
# its status, its flags and its phones, so the site's house opt-out check
# still finds it by address and parcel, and a later tool can merge the two.
NOTE_KEY = "auto_promoter"
HOUSE_LIVE = "house_already_live"
PARCEL_CHUNK = 80


def house_note(row: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """The row's "house already live" note, or None."""
    pm = row.get("phone_metadata")
    note = pm.get(NOTE_KEY) if isinstance(pm, dict) else None
    return note if isinstance(note, dict) and note.get("not_promoted") == HOUSE_LIVE else None


def live_twin(house: Optional[str], parcel: Any, by_house: Dict[str, Dict[str, Any]],
              by_parcel: Dict[str, List[Dict[str, Any]]]) -> Optional[Dict[str, Any]]:
    """The live lead for this house, with how it was matched, or None.
    house: _same_property.property_key of the staged row. No key (an empty or
    partial address) never matches, by address or by parcel."""
    if not house:
        return None
    if house in by_house:
        return {**by_house[house], "matched_on": "address"}
    for other in by_parcel.get(parcel or "", ()):
        if other["home"] == home(house):
            return {"key": other["key"], "id": other["id"], "matched_on": "parcel"}
    return None


def _line_type_metadata(tw: Dict[str, Any]) -> Dict[str, Any]:
    """The history line for a phone's line type. The time of the lookup is
    left out: the same line type from the same carrier is one observation,
    fetched_at already says when it was last seen, and a timestamp here made
    every repeat look new to the one-row-per-observation rule."""
    return {"carrier": tw.get("carrier_name"), "promoted_via": "auto_promoter"}


# Columns shared between staging + live. Translated when promoting.
SHARED_COLUMNS = (
    "pipeline_lead_key", "property_address", "county", "full_name",
    "owner_name_records", "email", "phone", "property_value", "property_value_source", "year_built",
    "mortgage_balance", "trustee_sale_date", "distress_type",
    "admin_notes", "raw_payload", "priority_score", "phone_metadata",
    "alternate_phones",
)


class AutoPromoterBot(BotBase):
    name = "auto_promoter"
    description = (
        "Promotes Tennessee staging leads to live homeowner_requests "
        "without manual review when defensible-mortgage gate passes."
    )
    throttle_seconds = 0
    expected_min_yield = 0
    max_leads_per_run = 500

    def scrape(self) -> List[Any]:
        return []

    def run(self) -> Dict[str, Any]:
        started = datetime.now(timezone.utc)
        self._report_health(
            status="running", started_at=started, finished_at=None,
            fetched_count=0, parsed_count=0, staged_count=0, duplicate_count=0,
        )

        client = _supabase()
        if client is None:
            return self._fail(started, "no_supabase_client")

        sample = os.environ.get("FALCO_AUTO_PROMOTE_SAMPLE") == "1"
        max_per_run = int(
            os.environ.get("FALCO_AUTO_PROMOTE_MAX", self.max_leads_per_run)
        )

        # Build the set of pipeline_lead_keys + (address+owner) tuples
        # already in live, to skip duplicates.
        live_keys: Set[str] = set()
        live_addr_owner: Set[tuple] = set()
        # The same read also answers "is this house already live": house key
        # (_same_property) -> the live lead. No second pass over the table.
        live_house: Dict[str, Dict[str, Any]] = {}
        live_ids: Dict[str, Optional[str]] = {}   # live id -> its pipeline key
        try:
            last_id = None
            while True:
                q = client.table("homeowner_requests").select(
                    "id, pipeline_lead_key, property_address, county, owner_name_records, full_name"
                ).order("id").limit(1000)
                if last_id:
                    q = q.gt("id", last_id)
                rows = q.execute().data or []
                if not rows:
                    break
                for row in rows:
                    if row.get("pipeline_lead_key"):
                        live_keys.add(row["pipeline_lead_key"])
                    addr = (row.get("property_address") or "").strip().lower()
                    name = ((row.get("owner_name_records") or row.get("full_name") or "")
                             .strip().lower())
                    if addr and name:
                        live_addr_owner.add((addr, name))
                    live_ids[row["id"]] = row.get("pipeline_lead_key")
                    house = property_key(row.get("property_address"), row.get("county"))
                    if house:
                        live_house.setdefault(house, {"key": row.get("pipeline_lead_key"), "id": row["id"]})
                if len(rows) < 1000:
                    break
                last_id = rows[-1]["id"]
        except Exception as e:
            # Without the full index every duplicate check passes, so a
            # read failure here would copy live leads in a second time.
            self.logger.error(f"could not load live key index: {e}")
            return self._fail(started, f"live_key_index_unread: {type(e).__name__}")

        self.logger.info(
            f"live key index: {len(live_keys)} pipeline_lead_keys, "
            f"{len(live_addr_owner)} addr+owner pairs"
        )

        # Lazy-init Twilio client for real-time phone validation on
        # promote. None when env not set or twilio pkg missing — in
        # that case we still promote (graceful degradation), but log
        # a warning so we know phones are going to the dialer
        # unvalidated.
        twilio_client = get_twilio_client() if paid_data_enabled() and not sample else None
        if twilio_client is None:
            self.logger.info(
                "Twilio client unavailable (env or pkg) — promoting "
                "without real-time phone validation"
            )

        # Pull eligible staging candidates
        promoted = 0
        held_inventory_or_complaint = 0
        held_johnson_board = 0
        held_review = {route: 0 for route in REVIEW_REFUSED}
        skipped_not_defensible = 0
        skipped_missing_field = 0
        skipped_dup = 0
        skipped_same_house = 0
        skipped_already_promoted = 0
        skipped_business_owner = 0
        twilio_validated_at_promote = 0
        errors = 0
        attempted = 0

        # Page by id, not by offset: promoting a row takes it out of this
        # filter, which shifts every later offset and skips unread rows.
        last_id = None
        read_error: Optional[str] = None
        while True:
            try:
                q = (
                    client.table("homeowner_requests_staging")
                    .select("*")
                    # 'verified' = a human approved the row in /admin/staging.
                    # Those were previously invisible here, so hand-reviewed
                    # leads sat in staging forever instead of reaching the
                    # dialer. Include them alongside untouched 'pending' rows.
                    .in_("staging_status", ["pending", "verified"])
                    # Every path below needs both. Asking for them here keeps
                    # about half the staging table from being downloaded.
                    .not_.is_("property_address", "null")
                    .not_.is_("distress_type", "null")
                    .order("id")
                    .limit(1000)
                )
                if last_id:
                    q = q.gt("id", last_id)
                r = q.execute()
            except Exception as e:
                self.logger.error(f"staging query after id {last_id}: {e}")
                read_error = f"staging_read_incomplete: {type(e).__name__}"
                break
            rows = getattr(r, "data", None) or []
            if not rows:
                break
            # Rows of this page that pass the gate, in scan order, so the one
            # parcel lookup below can ask for all of them at once.
            ready: List[tuple] = []
            for row in rows:
                if attempted >= max_per_run:
                    break
                if inventory_or_complaint_hold(row):
                    held_inventory_or_complaint += 1
                    continue
                if johnson_board_research(row):
                    held_johnson_board += 1
                    continue
                refused = review_refusal(row)
                if refused:
                    held_review[refused] += 1
                    continue
                noted = house_note(row)
                if noted and (noted.get("live_id") in live_ids
                              or (noted.get("live_key") and noted.get("live_key") in live_keys)):
                    # Already found to be a second record of a live house,
                    # and that lead is still live: nothing to read or write.
                    skipped_same_house += 1
                    continue
                # Eligibility checks — gate shape depends on distress type.
                # Foreclosure family needs defensible mortgage data
                # (the pitch is equity-protect, math sheet, etc.).
                # Non-foreclosure (demo / CV / tax lien / probate / FSBO)
                # promotes on phone + address + distress signal alone.
                if _normalize_county(row.get("county")) not in FOCUS_COUNTIES:
                    continue
                if not (row.get("owner_name_records") or row.get("full_name")):
                    skipped_missing_field += 1
                    continue
                if not row.get("property_address"):
                    skipped_missing_field += 1
                    continue
                if not row.get("distress_type"):
                    skipped_missing_field += 1
                    continue
                # Entity-owned assets are eligible only in supported asset lanes.
                owner = (row.get("owner_name_records") or row.get("full_name") or "")
                if not is_natural_person(owner) and not entity_eligible(row):
                    skipped_business_owner += 1
                    continue
                dt = (row.get("distress_type") or "").upper()
                is_foreclosure_family = dt in MORTGAGE_REQUIRED_DISTRESS
                pm = row.get("phone_metadata") or {}
                source_label: str

                if is_foreclosure_family:
                    # Strict gate: needs property_value + mortgage_balance
                    # + defensible mortgage signal. The pitch math doesn't
                    # work without these.
                    if not row.get("property_value"):
                        skipped_missing_field += 1
                        continue
                    if not row.get("mortgage_balance"):
                        skipped_missing_field += 1
                        continue
                    defensible, source_label = _is_defensible(pm)
                    if not defensible:
                        skipped_not_defensible += 1
                        continue
                else:
                    # A named professional contact is a valid research route; keep
                    # it separate from the paid-service homeowner phone field.
                    if not (phone_trust(row).trusted_for_hard_gate or professional_contact_ready(row)):
                        skipped_missing_field += 1
                        continue
                    source_label = f"non_foreclosure_{dt.lower()}"

                if is_tn_warn(row) or not land_gate(row, client=client):
                    skipped_missing_field += 1
                    continue
                attempted += 1
                ready.append((row, source_label))

            # Promoted staged records on the parcels of this page's rows.
            # The live table has no parcel key; the staged record of a live
            # lead does. Asked only for rows about to be promoted.
            try:
                live_parcels = self._live_on_parcels(
                    client, [r.get("parcel_key") for r, _ in ready if r.get("pipeline_lead_key") not in live_keys],
                    live_keys, live_ids)
            except Exception as e:
                # Never promote past an unread duplicate check: the rows stay
                # pending and the next run reads again.
                self.logger.error(f"parcel lookup after id {last_id}: {type(e).__name__}")
                read_error = f"parcel_index_unread: {type(e).__name__}"
                break

            for row, source_label in ready:
                pm = row.get("phone_metadata") or {}

                # Duplicate check
                key = row.get("pipeline_lead_key")
                if key and key in live_keys:
                    skipped_already_promoted += 1
                    continue
                addr = (row.get("property_address") or "").strip().lower()
                name = ((row.get("owner_name_records") or row.get("full_name") or "")
                         .strip().lower())
                if (addr, name) in live_addr_owner:
                    skipped_dup += 1
                    continue
                # The house, not the spelling: two sources print one owner
                # two ways ("FIRST LAST", "LAST FIRST") and one street two
                # ways. Rows are taken in id order, as the exact-pair check
                # above always took them, so of two staged records of one
                # house the first is promoted and the second is noted.
                house = property_key(row.get("property_address"), row.get("county"))
                twin = live_twin(house, row.get("parcel_key"), live_house, live_parcels)
                if twin:
                    skipped_same_house += 1
                    if not sample:
                        self._note_house_live(client, row, twin)
                    continue
                if isinstance(pm, dict):
                    # A note about a lead that is no longer live.
                    pm.pop(NOTE_KEY, None)

                # Build live row. Live table types differ from staging
                # for monetary fields — coerce float → int.
                live_row: Dict[str, Any] = {}
                INT_FIELDS = {"property_value", "mortgage_balance"}
                for col in SHARED_COLUMNS:
                    val = row.get(col)
                    if val is None:
                        continue
                    if col in INT_FIELDS and isinstance(val, (int, float)):
                        live_row[col] = int(round(float(val)))
                    else:
                        live_row[col] = val
                # Live table's `source` column has a CHECK constraint
                # accepting 'bot' for all automated ingestion. The
                # specific scraper that found the lead is preserved in
                # staging.bot_source and in admin_notes.
                live_row["source"] = "bot"
                # Track origin scraper in admin_notes if not already there
                if row.get("bot_source"):
                    existing_notes = live_row.get("admin_notes") or ""
                    bot_tag = f"bot_source={row['bot_source']}"
                    if bot_tag not in existing_notes:
                        live_row["admin_notes"] = (
                            existing_notes + " · " if existing_notes else ""
                        ) + bot_tag

                if sample:
                    mb = row.get("mortgage_balance")
                    mb_str = f"${mb:,.0f}" if mb else "—"
                    self.logger.info(
                        f"  SAMPLE would promote id={row['id'][:8]} "
                        f"county={row.get('county')} "
                        f"name={(row.get('owner_name_records') or row.get('full_name'))[:30]} "
                        f"src={source_label} mort={mb_str}"
                    )
                    promoted += 1
                    continue

                # Real-time Twilio Lookup on promote — every lead going
                # into the dialer gets line_type_intelligence so Chris
                # knows mobile vs landline vs disconnected before he
                # picks up the phone. The nightly middle_tn_twilio_lookup
                # bot also runs, but it does a sweep; this guarantees
                # every newly-promoted lead is validated at the moment
                # it becomes callable.
                #
                # We update pm in-place so the validation rides into the
                # live insert via the phone_metadata column we'll set
                # below. Skip if Twilio unavailable, missing/unparseable
                # phone, or recent (<30d) validation already exists.
                if twilio_client is not None and paid_data_enabled():
                    e164 = normalize_phone_e164(row.get("phone"))
                    if e164:
                        existing_lookup = pm.get("twilio_lookup") or {}
                        if is_lookup_stale(existing_lookup):
                            try:
                                lookup_payload = lookup_phone_safe(
                                    twilio_client, e164, database=client,
                                    row={**row, "__table__": "homeowner_requests_staging"})
                                pm["twilio_lookup"] = lookup_payload
                                twilio_validated_at_promote += 1
                            except Exception as e:
                                self.logger.warning(
                                    f"  twilio lookup raised on promote "
                                    f"id={row['id'][:8]}: {e}"
                                )

                # Make sure the (possibly updated) phone_metadata
                # rides into the live insert. We may have just added
                # twilio_lookup, and want notice_tracking + sale_status +
                # mortgage_signal preserved from staging.
                if pm:
                    live_row["phone_metadata"] = pm

                # Insert into live. Capture the live row id so provenance
                # writes reference the correct FK (lead_field_provenance.
                # lead_id REFERENCES homeowner_requests(id)). Previously
                # we passed the staging id here, which silently failed
                # every provenance insert.
                live_id: Optional[str] = None
                try:
                    insert_result = (
                        client.table("homeowner_requests")
                        .insert(live_row)
                        .execute()
                    )
                    if getattr(insert_result, "data", None):
                        live_id = insert_result.data[0].get("id")
                except Exception as e:
                    self.logger.warning(
                        f"  insert failed id={row['id']}: {e}"
                    )
                    errors += 1
                    continue

                # Mark staging row promoted — also persist any
                # phone_metadata updates (twilio_lookup) we made
                # in-flight so the staging row stays consistent.
                staging_update: Dict[str, Any] = {
                    "staging_status": "promoted",
                    "reviewed_at": datetime.now(timezone.utc).isoformat(),
                    "reviewed_by": "auto_promoter",
                }
                if pm:
                    staging_update["phone_metadata"] = pm
                try:
                    client.table("homeowner_requests_staging").update(
                        staging_update
                    ).eq("id", row["id"]).execute()
                except Exception as e:
                    self.logger.warning(
                        f"  staging status update failed id={row['id']}: {e}"
                    )

                # Update local index so subsequent rows in same run dedupe
                if key:
                    live_keys.add(key)
                if addr and name:
                    live_addr_owner.add((addr, name))
                if live_id:
                    live_ids[live_id] = key
                if house:
                    live_house.setdefault(house, {"key": key, "id": live_id})
                    if row.get("parcel_key"):
                        live_parcels.setdefault(row["parcel_key"], []).append(
                            {"home": home(house), "key": key, "id": live_id})

                # Provenance writes — these reference the LIVE row id,
                # not staging. Skip if insert didn't return a row id
                # (rare; means provenance audit-trail is missing for
                # this lead but the lead itself is in the dialer).
                if live_id:
                    # mortgage_balance provenance (foreclosure path only)
                    if row.get("mortgage_balance"):
                        try:
                            record_field(
                                client, live_id, "mortgage_balance",
                                int(row["mortgage_balance"]),
                                source_label,
                                confidence=0.85 if "rod" in source_label else 0.65,
                                metadata={"promoted_via": "auto_promoter"},
                            )
                        except Exception:
                            pass

                    # property_value provenance — read the source from
                    # phone_metadata if any enricher recorded it
                    # (davidson_assessor, williamson_assessor, etc.),
                    # otherwise tag as 'unknown_pre_promote' so the gap
                    # is visible in the audit.
                    if row.get("property_value"):
                        val_source = "unknown_pre_promote"
                        val_meta = pm.get("valuation") if isinstance(pm.get("valuation"), dict) else None
                        if val_meta and val_meta.get("source"):
                            val_source = str(val_meta["source"])
                        else:
                            avm_meta = pm.get("avm") if isinstance(pm.get("avm"), dict) else None
                            if avm_meta and avm_meta.get("source"):
                                val_source = str(avm_meta["source"])
                        try:
                            record_field(
                                client, live_id, "property_value",
                                int(row["property_value"]),
                                val_source,
                                confidence=0.9 if val_source != "unknown_pre_promote" else 0.5,
                                metadata={"promoted_via": "auto_promoter"},
                            )
                        except Exception:
                            pass

                    # twilio_lookup provenance — record the line_type so
                    # we can audit phone-source quality per scraper. Only
                    # write when we actually did the lookup this run.
                    tw = pm.get("twilio_lookup") if isinstance(pm.get("twilio_lookup"), dict) else None
                    if tw and tw.get("line_type"):
                        try:
                            record_field(
                                client, live_id, "phone_line_type",
                                str(tw.get("line_type")),
                                "twilio_lookup_v2",
                                confidence=0.95 if tw.get("valid") else 0.3,
                                metadata=_line_type_metadata(tw),
                            )
                        except Exception:
                            pass

                promoted += 1

            if len(rows) < 1000 or attempted >= max_per_run:
                break
            last_id = rows[-1]["id"]

        self.logger.info(
            f"attempted={attempted} promoted={promoted} "
            f"review_removed={held_review['removed']} "
            f"review_research_hold={held_review['research_hold']} "
            f"not_defensible={skipped_not_defensible} "
            f"missing_field={skipped_missing_field} "
            f"already_in_live={skipped_already_promoted} "
            f"dup_addr={skipped_dup} "
            f"same_house_live={skipped_same_house} "
            f"business_owner={skipped_business_owner} "
            f"twilio_validated_at_promote={twilio_validated_at_promote} "
            f"errors={errors}"
        )
        finished = datetime.now(timezone.utc)
        self._report_health(
            status="failed" if read_error else "ok", started_at=started, finished_at=finished,
            fetched_count=attempted, parsed_count=promoted,
            staged_count=promoted, duplicate_count=skipped_dup + skipped_same_house,
            error_message=read_error,
        )
        return {
            "name": self.name, "status": "failed" if read_error else "ok", "error": read_error,
            "attempted": attempted, "promoted": promoted,
            "held_inventory_or_complaint": held_inventory_or_complaint,
            "held_johnson_board": held_johnson_board,
            "held_review_removed": held_review["removed"],
            "held_review_research_hold": held_review["research_hold"],
            "not_defensible": skipped_not_defensible,
            "missing_field": skipped_missing_field,
            "already_in_live": skipped_already_promoted,
            "dup_addr_owner": skipped_dup,
            "same_house_live": skipped_same_house,
            "business_owner": skipped_business_owner,
            "twilio_validated_at_promote": twilio_validated_at_promote,
            "errors": errors,
            "fetched": attempted, "staged": promoted,
            "duplicates": skipped_dup + skipped_same_house,
        }

    def _live_on_parcels(self, client, parcels, live_keys: Set[str],
                         live_ids: Dict[str, Optional[str]]) -> Dict[str, List[Dict[str, Any]]]:
        """parcel key -> the promoted staged records on it whose lead is live,
        each as {"home", "key", "id"}. Read by parcel key in chunks; no read
        at all when no row carries a key (the column may not exist yet)."""
        wanted = sorted({p for p in parcels if p})
        id_of = {key: live_id for live_id, key in live_ids.items() if key}
        out: Dict[str, List[Dict[str, Any]]] = {}
        for start in range(0, len(wanted), PARCEL_CHUNK):
            chunk, offset = wanted[start:start + PARCEL_CHUNK], 0
            while True:
                page = (client.table("homeowner_requests_staging")
                        .select("id, pipeline_lead_key, property_address, county, parcel_key")
                        .in_("parcel_key", chunk).eq("staging_status", "promoted")
                        .order("id").range(offset, offset + 999).execute().data) or []
                for r in page:
                    house = property_key(r.get("property_address"), r.get("county"))
                    if house and r.get("pipeline_lead_key") in live_keys:
                        out.setdefault(r["parcel_key"], []).append(
                            {"home": home(house), "key": r["pipeline_lead_key"], "id": id_of.get(r["pipeline_lead_key"])})
                if len(page) < 1000:
                    break
                offset += 1000
        return out

    def _note_house_live(self, client, row: Dict[str, Any], twin: Dict[str, Any]) -> None:
        """Say on the staged row which live lead it duplicates. Written once:
        a row that already says so about a lead still live is not reached."""
        note = {"not_promoted": HOUSE_LIVE, "live_key": twin.get("key"), "live_id": twin.get("id"),
                "matched_on": twin["matched_on"], "noted_at": datetime.now(timezone.utc).isoformat()}
        try:
            # The page was read before the rows ahead of this one were
            # worked: merge into the column as it stands now.
            pm = phone_metadata_now(client, "homeowner_requests_staging", row["id"])
            if pm is None:
                return
            client.table("homeowner_requests_staging").update(
                {"phone_metadata": {**pm, NOTE_KEY: note}}).eq("id", row["id"]).execute()
        except Exception as e:
            # Not noted: the next run finds the same live lead and tries again.
            self.logger.warning(f"  same-house note failed id={row['id'][:8]}: {type(e).__name__}")

    def _fail(self, started, msg: str) -> Dict[str, Any]:
        finished = datetime.now(timezone.utc)
        self._report_health(
            status="failed", started_at=started, finished_at=finished,
            fetched_count=0, parsed_count=0, staged_count=0, duplicate_count=0,
            error_message=msg,
        )
        return {
            "name": self.name, "status": "failed", "error": msg,
            "fetched": 0, "staged": 0, "duplicates": 0,
        }


def run() -> dict:
    bot = AutoPromoterBot()
    return bot.run()


if __name__ == "__main__":
    print(run())
