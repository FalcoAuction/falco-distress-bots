"""Rubin Lublin TN, PLLC: the firm's own Tennessee sale list, every county.

Source: https://rlselaw.com/property-listing/tennessee-property-listings/
One page, one GET per run (rubin_lublin_list.fetch_page). Columns: Sale
Date, File #, Property, City, Zip, County, Bid (the sale venue). No borrower,
no parcel.

Access: robots.txt allows the page. The listing index asks visitors to agree
to the firm's terms; Patrick accepted them on 2026-11-23, which is what
RUBIN_LUBLIN_LIST_ENABLED=1 records. Without it nothing is requested.
Kill switch: RUBIN_LUBLIN_TRUSTEE_ENABLED=0 stops this bot. The Memphis
recheck in preforeclosure_review then reads the page itself, as before.

One lead per listing row, keyed by the firm's file number (as
mackie_wolf_trustee keys by its file number), so a repeat run and a
postponed date land on the same record:

  new file          inserted, with the sighting recorded
  same file again   last_seen_at moved; nothing else changes
  date moved        trustee_sale_date replaced and the earlier date kept in
                    notice_tracking.prior_sale_dates (compare-and-set on the
                    record's identity, stored date and phone_metadata)
  file not listed   untouched. preforeclosure_review holds it as "No longer
                    on Rubin Lublin's sale list as of DATE" once it has been
                    absent from 36 hours of successful reads
  failed read       raises: the run is recorded as failed and nothing is
                    written, so nothing reads as withdrawn

A record whose stored date no longer matches the date this bot last
published, or that carries a manual sale status, is left alone.

After a successful read each listed row with no recent county check gets one
(see _trustee_list_owner): the county record for the one parcel at that
street, or the reason there is none.

Duplicates: a Shelby row can be the same sale as a Memphis Daily News
notice. Nothing new handles that here. Like Mackie Wolf and Brock & Scott
rows, the nightly ranking (public.refresh_lead_quality) keeps the oldest
non-rejected record per street (the text before the first comma, case and
spacing folded) and county and marks the rest "duplicate"; the sale card of
a record off the ranked list is a hold, and the worklist merges cards for the
same property key. ranking_key() mirrors that key for the dry run and tests.

Dry run (reads the list and, unless told otherwise, staging; writes nothing):
    python -m src.bots.rubin_lublin_trustee_bot --dry-run --out plan.json

Distress type: TRUSTEE_NOTICE.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from dateutil.tz import gettz

from . import _source_line as source_line
from . import rubin_lublin_list
from ._base import BotBase, BotTimeout, LeadPayload, _supabase, guard_phone_metadata
from ._regions import TN_FIPS
from ._trustee_list_match import split_address, street_identity
from ._trustee_list_owner import KEY as OWNER_KEY, apply_entry, check_entry, due, norm_county, path_for

NAME = "rubin_lublin_trustee"
FIRM = "Rubin Lublin"
TABLE = "homeowner_requests_staging"
SWITCH_ENV = "RUBIN_LUBLIN_TRUSTEE_ENABLED"
CHUNK = 100
# County checks per run. Roll lookups are local; Shelby and Davidson are one
# or two requests each at the reader's 1.5 second spacing.
MAX_OWNER_CHECKS = int(os.environ.get("RUBIN_LUBLIN_OWNER_CHECK_CAP", "80"))
OWNER_BUDGET_SECONDS = 240
ROW_COLUMNS = "id,pipeline_lead_key,county,property_address,trustee_sale_date,staging_status,phone_metadata"
CHECK_COLUMNS = ("id,bot_source,pipeline_lead_key,county,property_address,staging_status,trustee_sale_date,"
                 f"property_value,property_value_source,owner_name_records,prior:raw_payload->{OWNER_KEY}")


def switched_on() -> bool:
    """On unless RUBIN_LUBLIN_TRUSTEE_ENABLED is set to an off value, and
    only while the list read itself is allowed."""
    off = os.environ.get(SWITCH_ENV, "1").strip().lower() in ("0", "false", "off", "no")
    return not off and rubin_lublin_list.enabled()


def lead_key(listing: Dict[str, Any]) -> str:
    """The firm's file number. A row with none is keyed by county, street
    and ZIP, never by its date, so a postponement still finds it."""
    if listing.get("file"):
        return BotBase.make_lead_key("rubin_lublin", listing["file"])
    street = re.sub(r"\s+", " ", listing["street"]).strip().upper()
    return BotBase.make_lead_key("rubin_lublin", f"{norm_county(listing['county'])}|{street}|{listing['zip']}")


def full_address(listing: Dict[str, Any]) -> str:
    # "270 Tampa Drive, # D-10": a comma inside the street would read as the city.
    street = re.sub(r"\s+", " ", re.sub(r"\s*,\s*", " ", listing["street"])).strip()
    return f"{street}, {listing['city']}, TN {listing['zip']}"


def leads_from(listings: List[Dict[str, Any]], read_at: datetime) -> Tuple[List[LeadPayload], Counter]:
    """One lead per usable listing row. A county that is not a Tennessee
    county, or a file number printed for two different properties or dates,
    is withheld and counted."""
    notes: Counter = Counter()
    by_key: Dict[str, List[Dict[str, Any]]] = {}
    for item in listings:
        if norm_county(item["county"]) not in TN_FIPS:
            notes["withheld_unknown_county"] += 1
            continue
        by_key.setdefault(lead_key(item), []).append(item)
    leads: List[LeadPayload] = []
    for key, items in by_key.items():
        if len({(i["county"].casefold(), full_address(i).casefold(), i["date"]) for i in items}) > 1:
            notes["withheld_conflicting_file"] += len(items)
            continue
        item = items[0]
        leads.append(LeadPayload(
            bot_source=NAME, pipeline_lead_key=key, property_address=full_address(item), county=item["county"],
            distress_type="TRUSTEE_NOTICE", trustee_sale_date=item["date"],
            admin_notes=f"bot_source={NAME} · file#={item.get('file') or 'none'} · list read {read_at.date().isoformat()}",
            raw_payload={"file_no": item.get("file"), "county": item["county"], "street": item["street"],
                         "city": item["city"], "zip": item["zip"], "sale_hours": item.get("hours"),
                         "sale_venue": item.get("bid"), "scraped_at": read_at.isoformat(),
                         **source_line.lines(listing=source_line.line(item.get("line"), read_at.date()))},
            source_url=rubin_lublin_list.URL))
    return leads, notes


def _same_property(row: Dict[str, Any], lead: LeadPayload) -> bool:
    mine, theirs = split_address(row.get("property_address")), split_address(lead.property_address)
    return bool(norm_county(row.get("county")) == norm_county(lead.county) and mine["identity"]
                and mine["identity"] == theirs["identity"] and mine["zip"] == theirs["zip"])


def refresh_patch(row: Dict[str, Any], lead: LeadPayload, seen_at: str) -> Optional[Dict[str, Any]]:
    """The update for a record already staged for this file, or None when it
    must be left alone: a manual sale status, unreadable metadata, a later
    sighting already stored, a stored date someone else changed, or a
    different property under the same file."""
    pm = row.get("phone_metadata")
    if pm is not None and not isinstance(pm, dict):
        return None
    pm = dict(pm or {})
    tracking = pm.get("notice_tracking")
    if tracking is not None and not isinstance(tracking, dict):
        return None
    tracking = dict(tracking or {})
    if pm.get("sale_status") or not _same_property(row, lead) or not lead.trustee_sale_date:
        return None
    if str(tracking.get("last_seen_at") or "") > seen_at:
        return None
    stored = row.get("trustee_sale_date")
    if tracking.get("published_sale_date") and tracking["published_sale_date"] != stored:
        return None     # the stored date was changed by something other than this list
    patch: Dict[str, Any] = {}
    if stored != lead.trustee_sale_date:
        patch["trustee_sale_date"] = lead.trustee_sale_date
        earlier = [d for d in (tracking.get("prior_sale_dates") or []) if isinstance(d, str)]
        if stored and stored not in earlier:
            earlier.append(stored)
        tracking["prior_sale_dates"] = [d for d in earlier if d != lead.trustee_sale_date]
    tracking.update(case_number=(lead.raw_payload or {}).get("file_no"), published_sale_date=lead.trustee_sale_date,
                    report_url=rubin_lublin_list.URL, last_seen_at=seen_at, last_seen_by=NAME)
    # The row as printed today: a stored line must never outlive its date.
    tracking.pop("source_line", None)
    printed = ((lead.raw_payload or {}).get(source_line.KEY) or {}).get("listing")
    if printed:
        tracking["source_line"] = printed
    pm["notice_tracking"] = tracking
    patch["phone_metadata"] = pm
    return patch


def first_tracking(lead: LeadPayload, seen_at: str) -> Dict[str, Any]:
    return {"notice_tracking": {"case_number": (lead.raw_payload or {}).get("file_no"),
                                "published_sale_date": lead.trustee_sale_date, "report_url": rubin_lublin_list.URL,
                                "last_seen_at": seen_at, "last_seen_by": NAME}}


class RubinLublinTrusteeBot(BotBase):
    name = NAME
    description = "Rubin Lublin Tennessee trustee sale list, every county, one lead per file"
    throttle_seconds = 1.5
    expected_min_yield = 0          # a day with no new file is normal
    frozen_after_runs = 20          # the list is edited a few times a week, not every run

    def scrape(self) -> List[LeadPayload]:
        self._read_at = datetime.now(timezone.utc)
        # Raises on a failed or changed page: a failed run, nothing written.
        listings = rubin_lublin_list.parse_rows(rubin_lublin_list.fetch_page(self.session))
        leads, notes = leads_from(listings, self._read_at)
        self.door_counts = {"listed": len(listings), **notes}
        self.logger.info("list read: %s rows, %s leads, withheld %s", len(listings), len(leads), dict(notes))
        return leads

    # ── Staging ─────────────────────────────────────────────────────────────

    def _write_staging(self, leads: List[LeadPayload]) -> tuple:
        if not leads:
            return (0, 0)           # a failed or empty read changes nothing
        client = _supabase()
        if client is None:
            self.logger.warning("no supabase client; would have staged %s leads", len(leads))
            return (0, 0)
        staged, dupes, counts = self.refresh(client, leads)
        try:
            counts.update(self.check_owners(client, [l.pipeline_lead_key for l in leads]))
        except BotTimeout:
            raise
        except Exception as exc:  # noqa: BLE001  the listing refresh stands
            self.logger.warning("County owner checks failed (%s)", type(exc).__name__)
            counts["owner_checks_failed"] += 1
        self.door_counts = {**(getattr(self, "door_counts", None) or {}), **counts}
        self.logger.info("staged %s new, %s already staged, %s", staged, dupes, dict(counts))
        return (staged, dupes)

    def refresh(self, client, leads: List[LeadPayload]) -> Tuple[int, int, Counter]:
        """Insert files not yet staged; move the sighting and, when the firm
        moved it, the date on the ones that are. Reads only this source's
        rows for today's keys, with plain columns and phone_metadata (the
        compare-and-set needs it)."""
        counts: Counter = Counter()
        seen_at = (getattr(self, "_read_at", None) or datetime.now(timezone.utc)).isoformat()
        staged = dupes = 0
        for start in range(0, len(leads), CHUNK):
            chunk = leads[start:start + CHUNK]
            keys = [l.pipeline_lead_key for l in chunk]
            try:
                existing: Dict[str, List[Dict[str, Any]]] = {}
                for row in (client.table(TABLE).select(ROW_COLUMNS).eq("bot_source", NAME)
                            .in_("pipeline_lead_key", keys).execute().data) or []:
                    existing.setdefault(row["pipeline_lead_key"], []).append(row)
            except Exception as exc:  # noqa: BLE001
                # Cannot tell what is new: skip the chunk, the next run reads the same list.
                self.logger.warning("staging lookup failed, skipping %s leads (%s)", len(chunk), type(exc).__name__)
                counts["lookup_failed"] += len(chunk)
                continue
            fresh = []
            for lead in chunk:
                rows = existing.get(lead.pipeline_lead_key)
                if not rows:
                    row = lead.as_db_row(scraper_run_id=self.run_id)
                    row["phone_metadata"] = first_tracking(lead, seen_at)
                    fresh.append(row)
                    continue
                dupes += 1
                for row in rows:
                    if row.get("staging_status") == "rejected":
                        counts["rejected_left_alone"] += 1
                        continue
                    patch = refresh_patch(row, lead, seen_at)
                    if patch is None:
                        counts["protected_or_mismatch"] += 1
                        continue
                    query = client.table(TABLE).update(patch)
                    for key in ("id", "pipeline_lead_key", "staging_status", "property_address", "trustee_sale_date"):
                        query = query.is_(key, "null") if row.get(key) is None else query.eq(key, row[key])
                    try:
                        written = guard_phone_metadata(query.eq("bot_source", NAME), row.get("phone_metadata")).execute().data
                    except Exception as exc:  # noqa: BLE001
                        self.logger.warning("refresh failed for %s (%s)", row["id"], type(exc).__name__)
                        counts["refresh_failed"] += 1
                        continue
                    if not written:
                        counts["changed_meanwhile"] += 1
                    elif "trustee_sale_date" in patch:
                        counts["date_moved"] += 1
                    else:
                        counts["seen_again"] += 1
            if fresh:
                try:
                    client.table(TABLE).insert(fresh).execute()
                    staged += len(fresh)
                except Exception as exc:  # noqa: BLE001  one bad row must not lose the rest
                    self.logger.warning("batch insert of %s failed (%s); retrying per row", len(fresh), type(exc).__name__)
                    for row in fresh:
                        try:
                            client.table(TABLE).insert(row).execute()
                            staged += 1
                        except Exception as exc2:  # noqa: BLE001
                            self.logger.warning("insert failed for %s (%s)", row.get("pipeline_lead_key"), type(exc2).__name__)
                            counts["insert_failed"] += 1
        return staged, dupes, counts

    # ── County owner of record ──────────────────────────────────────────────

    def check_owners(self, client, keys: List[str], *, write: bool = True, today: Optional[str] = None,
                     cap: Optional[int] = None, reader=None) -> Counter:
        """One county check for each listed row that has none or an old one.
        Reads this source's rows for today's keys (plain columns and the one
        stored check); writes only the rows it checked."""
        from .code_case_values_bot import CodeCaseValuesBot
        today = today or datetime.now(timezone.utc).astimezone(gettz("America/Chicago")).date().isoformat()
        cap = MAX_OWNER_CHECKS if cap is None else cap
        counts: Counter = Counter()
        rows: List[Dict[str, Any]] = []
        for start in range(0, len(keys), CHUNK):
            rows += (client.table(TABLE).select(CHECK_COLUMNS).eq("bot_source", NAME)
                     .in_("pipeline_lead_key", keys[start:start + CHUNK])
                     .in_("staging_status", ["pending", "promoted"]).gte("trustee_sale_date", today).execute().data) or []
        waiting = [r for r in rows if due(r.get("prior"), today)]
        # Soonest sale first: on a capped run the nearest deadlines are checked.
        waiting.sort(key=lambda r: (r.get("trustee_sale_date") or "", r["id"]))
        started = time.monotonic()
        for n, row in enumerate(waiting):
            if counts["owner_checked"] >= cap or time.monotonic() - started >= OWNER_BUDGET_SECONDS:
                counts["owner_checks_deferred"] = len(waiting) - n
                break
            reader = reader or CodeCaseValuesBot()
            entry = check_entry(reader, row, today)
            if not entry.get("evidence"):
                counts["owner_unavailable"] += 1      # nothing stored; read again next run
                continue
            counts["owner_checked"] += 1
            counts["owner_" + entry["status"]] += 1
            if write:
                try:
                    apply_entry(client, TABLE, row, entry, NAME)
                except Exception as exc:  # noqa: BLE001
                    self.logger.warning("owner check write failed for %s (%s)", row["id"], type(exc).__name__)
                    counts["owner_write_failed"] += 1
        return counts

    def run(self) -> Dict[str, Any]:
        if not switched_on():
            reason = (f"{SWITCH_ENV} is off" if rubin_lublin_list.enabled()
                      else f"{rubin_lublin_list.ENABLE_ENV} is not 1")
            self.logger.info("not run: %s", reason)
            return {"name": self.name, "status": "disabled", "staged": 0, "duplicates": 0, "fetched": 0,
                    "error": None, "reason": reason}
        return super().run()


def run() -> dict:
    return RubinLublinTrusteeBot().run()


# ── The ranking's duplicate key, mirrored for the dry run ───────────────────


def ranking_key(address: Any, county: Any) -> Optional[str]:
    """The key public.refresh_lead_quality groups duplicates by: the text
    before the first comma, trimmed, spaces collapsed, lower case, then '|'
    and the lower-cased county as stored. None without a street."""
    street = re.sub(r"\s+", " ", str(address or "").split(",")[0].strip()).lower()
    return f"{street}|{str(county or '').lower()}" if street else None


# Mirrors of the lead_quality_reasons rules that can apply to a new list row
# (falco-site supabase/migrations/20261124000100_tenant_duplicate_notice_research.sql).
_ENTITY_OWNER = re.compile(
    r"\b(LLC|L L C|INC|CORP|CORPORATION|COMPANY|LP|LLP|LTD|TRUST|TRUSTEES?|PARTNERS|PARTNERSHIP|HOLDINGS?|PROPERTIES|"
    r"PROPERTY|INVESTMENTS?|APARTMENTS|ASSOCIATION|ASSN|CHURCH|MINISTRIES|BANK|FUND|REIT|AUTHORITY|DEVELOPMENT|"
    r"ENTERPRISES|GROUP|VENTURES|REALTY|CAPITAL|EQUITIES|HOUSING|METROPOLITAN GOVERNMENT|CITY OF|STATE OF)\b")
FEE_FLOOR = 150_000


def ranking_reasons(row: Dict[str, Any], today: date) -> List[str]:
    """Why the nightly ranking would leave this row out, for the rules a new
    trustee list row can meet. Dry run only: the ranking itself runs in the
    database. The duplicate rule is applied by the caller."""
    out = []
    value = float(row.get("property_value") or 0)
    owner = str(row.get("owner_name_records") or row.get("full_name") or "").strip()
    if not str(row.get("property_address") or "").strip():
        out.append("no_property")
    if value <= 0:
        out.append("no_value")
    if 0 < value < FEE_FLOOR:
        out.append("below_fee_floor")
    if owner and _ENTITY_OWNER.search(owner.upper()):
        out.append("entity_owner")
    if value > 5_000_000:
        out.append("above_scope")
    if not owner:
        out.append("no_owner_contact")
    if row.get("trustee_sale_date") and row["trustee_sale_date"] < today.isoformat():
        out.append("sale_passed")
    return out


def ranking_score(value: float, sale: Optional[str], today: date) -> float:
    """expected_fee * fit for a foreclosure record, as the ranking computes it."""
    fit = 0.5 if sale and sale < (today + timedelta(days=14)).isoformat() else 0.9
    return round(round(value * 0.90 * 0.10 * 0.20, 2) * fit, 2)


# ── Dry run ─────────────────────────────────────────────────────────────────

OTHER_NOTICE_SOURCES = ("memphis_daily_news", "mackie_wolf_trustee", "brock_scott_trustee", "tn_public_notice",
                        "nashville_ledger", "main_street_media", "hamilton_county_herald")
OVERLAP_COLUMNS = "id,bot_source,county,property_address,trustee_sale_date,staging_status,pipeline_lead_key"


def _identity(row: Dict[str, Any]) -> Optional[tuple]:
    """(number, street, unit, zip) for a staged notice. A Memphis notice
    staged after 2026-11-24 prints no city or ZIP: zip is None then."""
    where = split_address(row.get("property_address"))
    found = where["identity"] or street_identity(str(row.get("property_address") or "").split(",")[0])
    return (found["number"], found["street"], found["unit"], where["zip"]) if found else None


def staged_overlap(client, today: str, limit: int = 300) -> List[Dict[str, Any]]:
    """Future-dated notice rows already staged, for the overlap count: one
    small read per source, plain columns only."""
    rows: List[Dict[str, Any]] = []
    for source in (NAME,) + OTHER_NOTICE_SOURCES:
        rows += (client.table(TABLE).select(OVERLAP_COLUMNS).eq("bot_source", source)
                 .gte("trustee_sale_date", today).limit(limit).execute().data) or []
    return rows


def _route_label(card: Dict[str, Any]) -> str:
    return re.sub(r"\s*\([^)]*\)", "", card["route_reason"]).split(". ")[0][:120]


def dry_run(page_html: str, staged: List[Dict[str, Any]], *, now: Optional[datetime] = None, reader=None,
            county_checks: bool = True, rank_cutoff: Optional[float] = None) -> Dict[str, Any]:
    """What a run over this page would stage and what card each new row
    would get once the county check and the nightly ranking have run.
    Writes nothing. `staged` is the overlap read (or []). `rank_cutoff` is
    the lowest score on the current ranked list, when known."""
    from ._preforeclosure_review import _stamp, sale_card, sale_state
    from .code_case_values_bot import CodeCaseValuesBot
    now = now or datetime.now(timezone.utc)
    today = now.astimezone(gettz("America/Chicago")).date()
    listings = rubin_lublin_list.parse_rows(page_html)
    leads, notes = leads_from(listings, now)
    own = {r["pipeline_lead_key"] for r in staged if r.get("bot_source") == NAME}
    live = [r for r in staged if r.get("bot_source") != NAME and r.get("staging_status") != "rejected"]
    by_rank_key: Dict[str, List[Dict[str, Any]]] = {}
    by_identity: Dict[tuple, List[Dict[str, Any]]] = {}
    for r in live:
        k = ranking_key(r.get("property_address"), r.get("county"))
        if k:
            by_rank_key.setdefault(k, []).append(r)
        ident = _identity(r)
        if ident:
            by_identity.setdefault(ident[:3], []).append(r)
    reader = reader or (CodeCaseValuesBot() if county_checks else None)
    rows = []
    for lead in leads:
        db_row = lead.as_db_row(scraper_run_id="dry-run")
        address, county = db_row["property_address"], lead.county
        row = {"id": "dry-" + lead.pipeline_lead_key[:12], "bot_source": NAME, "pipeline_lead_key": lead.pipeline_lead_key,
               "county": county, "property_address": address, "trustee_sale_date": lead.trustee_sale_date,
               "source_url": lead.source_url, "staging_status": "pending", "full_name": None,
               "owner_name_records": None, "property_value": None, "property_value_source": None,
               "notice_tracking": first_tracking(lead, now.isoformat())["notice_tracking"]}
        entry = check_entry(reader, row, today.isoformat()) if reader else {"status": "not_checked", "evidence": None,
                                                                            "write": {}, "reason": None}
        check = entry.get("evidence")
        row.update(entry.get("write") or {})
        row["county_check"] = check
        # Same sale already staged by another source. The ranking's key
        # decides what the pipeline does; the street identity (number, street,
        # suffix, unit, and ZIP where both have one) shows what it would miss.
        rk = ranking_key(address, county)
        rank_twins = list(by_rank_key.get(rk, []))
        mine = _identity(row)
        same_sale = []
        for t in by_identity.get(mine[:3], []) if mine else []:
            # A Memphis notice staged without a county is a Shelby notice.
            theirs = norm_county(t.get("county")) or ("shelby" if t.get("bot_source") == "memphis_daily_news" else "")
            if theirs == norm_county(county) and _identity(t)[3] in (None, mine[3]):
                same_sale.append(t)
        reasons = ranking_reasons(row, today) + (["duplicate"] if rank_twins else [])
        score = ranking_score(float(row.get("property_value") or 0), row.get("trustee_sale_date"), today)
        below_cut = rank_cutoff is not None and not reasons and score < rank_cutoff
        if below_cut:
            reasons.append("below_rank_5000")
        row["ranked"] = not reasons
        card = sale_card(row, sale_state(row, _stamp(now.isoformat()), now, today), today)
        rows.append({"file": lead.raw_payload["file_no"], "county": county, "address": address,
                     "sale_date": lead.trustee_sale_date, "already_staged_by_this_bot": lead.pipeline_lead_key in own,
                     "same_sale_staged_by": sorted({t["bot_source"] for t in same_sale}),
                     "same_sale_staging_ids": sorted(t["id"] for t in same_sale),
                     "ranking_duplicate_of": sorted(t["id"] for t in rank_twins),
                     "county_path": path_for(county), "county_check": entry["status"],
                     "county_check_reason": (check or {}).get("reason") or entry.get("reason"),
                     "ranking_reasons": reasons, "score": score,
                     "route": card["route"], "route_reason": card["route_reason"], "owner": (check or {}).get("owner"),
                     "parcel": (check or {}).get("parcel"), "value": (check or {}).get("value")})
    by_county = Counter(r["county"] for r in rows)
    new = [r for r in rows if not r["already_staged_by_this_bot"]]

    def outcome(r):
        if r["ranking_duplicate_of"]:
            return "removed_as_duplicate (ranking keeps the older record at this street)"
        return r["route"]

    first = [r for r in new if r["route"] == "first_trace_review"]
    return {
        "read_on": today.isoformat(), "listed": len(listings), "leads": len(rows), "withheld": dict(notes),
        "rows_per_county": dict(sorted(by_county.items(), key=lambda kv: (-kv[1], kv[0]))),
        "outside_shelby": sum(v for k, v in by_county.items() if norm_county(k) != "shelby"),
        "already_staged_by_this_bot": len(rows) - len(new),
        "same_sale_staged_by_another_source": sum(bool(r["same_sale_staged_by"]) for r in rows),
        "same_sale_by_source": dict(Counter(s for r in rows for s in r["same_sale_staged_by"])),
        "ranking_duplicates": sum(bool(r["ranking_duplicate_of"]) for r in rows),
        "same_sale_missed_by_ranking_key": sum(bool(r["same_sale_staged_by"]) and not r["ranking_duplicate_of"]
                                               for r in rows),
        "new": len(new),
        "cards_new_rows": dict(Counter(outcome(r) for r in new)),
        "holds_new_rows": dict(Counter(_route_label(r) for r in new if r["route"] == "research_hold"
                                       and not r["ranking_duplicate_of"]).most_common()),
        "first_trace": len(first), "first_trace_counties": dict(Counter(r["county"] for r in first).most_common()),
        "county_checks": dict(Counter(f"{r['county_path']}:{r['county_check']}"
                                      + (f":{r['county_check_reason']}" if r["county_check_reason"] else "")
                                      for r in rows).most_common()),
        "ranking_reasons": dict(Counter(x for r in rows for x in r["ranking_reasons"]).most_common()),
        "rank_cutoff": rank_cutoff,
        "rows": rows,
    }


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description="Rubin Lublin statewide sale list. Without --dry-run it runs the bot.")
    ap.add_argument("--dry-run", action="store_true", help="plan only: no staging writes")
    ap.add_argument("--page", help="a saved copy of the listing page, instead of one GET")
    ap.add_argument("--staged-json", help="a saved overlap read (list of rows), instead of reading staging")
    ap.add_argument("--rank-cutoff", type=float, help="lowest score on the current ranked list")
    ap.add_argument("--no-county-checks", action="store_true", help="skip the county owner checks")
    ap.add_argument("--comptroller-db", help="path to a Comptroller index.sqlite to read instead of data/comptroller")
    ap.add_argument("--out", help="where to save the full plan as JSON")
    args = ap.parse_args(argv)
    try:
        from dotenv import load_dotenv
        for folder in Path(__file__).resolve().parents:
            if (folder / ".env").exists():
                load_dotenv(folder / ".env", override=False)
                break
    except ImportError:
        pass
    if not args.dry_run:
        print(run())
        return 0
    if args.comptroller_db:
        from . import _trustee_list_owner
        _trustee_list_owner.COMPTROLLER_DB = Path(args.comptroller_db)
        _trustee_list_owner.COMPTROLLER_STATE = Path(args.comptroller_db).with_name("refresh_state.json")
    if args.page:
        page_html = Path(args.page).read_text(encoding="utf-8", errors="replace")
    elif rubin_lublin_list.enabled():
        page_html = rubin_lublin_list.fetch_page(RubinLublinTrusteeBot().session)
    else:
        print(f"{rubin_lublin_list.ENABLE_ENV} is not 1: the list is not read")
        return 1
    now = datetime.now(timezone.utc)
    if args.staged_json:
        staged = json.loads(Path(args.staged_json).read_text(encoding="utf-8"))
    else:
        client = _supabase()
        staged = staged_overlap(client, now.date().isoformat()) if client is not None else []
    plan = dry_run(page_html, staged, now=now, county_checks=not args.no_county_checks, rank_cutoff=args.rank_cutoff)
    if args.out:
        target = Path(args.out)
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_suffix(target.suffix + ".tmp")
        tmp.write_text(json.dumps(plan, indent=1, default=str), encoding="utf-8")
        os.replace(tmp, target)
    print(json.dumps({k: v for k, v in plan.items() if k != "rows"}, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
