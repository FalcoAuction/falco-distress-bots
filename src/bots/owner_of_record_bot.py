"""Owner of record for staged rows, from county records FALCO already holds.

Many staged rows have an address but no confirmed owner of record. This step
takes a bounded batch (a sale still ahead first, then the ranked list, then
the newest rows) and writes one small finding per row at
raw_payload.owner_of_record. The rules are in _owner_of_record.py.

Where a finding may come from, in this order:

  1. County records already on the row (the assessor bots' blocks).
  2. Local files already on disk: the Comptroller county roll index
     (data/comptroller/index.sqlite, 86 counties) and the saved copy of the
     Hamilton County Assessor export (FALCO_SOURCE_COPY_DIR). Read through
     _trustee_list_owner.comptroller_record and
     code_case_values_bot.hamilton_match: one parcel at the street or nothing.
  3. County lookups, OFF unless OWNER_OF_RECORD_LOOKUPS names the county
     (rutherford, montgomery, davidson). Each uses the county bot's own
     lookup function and only what that bot left of its allowance in this
     run (see Budget). No other county is ever read from here.

Not read from here, on purpose: Shelby (no new request of any kind; a Shelby
row gets a finding only from a realty bill check already stored on it), Knox
(no permitted source), and every paid service.

What it does not do: it sets no column, so ranking, promotion, contact data
and outreach are untouched. It never replaces a finding it did not write or
one a person reviewed.

Logs and the health row carry ids and counts only.

    python -m src.bots.owner_of_record_bot --fixture rows.json   # no database, no network: counts
    python -m src.bots.owner_of_record_bot                       # reads staging, writes nothing: counts
    python -m src.bots.owner_of_record_bot --write
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, Iterable, List, Optional

from . import _owner_of_record as rules
from . import _trustee_list_owner as county_check
from ._base import BotBase, _supabase
from ._comptroller import street_key_from_lead
from ._source_access import stopped
from ._value_guard import _doc_parcels, norm_county

TABLE = "homeowner_requests_staging"
KEY = rules.KEY
MAX_PER_RUN = int(os.environ.get("OWNER_OF_RECORD_CAP", "100"))
LOOKUP_CAP = int(os.environ.get("OWNER_OF_RECORD_LOOKUP_CAP", "15"))
RECENT_DAYS = 45
RECENT_STATUSES = ("pending", "verified", "promoted")   # every status but rejected
RECENT_LIMIT = 300      # newest rows read per status
RANKED_TOP = 300
SALE_PAGE = 1000        # PostgREST's row limit
SALE_PAGES = 5          # most requests for the sale-ahead ids
PRIOR_BATCHES = 30      # most primary-key batches read to find rows that are due
ID_BATCH = 100
BUDGET_SECONDS = 240
# A county bot's run counts toward this run's allowance when it started this recently.
RUN_WINDOW_HOURS = 6

# county -> (the bot that already reads that county source, its allowance a run).
# Davidson's is the max_rows davidson_parcels_bot passes to bounded_candidates.
LOOKUP_OWNERS = {"rutherford": "rutherford_assessor", "montgomery": "montgomery_assessor", "davidson": "davidson_parcels"}
DAVIDSON_ALLOWANCE = 200

BLOCKS = ("preforeclosure_evidence", "trustee_list_parcel", "code_case_parcel", "appointment_county_evidence",
          "rutherford_arcgis", "montgomery_gis", "williamson_inigo", "hamilton_assessor", "metro_parcel", "padctn",
          "comptroller_parcel", "borrowers", "parcel", "alt_parcel", "parcel_id")
SELECT = ("id,bot_source,county,property_address,full_name,distress_type,trustee_sale_date,staging_status,staged_at,"
          + ",".join(f"rp_{k}:raw_payload->{k}" for k in BLOCKS)
          + ",dp_extracted:raw_payload->extracted->>parcel,dp_apn:raw_payload->nashville_codes->>Property_APN,"
            "dp_permit:raw_payload->davidson_demolition_permit->>Parcel,"
            "dp_roll:raw_payload->hamilton_roll_valuation->>parcel,"
            "dp_roll_day:raw_payload->hamilton_roll_valuation->>assessor_file_date,"
            "pm_review:phone_metadata->shelby_trustee_value_review,"
            "pm_metro:phone_metadata->>metro_parcel_checked,"
          + f"prior:raw_payload->{KEY}")
COLUMNS = ("id", "bot_source", "county", "property_address", "full_name", "distress_type", "trustee_sale_date",
           "staging_status", "staged_at")


def shape(row: Dict[str, Any]) -> Dict[str, Any]:
    """A selected row as the rules read it: only the payload keys they use."""
    raw = {k: row[f"rp_{k}"] for k in BLOCKS if row.get(f"rp_{k}") is not None}
    for key, (outer, inner) in {"dp_extracted": ("extracted", "parcel"), "dp_apn": ("nashville_codes", "Property_APN"),
                                "dp_permit": ("davidson_demolition_permit", "Parcel"),
                                "dp_roll": ("hamilton_roll_valuation", "parcel"),
                                "dp_roll_day": ("hamilton_roll_valuation", "assessor_file_date")}.items():
        if row.get(key) is not None:
            raw.setdefault(outer, {})[inner] = row[key]
    meta = {}
    if row.get("pm_review") is not None:
        meta["shelby_trustee_value_review"] = row["pm_review"]
    if row.get("pm_metro") is not None:
        meta["metro_parcel_checked"] = row["pm_metro"]
    out = {k: row.get(k) for k in COLUMNS}
    out.update(raw_payload=raw, phone_metadata=meta, prior=row.get("prior") if isinstance(row.get("prior"), dict) else None)
    if "rank" in row:
        out["rank"] = row["rank"]
    return out


def from_stored(row: Dict[str, Any]) -> Dict[str, Any]:
    """A whole stored row (a fixture) in the same shape."""
    raw = row.get("raw_payload") if isinstance(row.get("raw_payload"), dict) else {}
    meta = row.get("phone_metadata") if isinstance(row.get("phone_metadata"), dict) else {}
    out = {k: row.get(k) for k in COLUMNS}
    out.update(raw_payload=raw, phone_metadata=meta, prior=raw.get(KEY) if isinstance(raw.get(KEY), dict) else None)
    return out


# ── Allowance for county lookups ────────────────────────────────────────────


def allowance(owner_cap: int, owner_used: Optional[int], own_cap: int) -> int:
    """Lookups this step may make against one county source in this run: what
    the county's own bot left of its allowance, and never more than own_cap.
    Unknown use (the bot did not run, or did not finish) means none."""
    if owner_used is None:
        return 0
    return max(0, min(int(own_cap), int(owner_cap) - int(owner_used)))


def lookups_enabled() -> set:
    asked = {c.strip().lower() for c in os.environ.get("OWNER_OF_RECORD_LOOKUPS", "").split(",") if c.strip()}
    return {c for c in asked if c in LOOKUP_OWNERS and not stopped(LOOKUP_OWNERS[c])}


class Budget:
    """What is left for each county source, read once from that county bot's
    own health row for this run. A source with nothing left is not called."""

    def __init__(self, client, enabled: Iterable[str], now: datetime, own_cap: int = LOOKUP_CAP):
        self.client, self.enabled, self.now, self.own_cap = client, set(enabled), now, own_cap
        self.left: Dict[str, int] = {}
        self.used: Counter = Counter()

    def _owner_cap(self, county: str) -> int:
        if county == "rutherford":
            from .rutherford_assessor_bot import RutherfordAssessorBot
            return RutherfordAssessorBot.max_leads_per_run
        if county == "montgomery":
            from .montgomery_assessor_bot import MontgomeryAssessorBot
            return MontgomeryAssessorBot.max_leads_per_run
        return DAVIDSON_ALLOWANCE

    def _owner_used(self, county: str) -> Optional[int]:
        if self.client is None:
            return None
        since = (self.now - timedelta(hours=RUN_WINDOW_HOURS)).isoformat()
        try:
            rows = (self.client.table("bot_run_health").select("fetched_count,finished_at,started_at")
                    .eq("bot_source", LOOKUP_OWNERS[county]).gte("started_at", since)
                    .order("started_at", desc=True).limit(1).execute().data) or []
        except Exception:
            return None
        if not rows or not rows[0].get("finished_at"):
            return None
        return int(rows[0].get("fetched_count") or 0)

    def take(self, county: str) -> bool:
        if county not in self.enabled:
            return False
        if county not in self.left:
            self.left[county] = allowance(self._owner_cap(county), self._owner_used(county), self.own_cap)
        if self.left[county] <= 0:
            return False
        self.left[county] -= 1
        self.used[county] += 1
        return True


# ── Local files ─────────────────────────────────────────────────────────────


def hamilton_local(now: datetime):
    """A reader over the saved copy of the Hamilton export, or None when this
    machine has none. No download: the county's own bot keeps the copy."""
    from . import _hamilton_assessor_file as export
    from .code_case_values_bot import CodeCaseValuesBot, hamilton_streets
    from .hamilton_assessor_bot import HamiltonAssessorBot, _norm_parcel, file_day
    saved = export._saved(now)
    if not saved:
        return None
    index: Dict[str, Dict[str, Any]] = {}
    duplicates, details = set(), {}
    try:
        for r in export.assessor_rows(saved["content"]):
            key = _norm_parcel(r.get("MAP", ""), r.get("GROUP", ""), r.get("PARCEL", ""))
            if not key:
                continue
            if key in index:
                duplicates.add(key)
            index[key] = HamiltonAssessorBot._extract_record(r)
            unit = (r.get("ST_ADDR_UNIT") or "").strip()
            owner = " & ".join(v.rstrip(" &") for v in (str(r.get(f"OWNER_NAME_{n}") or "").strip() for n in (1, 2, 3)) if v)
            if unit or owner != (index[key]["owner"] or ""):
                details[key] = dict(index[key], situs_unit=unit, owner=owner)
    except Exception:
        return None
    if not index:
        return None
    exact, loose = hamilton_streets(index)
    held = (index, exact, loose, details, duplicates, file_day(saved.get("stamp"), saved["saved_at"].date()))
    shim = SimpleNamespace(_hamilton=held, _hamilton_export=lambda: held)
    # code_case_values_bot's own reader, unchanged, over the saved file.
    return lambda row, today: CodeCaseValuesBot._hamilton_county(shim, row, today)


# ── The step ────────────────────────────────────────────────────────────────


class OwnerOfRecordBot(BotBase):
    name = "owner_of_record"
    description = "Owner of record for staged rows from county records already held (no paid data)"
    throttle_seconds = 1.5
    expected_min_yield = 0

    def __init__(self, client=None, *, now: Optional[datetime] = None, offline: bool = False):
        super().__init__()
        self.now = now or datetime.now(timezone.utc)
        self.client = client
        self.offline = offline
        self.budget = Budget(None if offline else client, set() if offline else lookups_enabled(), self.now)
        self._hamilton: Any = None
        self._county_bots: Dict[str, Any] = {}
        self._last_status: Optional[int] = None

    def scrape(self) -> List[Any]:
        return []

    # ── county lookups (only through Budget.take) ───────────────────────────

    def _county_bot(self, county: str):
        """The county bot's own lookup, with its fetch watched so a failed
        read is not taken for an empty answer, and its request log kept out
        of this job (a failed request's message can carry the street)."""
        if county not in self._county_bots:
            if county == "rutherford":
                from .rutherford_assessor_bot import RutherfordAssessorBot as Bot
            else:
                from .montgomery_assessor_bot import MontgomeryAssessorBot as Bot
            bot = Bot()
            bot.logger = logging.getLogger("bot.owner_of_record.county")
            bot.logger.setLevel(logging.CRITICAL)
            inner = bot.fetch

            def watched(*args, **kwargs):
                res = inner(*args, **kwargs)
                self._last_status = getattr(res, "status_code", None)
                return res

            bot.fetch = watched
            self._county_bots[county] = bot
        return self._county_bots[county]

    def _lookup(self, county: str, row: Dict[str, Any], today: str) -> Dict[str, Any]:
        address = row.get("property_address")
        if county == "davidson":
            return county_check.davidson_record(self, address, today)
        self._last_status = None
        hit = self._county_bot(county)._lookup(address or "")
        if hit == "error" or self._last_status != 200:
            return county_check.unavailable("county_read_failed")
        if not isinstance(hit, dict):
            return county_check.held("no_single_parcel")
        label = "Rutherford County parcel layer" if county == "rutherford" else "Montgomery County parcel layer"
        return {"status": "matched", "parcel": hit.get("parcel_id"), "record_address": hit.get("property_address"),
                "owner": hit.get("owner"), "owner_source": label,
                "source": "rutherford_assessor" if county == "rutherford" else "montgomery_gis", "observed_on": today,
                "role": rules.ROLE_GRANTEE if county == "rutherford" else rules.ROLE_ROLL}

    # ── one row ─────────────────────────────────────────────────────────────

    def resolve(self, row: Dict[str, Any], today: str) -> Optional[Dict[str, Any]]:
        """The finding for one row, or None when nothing can be said yet and
        the row should simply be read again on a later run."""
        held = rules.from_blocks(row, today)
        if held and held["status"] == "matched":
            return held
        county = norm_county(row.get("county"))
        if not county:
            return held or rules.no_source(today, "no_county")
        if not street_key_from_lead(row.get("property_address")) and not _doc_parcels(row.get("raw_payload") or {}):
            return held or rules.no_source(today, "no_usable_address")
        path = county_check.path_for(county)
        found, via = None, None
        if path == "comptroller":
            found, via = county_check.comptroller_record(row.get("property_address"), county, today), "local_roll:comptroller"
        elif path == "hamilton":
            if self._hamilton is None:
                self._hamilton = hamilton_local(self.now) or False
            if self._hamilton:
                found, via = self._hamilton(row, today), "local_roll:hamilton"
        elif path == county_check.NO_SOURCE:
            return held or rules.no_source(today, path)
        elif (county in LOOKUP_OWNERS and county in self.budget.enabled
              and street_key_from_lead(row.get("property_address"))):
            if not self.budget.take(county):
                return held     # nothing left for this source in this run: not called
            try:
                found, via = self._lookup(county, row, today), "county_lookup:" + county
            except Exception as exc:  # a failed read changes nothing
                self.logger.warning("County read failed for %s (%s)", row.get("id"), type(exc).__name__)
        finding = rules.from_county_answer(row, found, today, via) if found else None
        if finding:
            return finding
        if held:
            return held
        if found is not None or (path in ("comptroller", "hamilton") and not self.offline):
            return None     # the local file is missing or unreadable here: try again later
        return rules.no_source(today, "no_county_record_on_the_row")

    # ── selecting rows ──────────────────────────────────────────────────────

    def _sale_ahead_ids(self, today: str) -> List[str]:
        """Ids of rows with a sale still ahead, soonest first. Small columns
        only, paged by (sale date, id), at most SALE_PAGES requests."""
        cols = "id,trustee_sale_date,staging_status"
        base = lambda: self.client.table(TABLE).select(cols).neq("staging_status", "rejected")
        out: List[str] = []
        pages, after_day = 0, None
        while pages < SALE_PAGES:
            q = base().gt("trustee_sale_date", after_day) if after_day else base().gte("trustee_sale_date", today)
            page = q.order("trustee_sale_date").order("id").limit(SALE_PAGE).execute().data or []
            pages += 1
            out += [r["id"] for r in page]
            if len(page) < SALE_PAGE:
                break
            # A full page can end inside one sale day: finish that day by id.
            after_day, after_id = page[-1]["trustee_sale_date"], page[-1]["id"]
            while pages < SALE_PAGES:
                rest = (base().eq("trustee_sale_date", after_day).gt("id", after_id)
                        .order("id").limit(SALE_PAGE).execute().data) or []
                pages += 1
                out += [r["id"] for r in rest]
                if len(rest) < SALE_PAGE:
                    break
                after_id = rest[-1]["id"]
        return out

    def _recent_ids(self) -> List[str]:
        """Newest rows of each status still in play. One equality on the
        status so the (staging_status, staged_at) index orders the read."""
        since = (self.now - timedelta(days=RECENT_DAYS)).isoformat()
        rows: List[Dict[str, Any]] = []
        for status in RECENT_STATUSES:
            rows += (self.client.table(TABLE).select("id,staged_at,staging_status").eq("staging_status", status)
                     .order("staged_at", desc=True).limit(RECENT_LIMIT).execute().data) or []
        rows = [r for r in rows if str(r.get("staged_at") or "") >= since]
        return [r["id"] for r in sorted(rows, key=lambda r: str(r["staged_at"]), reverse=True)]

    def _ranked(self) -> Dict[str, Any]:
        day = (self.client.table("lead_opportunities").select("captured_on")
               .order("captured_on", desc=True).limit(1).execute().data) or []
        ranked = (self.client.table("lead_opportunities").select("staging_id,rank")
                  .eq("captured_on", day[0]["captured_on"]).order("rank").limit(RANKED_TOP).execute().data) if day else []
        return {o["staging_id"]: o.get("rank") for o in ranked or [] if o.get("staging_id")}

    def candidates(self, today: str, cap: int, counts: Counter) -> List[Dict[str, Any]]:
        """The rows this run will work, in working order, at most `cap`.

        No read filters or orders on anything inside raw_payload: on the live
        table that test alone took the sale-ahead read from 43 ms to 7.6 s.
        Three steps: ids from small columns; then, by primary key and in
        working order, only the stored finding of each id until `cap` rows
        are due; then the payload keys the rules read, for those rows only."""
        order: List[str] = []
        rank: Dict[str, Any] = {}

        def read(label, fetch):
            try:
                got = fetch()
                counts["read:" + label] += 1
                return got
            except Exception as exc:
                counts["read_failed:" + label] += 1
                self.logger.warning("Candidate read %s failed (%s)", label, type(exc).__name__)
                return None

        order += read("sale_ahead", lambda: self._sale_ahead_ids(today)) or []
        rank = read("ranked", self._ranked) or {}
        order += list(rank)
        order += read("recent", self._recent_ids) or []
        order = list(dict.fromkeys(order))
        counts["candidate_ids"] = len(order)

        chosen: List[str] = []
        try:
            for start in range(0, min(len(order), PRIOR_BATCHES * ID_BATCH), ID_BATCH):
                if len(chosen) >= cap:
                    break
                ids = order[start:start + ID_BATCH]
                held = {r["id"]: r for r in (self.client.table(TABLE)
                                             .select(f"id,staging_status,prior:raw_payload->{KEY}")
                                             .in_("id", ids).execute().data) or []}
                for i in ids:
                    r = held.get(i)
                    if r is None or r.get("staging_status") == "rejected":
                        continue
                    if rules.locked(r.get("prior")):
                        counts["left_alone_reviewed"] += 1
                    elif not rules.due(r.get("prior"), today):
                        counts["checked_recently"] += 1
                    elif len(chosen) < cap:
                        chosen.append(i)
            rows: Dict[str, Dict[str, Any]] = {}
            for start in range(0, len(chosen), ID_BATCH):
                for r in (self.client.table(TABLE).select(SELECT).in_("id", chosen[start:start + ID_BATCH])
                          .execute().data) or []:
                    rows[r["id"]] = {**shape(r), "rank": rank.get(r["id"])}
        except Exception as exc:
            counts["read_failed:rows"] += 1
            self.logger.warning("Candidate rows not read (%s)", type(exc).__name__)
            return []
        return [rows[i] for i in chosen if i in rows]

    # ── runs ────────────────────────────────────────────────────────────────

    def process(self, rows: List[Dict[str, Any]], *, write: bool, cap: Optional[int] = None,
                today: Optional[str] = None, budget: Optional[float] = None) -> Dict[str, Any]:
        today = today or self.now.date().isoformat()
        counts: Counter = Counter()
        pending: List[Dict[str, Any]] = []
        started = time.monotonic()
        for row in rows:
            if cap is not None and counts["checked"] >= cap:
                break
            if budget is not None and time.monotonic() - started >= budget:
                counts["out_of_time"] += 1
                break
            prior = row.get("prior")
            if rules.locked(prior):
                counts["left_alone_reviewed"] += 1
                continue
            if not rules.due(prior, today):
                counts["checked_recently"] += 1
                continue
            try:
                finding = self.resolve(row, today)
            except Exception as exc:
                counts["row_failed"] += 1
                self.logger.warning("Row %s not resolved (%s)", row.get("id"), type(exc).__name__)
                continue
            rules.tally(counts, finding)
            if finding:
                # A row that must wait for a file or an allowance does not use up the batch.
                counts["checked"] += 1
                pending.append({"id": row["id"], "prior": prior, "finding": finding})
        for county, n in self.budget.used.items():
            counts["county_lookups:" + county] = n
        if write and pending:
            counts["written"] = self._write(pending, counts)
        return {"counts": dict(counts), "findings": pending}

    def _write(self, pending: List[Dict[str, Any]], counts: Counter) -> int:
        """Merge each finding under its one key. The row's finding is read
        again first: one a person set or changed since the batch was read
        stays as it is."""
        written = 0
        for start in range(0, len(pending), ID_BATCH):
            chunk = pending[start:start + ID_BATCH]
            try:
                now = {r["id"]: r for r in (self.client.table(TABLE).select(f"id,staging_status,prior:raw_payload->{KEY}")
                                            .in_("id", [p["id"] for p in chunk]).execute().data) or []}
                rows = []
                for p in chunk:
                    current = now.get(p["id"])
                    if current is None or current.get("staging_status") == "rejected":
                        counts["row_gone"] += 1
                    elif rules.locked(current.get("prior")) or (current.get("prior") or None) != (p["prior"] or None):
                        counts["left_alone_changed_meanwhile"] += 1
                    else:
                        rows.append({"id": p["id"], "raw_patch": {KEY: p["finding"]}})
                if rows:
                    written += int(self.client.rpc("apply_staging_enrichment", {"p_rows": rows}).execute().data or 0)
            except Exception as exc:
                counts["write_failed"] += 1
                self.logger.warning("Write of %d findings failed (%s)", len(chunk), type(exc).__name__)
        return written

    def run(self) -> Dict[str, Any]:
        started = datetime.now(timezone.utc)
        write = os.environ.get("OWNER_OF_RECORD_WRITE", "1").strip().lower() not in ("0", "false", "off", "no")
        self.client = self.client or _supabase()
        if self.client is None:
            # Nothing to read and nowhere to write: say so and stop.
            return {"name": self.name, "status": "no_supabase", "staged": 0, "fetched": 0, "duplicates": 0}
        self.budget.client = self.client
        counts: Dict[str, Any] = {}
        error = None
        if write:
            self._report_health(status="running", started_at=started, finished_at=None,
                                fetched_count=0, parsed_count=0, staged_count=0, duplicate_count=0)
        try:
            today = self.now.date().isoformat()
            reads: Counter = Counter()
            rows = self.candidates(today, MAX_PER_RUN, reads)
            if reads["read_failed:rows"] or not any(k.startswith("read:") for k in reads):
                raise RuntimeError("no_candidate_read_succeeded")
            counts = dict(reads + Counter(self.process(rows, write=write, cap=MAX_PER_RUN, today=today,
                                                       budget=BUDGET_SECONDS)["counts"]))
        except Exception as exc:
            error = type(exc).__name__
        written = counts.get("written", 0)
        status = "failed" if error else ("ok" if written else "all_dupes")
        if write:
            self._report_health(status=status, started_at=started, finished_at=datetime.now(timezone.utc),
                                fetched_count=counts.get("checked", 0), parsed_count=counts.get("matched", 0),
                                staged_count=written, duplicate_count=counts.get("checked_recently", 0),
                                error_message=error, notes=counts)
        return {"name": self.name, "status": status, "staged": written, "fetched": counts.get("checked", 0),
                "duplicates": counts.get("checked_recently", 0), "error": error, **counts}


def run() -> dict:
    return OwnerOfRecordBot().run()


def dry_run(rows: List[Dict[str, Any]], *, now: Optional[datetime] = None) -> Dict[str, Any]:
    """Counts for stored rows from a file. No database and no county request:
    only the rows themselves and the local roll files on this machine."""
    bot = OwnerOfRecordBot(client=None, now=now, offline=True)
    today = bot.now.date().isoformat()
    shaped = rules.ordered([from_stored(r) for r in rows if isinstance(r, dict)], today)
    return bot.process(shaped, write=False, today=today)["counts"]


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description="Owner of record from county records already held. Counts only.")
    ap.add_argument("--fixture", help="JSON list of stored staging rows: no database, no network")
    ap.add_argument("--write", action="store_true", help="write findings to staging; without it nothing is written")
    ap.add_argument("--cap", type=int, default=MAX_PER_RUN, help="most rows checked")
    args = ap.parse_args(argv)
    if args.fixture:
        rows = json.loads(Path(args.fixture).read_text(encoding="utf-8"))
        print(json.dumps(dry_run(rows), indent=1, sort_keys=True))
        return 0
    client = _supabase()
    if client is None:
        print("no database credentials")
        return 1
    bot = OwnerOfRecordBot(client=client)
    today = bot.now.date().isoformat()
    reads: Counter = Counter()
    rows = bot.candidates(today, args.cap, reads)
    counts = bot.process(rows, write=args.write, cap=args.cap, today=today)["counts"]
    print(json.dumps(dict(reads + Counter(counts)), indent=1, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
