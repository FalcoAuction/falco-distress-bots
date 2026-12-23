"""How advertised foreclosures ended, and which completed ones we never had.

Enrolls every ranked lead with a trustee sale date from lead_opportunities,
follows its date, and after the sale asks the county's own record at spaced
intervals for about 120 days (_foreclosure_outcome.CHECK_DAYS). The rules are
in _foreclosure_outcome, the county records in _foreclosure_readers. Writes
only foreclosure_results and trustee_deeds, never a staged lead.

Once a week it lists the trustee's deeds Shelby and Davidson recorded and
notes whether we held a foreclosure lead at that address first. No other
county in the repo can list them.

Capped in time, checks and Register pages; what
does not fit is due again next run. Until migration 20261224000100 is applied
it reports ok with a note and does nothing.

Distress type: N/A (measurement only).
"""

from __future__ import annotations

import sys
import time
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from dateutil.tz import gettz

from . import _foreclosure_readers as readers
from ._base import BotBase, BotTimeout, _supabase
from ._foreclosure_outcome import buyer_kind, checked, enrolled, lead_check, redated, settled
from ._sale_events import missing_table
from ._trustee_list_match import split_address
from ._trustee_list_owner import KEY as LIST_OWNER_KEY
from .sale_date_watch_bot import NOTICE_SOURCES, SALE_TYPES, STAGING, pages

RESULTS = "foreclosure_results"
DEEDS = "trustee_deeds"
RANKED = "lead_opportunities"
CENTRAL = gettz("America/Chicago")
RUN_SECONDS = 420
DAYS_PER_RUN = 8            # history is caught up over a few days, not in one read
CHECKS_PER_RUN = 60
SHELBY_PER_RUN = 25
DEEDS_FROM = date(2026, 11, 6)      # first ranked list; nothing earlier can be compared
DEED_LIST_DAYS = 7
# Appointments come before the notice, so holding one means we had the house.
LEAD_SOURCES = tuple(NOTICE_SOURCES) + ("shelby_substitute_trustee",)
LEAD_COLUMNS = ("id,property_address,full_name,owner_name_records,"
                "parcel:raw_payload->>parcel,notice_parcel:raw_payload->extracted->>parcel,"
                "tax_parcel:phone_metadata->shelby_trustee_value_review->>parcel_id,"
                f"list_parcel:raw_payload->{LIST_OWNER_KEY}->>parcel")


def central_day(stamp: Any) -> Optional[str]:
    try:
        when = datetime.fromisoformat(str(stamp).replace("Z", "+00:00"))
    except ValueError:
        return None
    return (when if when.tzinfo else when.replace(tzinfo=timezone.utc)).astimezone(CENTRAL).date().isoformat()


class ForeclosureResultsBot(BotBase):
    name = "foreclosure_results"
    description = "Finds how advertised foreclosures ended"
    throttle_seconds = 2.0
    expected_min_yield = 0

    def scrape(self) -> List[Any]:
        return []

    def _late(self) -> bool:
        return time.monotonic() > self.deadline

    # ── reads ────────────────────────────────────────────────────────────

    def _next_day(self, client, after: Optional[str], inclusive: bool) -> Optional[str]:
        query = client.table(RANKED).select("captured_on").in_("distress_type", SALE_TYPES).not_.is_("sale_date", "null")
        if after:
            query = query.gte("captured_on", after) if inclusive else query.gt("captured_on", after)
        rows = query.order("captured_on").limit(1).execute().data
        return rows[0]["captured_on"] if rows else None

    def _ranked_on(self, client, day: str) -> List[Dict[str, Any]]:
        rows: List[Dict[str, Any]] = []
        last = 0
        while True:
            page = (client.table(RANKED).select("captured_on,rank,staging_id,bot_source,county,sale_date")
                    .eq("captured_on", day).in_("distress_type", SALE_TYPES).not_.is_("sale_date", "null")
                    .gt("rank", last).order("rank").limit(500).execute().data or [])
            rows += page
            if len(page) < 500:
                return rows
            last = page[-1]["rank"]

    def _by_ids(self, client, table: str, column: str, ids: List[str], columns: str) -> List[Dict[str, Any]]:
        rows: List[Dict[str, Any]] = []
        for start in range(0, len(ids), 100):
            rows += client.table(table).select(columns).in_(column, ids[start:start + 100]).limit(1000).execute().data or []
        return rows

    def _open(self, client) -> Dict[str, Dict[str, Any]]:
        rows, last = {}, None
        while True:
            query = client.table(RESULTS).select("*").eq("open", True)
            if last:
                query = query.gt("staging_id", last)
            page = query.order("staging_id").limit(500).execute().data or []
            rows.update({r["staging_id"]: r for r in page})
            if len(page) < 500:
                return rows
            last = page[-1]["staging_id"]

    def _save(self, client, before: Dict[str, Dict[str, Any]], after: List[Dict[str, Any]]) -> int:
        changed = [r for r in after if before.get(r["staging_id"]) != r]
        now = datetime.now(timezone.utc).isoformat()
        for start in range(0, len(changed), 200):
            client.table(RESULTS).upsert([{**r, "updated_at": now} for r in changed[start:start + 200]],
                                         on_conflict="staging_id").execute()
        before.update({r["staging_id"]: r for r in changed})
        return len(changed)

    # ── steps ────────────────────────────────────────────────────────────

    def enroll(self, client) -> int:
        latest = client.table(RESULTS).select("last_ranked_on").order("last_ranked_on", desc=True).limit(1).execute().data
        day = self._next_day(client, latest[0]["last_ranked_on"] if latest else None, True)
        new = 0
        for _ in range(DAYS_PER_RUN):
            if day is None or self._late():
                break
            seen = self._ranked_on(client, day)
            ids = sorted({s["staging_id"] for s in seen})
            before = {r["staging_id"]: r for r in self._by_ids(client, RESULTS, "staging_id", ids, "*")}
            after = dict(before)
            for s in seen:
                after[s["staging_id"]] = enrolled(after.get(s["staging_id"]), s)
            new += len(after) - len(before)
            self._save(client, before, list(after.values()))
            day = self._next_day(client, day, False)
        return new

    def refresh(self, client, rows: Dict[str, Dict[str, Any]], today: date) -> None:
        """Current dates for every open record."""
        ids = sorted(rows)
        leads = {r["id"]: r for r in self._by_ids(client, STAGING, "id", ids, "id,staged_at,trustee_sale_date")}
        # A house advertised again under a new notice keeps its old date here.
        reissued: Dict[str, Dict[str, Any]] = {}
        for e in self._by_ids(client, "sale_date_events", "staging_id", ids, "staging_id,kind,old_date,new_date,seen_at"):
            if e["kind"] in ("moved", "postponed") and e["new_date"] and e["seen_at"] >= reissued.get(e["staging_id"], e)["seen_at"]:
                reissued[e["staging_id"]] = e
        after = []
        for sid, row in rows.items():
            lead, moved = leads.get(sid), reissued.get(sid)
            if lead:
                sale = str(lead["trustee_sale_date"] or "")[:10] or None
                if moved and sale == moved["old_date"] and moved["new_date"] > sale:
                    sale = moved["new_date"]
                row = redated(row, sale)
                staged = central_day(lead["staged_at"])
                first = min(d for d in (row["first_seen_on"], staged, row["first_ranked_on"]) if d)
                row = {**row, "first_seen_on": first}
            after.append(settled(row, today))
        self._save(client, rows, after)

    def check(self, client, rows: Dict[str, Dict[str, Any]], today: date) -> Counter:
        due = sorted((r for r in rows.values() if r["open"] and r["outcome"] == "unknown" and r["sale_date"] < today.isoformat()
                      and r["next_check_on"] and r["next_check_on"] <= today.isoformat()),
                     key=lambda r: (r["next_check_on"], r["staging_id"]))
        groups: Dict[str, List[Dict[str, Any]]] = {}
        for r in due[:CHECKS_PER_RUN * 4]:
            groups.setdefault(readers.reader_for(r["county"]), []).append(r)
        done: Counter = Counter()
        for name in ("none", "davidson", "rutherford", "comptroller", "hamilton", "shelby"):
            batch = groups.get(name, [])[:SHELBY_PER_RUN if name == "shelby" else CHECKS_PER_RUN]
            if not batch or self._late():
                continue
            leads = {l["id"]: l for l in self._by_ids(client, STAGING, "id", [r["staging_id"] for r in batch], LEAD_COLUMNS)}
            asked, answers = [], {}
            for r in batch:
                lead = leads.get(r["staging_id"])
                if lead is None:
                    answers[r["staging_id"]] = {"hold": "lead_record_gone"}
                    continue
                seen = r["last_checked_on"]
                since = max(r["sale_date"], (date.fromisoformat(seen) - timedelta(days=14)).isoformat()) if seen else r["sale_date"]
                asked.append({"id": r["staging_id"], "address": lead["property_address"], "county": r["county"],
                              "sale_date": r["sale_date"], "from": since,
                              "parcel": lead["list_parcel"] or lead["tax_parcel"] or lead["notice_parcel"] or lead["parcel"]})
            if name == "none":
                answers.update({a["id"]: {"hold": "no_current_county_source"} for a in asked})
            elif name == "shelby":
                answers.update(readers.shelby(self.register, asked, today))
            else:
                answers.update(getattr(readers, name)(self, asked))
            after = []
            for r in batch:
                lead = leads.get(r["staging_id"]) or {}
                row = checked(r, answers[r["staging_id"]], lead.get("owner_name_records") or lead.get("full_name"), today)
                done[f"{name}_{'not_read' if answers[r['staging_id']].get('unread') else row['outcome']}"] += 1
                after.append(row)
            self._save(client, rows, after)
        return done

    def list_deeds(self, client, today: date) -> Dict[str, int]:
        out: Dict[str, int] = {}
        leads: Optional[List[Dict[str, Any]]] = None
        for county in ("davidson", "shelby"):
            newest = (client.table(DEEDS).select("recorded_on,checked_on").eq("county", county)
                      .order("checked_on", desc=True).limit(1).execute().data or [])
            if newest and newest[0]["checked_on"] > (today - timedelta(days=DEED_LIST_DAYS)).isoformat() or self._late():
                continue
            # Counties post deeds late, so each list looks back 60 days.
            since = max(DEEDS_FROM, today - timedelta(days=60))
            try:
                if county == "davidson":
                    deeds = readers.davidson_trustee_deeds(self, since)
                else:
                    deeds = readers.shelby_deed_rows(self.register.since(since, today))
            except readers.Unread:
                out[f"{county}_deeds_not_read"] = 1
                continue
            if leads is None:
                leads = self._our_leads(client, today)
            rows = {}
            for d in deeds:
                if not d["instrument"] or not d["recorded_on"]:
                    continue
                state, staging_id = lead_check(d, leads)
                rows[d["instrument"]] = {"county": county, "instrument": d["instrument"], "recorded_on": d["recorded_on"],
                                         "deed_date": d["deed_date"], "address": d["address"], "price": d["price"] or None,
                                         "buyer_kind": buyer_kind(d["buyer"]), "lead_check": state, "staging_id": staging_id,
                                         "checked_on": today.isoformat()}
            batch = list(rows.values())
            for start in range(0, len(batch), 200):
                client.table(DEEDS).upsert(batch[start:start + 200], on_conflict="county,instrument").execute()
            out[f"{county}_deeds"] = len(batch)
        return out

    def _our_leads(self, client, today: date) -> List[Dict[str, Any]]:
        since = (today - timedelta(days=300)).isoformat()
        out = []
        for source in LEAD_SOURCES:
            for r in pages(lambda: client.table(STAGING).select("id,property_address,staged_at,trustee_sale_date")
                           .eq("bot_source", source).gte("staged_at", since), 500):
                where = split_address(r["property_address"])
                staged = central_day(r["staged_at"])
                if where["identity"] and staged:
                    out.append({"id": r["id"], **where, "staged_on": staged,
                                "sale_date": str(r["trustee_sale_date"] or "")[:10] or None})
        return out

    def run(self) -> Dict[str, Any]:
        started = datetime.now(timezone.utc)
        self.deadline = time.monotonic() + RUN_SECONDS
        self.register = readers.ShelbyDeeds(self, self._late)
        client = _supabase()
        if client is None:
            return {"name": self.name, "status": "no_supabase", "staged": 0, "duplicates": 0, "fetched": 0}
        new, rows, notes, error = 0, {}, {}, None
        today = started.astimezone(CENTRAL).date()
        try:
            client.table(DEEDS).select("county").limit(1).execute()
            new = self.enroll(client)
            rows = self._open(client)
            self.refresh(client, rows, today)
            notes.update(self.check(client, rows, today))
            notes.update(self.list_deeds(client, today))
        except BotTimeout:
            raise
        except Exception as exc:  # noqa: BLE001
            if missing_table(exc):
                notes["waiting_for"] = "migration 20261224000100"
            else:
                error = type(exc).__name__     # job logs are public: no row text
        found = sum(n for k, n in notes.items() if isinstance(n, int) and any(o in k for o in ("sold_", "ownership_")))
        status = "failed" if error else "ok" if new or found or notes else "all_dupes"
        self._report_health(status=status, started_at=started, finished_at=datetime.now(timezone.utc), fetched_count=len(rows),
                            parsed_count=found, staged_count=0, duplicate_count=0, error_message=error, notes=notes or None)
        self.logger.info("enrolled=%s open=%s decided=%s %s", new, len(rows), found, dict(notes))
        return {"name": self.name, "status": status, "staged": 0, "duplicates": 0, "fetched": len(rows), "error": error}


def run() -> dict:
    return ForeclosureResultsBot().run()


if __name__ == "__main__":
    print(run())
    sys.exit(0)
