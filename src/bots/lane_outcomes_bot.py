"""How ranked estate, tax sale and code case leads ended.

foreclosure_results does this for foreclosures with a sale date. This step
does it for three more lanes from what their own bots already store on the
staged row, so the weekly ranking check (rank_learning) has something to
compare those lanes' weights with. The rules, and the lanes that have no
honest ending yet, are in _lane_outcomes.

It reads no website and no county system. Each run:

  1. the newest ranked list, lane rows only, to find leads not yet tracked
     (at most ENROLL_CAP new ones a run, best rank first)
  2. tracked rows that are still open and due (at most CHECK_CAP)
  3. for those leads only, one status and one day from the staged row, by
     primary key in batches of ID_BATCH; never a whole payload, and never a
     filter on anything inside one

  4. at most REREAD_CAP Nashville cases recorded closed before the result of
     the last activity was read, to say how each closed. Their ids join the
     same keyed staged read; each row is reread once (_lane_outcomes.reread)

first_ranked_on is the first ranked list this tracker saw the lead on. For a
lead ranked before the tracker started, or held back by the cap, that is later
than its true first day, so the ranking check then reads a later list row.

It writes lane_outcomes and one health row with counts by lane and outcome.
It never writes a staged lead, the ranked list or any ranking input.

Until migration 20261228000300 (site repo) is applied, or without
credentials, it does nothing and says why.

Distress type: N/A (measurement only).

    python -m src.bots.lane_outcomes_bot --dry-run   # read and count, write nothing
    python -m src.bots.lane_outcomes_bot
"""

from __future__ import annotations

import argparse
import sys
import time
import uuid
from datetime import date, datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from . import _lane_outcomes as rules
from ._base import _supabase
from ._sale_events import missing_table
from ._source_timing import central_day

NAME = "lane_outcomes"
MIGRATION = "20261228000300"
TABLE, RANKED, STAGING, HEALTH = "lane_outcomes", "lead_opportunities", "homeowner_requests_staging", "bot_run_health"
COLUMNS = ("staging_id,pipeline_lead_key,lane,bot_source,county,first_ranked_on,outcome,outcome_class,observed_on,"
           "evidence,open,first_checked_on,last_checked_on,next_check_on")
PAGE = 1000               # PostgREST's row limit
KNOWN_PAGES = 20          # 20,000 tracked leads; past that, refuse to guess which are new
LIST_PAGES = 5            # the Tennessee list is capped at 5,000
ENROLL_CAP = 200
CHECK_CAP = 200
REREAD_CAP = 100          # closed Nashville cases given their result, a run
ID_BATCH = 100
WRITE_BATCH = 200
PAUSE = 0.2               # between requests: the database is small
RUN_SECONDS = 120


class _Late(Exception):
    pass


class _Reader:
    """Paced reads with one clock for the whole run."""

    def __init__(self, client):
        self.client, self.deadline, self.requests = client, time.monotonic() + RUN_SECONDS, 0

    def late(self) -> bool:
        return time.monotonic() > self.deadline

    def get(self, query) -> List[Dict[str, Any]]:
        if self.late():
            raise _Late()
        if self.requests and PAUSE:
            time.sleep(PAUSE)
        self.requests += 1
        return getattr(query.execute(), "data", None) or []


def known_ids(reader: _Reader) -> set:
    """Every tracked lead's id, in pages by primary key."""
    out: set = set()
    last = None
    for _ in range(KNOWN_PAGES):
        query = reader.client.table(TABLE).select("staging_id")
        if last is not None:
            query = query.gt("staging_id", last)
        page = reader.get(query.order("staging_id").limit(PAGE))
        out.update(r["staging_id"] for r in page)
        if len(page) < PAGE:
            return out
        last = page[-1]["staging_id"]
    raise RuntimeError(f"more than {KNOWN_PAGES} pages of tracked leads")


def newly_ranked(reader: _Reader, known: set) -> Tuple[Optional[str], List[Dict[str, Any]]]:
    """Lane rows on the newest ranked list that are not tracked yet, best rank
    first. One day, a few columns, in pages by rank."""
    client = reader.client
    latest = reader.get(client.table(RANKED).select("captured_on").order("captured_on", desc=True).limit(1))
    if not latest:
        return None, []
    day, last, out = latest[0]["captured_on"], 0, []
    for _ in range(LIST_PAGES):
        page = reader.get(client.table(RANKED).select("captured_on,rank,staging_id,bot_source,distress_type,county")
                          .eq("captured_on", day).in_("distress_type", list(rules.DISTRESS_TYPES))
                          .in_("bot_source", list(rules.BOT_SOURCES)).gt("rank", last).order("rank").limit(PAGE))
        out += [r for r in page if r.get("staging_id") and r["staging_id"] not in known
                and rules.source_for(r.get("bot_source"), r.get("distress_type"))]
        if len(page) < PAGE or len(out) >= ENROLL_CAP:
            break
        last = page[-1]["rank"]
    first: Dict[str, Dict[str, Any]] = {}
    for r in out:
        first.setdefault(r["staging_id"], r)
    return day, list(first.values())[:ENROLL_CAP]


def due_rows(reader: _Reader, today: date) -> List[Dict[str, Any]]:
    return reader.get(reader.client.table(TABLE).select(COLUMNS).eq("open", True)
                      .lte("next_check_on", today.isoformat()).order("next_check_on").limit(CHECK_CAP))


def unread_results(reader: _Reader, today: date) -> List[Dict[str, Any]]:
    """Nashville cases closed with no result read yet, not looked at today.
    The table is one small row a ranked lane lead, so this filter is cheap."""
    return reader.get(reader.client.table(TABLE).select(COLUMNS).eq("lane", "code")
                      .eq("bot_source", rules.REREAD_SOURCE).eq("outcome", "case_closed")
                      .eq("evidence", rules.NASHVILLE_UNREAD).lt("last_checked_on", today.isoformat())
                      .order("staging_id").limit(REREAD_CAP))


def staged(reader: _Reader, by_reader: Dict[str, List[str]], counts: Dict[str, int]) -> Dict[str, Dict[str, Any]]:
    """id -> the few staged columns its reader needs. An id that is missing
    from the answer was not read, whatever the reason."""
    out: Dict[str, Dict[str, Any]] = {}
    for name in sorted(by_reader):
        ids = sorted(set(by_reader[name]))
        for start in range(0, len(ids), ID_BATCH):
            try:
                rows = reader.get(reader.client.table(STAGING).select(rules.SELECT[name]).in_("id", ids[start:start + ID_BATCH]))
            except _Late:
                counts["out_of_time"] = counts.get("out_of_time", 0) + 1
                return out
            except Exception as exc:  # noqa: BLE001
                if missing_table(exc):
                    raise
                counts["staged_read_failed"] = counts.get("staged_read_failed", 0) + 1
                continue
            for r in rows:
                # A row restaged under another source is no longer this reader's to judge.
                if (rules.source_for(r.get("bot_source"), r.get("distress_type")) or ("", ""))[1] == name:
                    out[r["id"]] = r
    return out


def work(reader: _Reader, today: date) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """The rows to save, and counts. Reads only."""
    counts: Dict[str, Any] = {}
    known = known_ids(reader)       # first, so a missing table stops the run before any other read
    day, new = newly_ranked(reader, known)
    due = due_rows(reader, today)
    again = unread_results(reader, today) if REREAD_CAP > 0 else []
    by_reader: Dict[str, List[str]] = {}
    readers: Dict[str, Tuple[str, str]] = {}
    for r in new:
        readers[r["staging_id"]] = rules.source_for(r["bot_source"], r["distress_type"])
    for row in due:
        # The lane's readers differ by source; the staged row itself says which.
        found = next((v for (source, _), v in rules.SOURCES.items()
                      if source == row["bot_source"] and v[0] == row["lane"]), None)
        if found:
            readers[row["staging_id"]] = found
    for sid, (_, name) in readers.items():
        by_reader.setdefault(name, []).append(sid)
    by_reader.setdefault("nashville", []).extend(row["staging_id"] for row in again)
    if not by_reader["nashville"]:
        del by_reader["nashville"]
    seen = staged(reader, by_reader, counts)

    save: List[Dict[str, Any]] = []
    for r in new:
        lane, name = readers[r["staging_id"]]
        got = seen.get(r["staging_id"])
        if got is None or not got.get("pipeline_lead_key"):
            counts["new_not_read"] = counts.get("new_not_read", 0) + 1      # tried again next run
            continue
        save.append(rules.checked(rules.enrolled(r, lane, got["pipeline_lead_key"], today), name, got, today))
        counts["enrolled"] = counts.get("enrolled", 0) + 1
    for row in due:
        if row["staging_id"] not in readers:
            counts["no_reader"] = counts.get("no_reader", 0) + 1
            continue
        after = rules.checked(row, readers[row["staging_id"]][1], seen.get(row["staging_id"]), today)
        counts["checked"] = counts.get("checked", 0) + 1
        if after != row:
            save.append(after)
    counts["ended"] = sum(1 for r in save if r["outcome"] != rules.OPEN)
    counts["list_day"] = day
    counts["by_lane"] = rules.tally(save)
    # After the counts above: a reread is an old ending said more exactly, not a new one.
    for row in again:
        after = rules.reread(row, seen.get(row["staging_id"]), today)
        if after != row:
            save.append(after)
            counts["result_reread"] = counts.get("result_reread", 0) + 1
            if after["outcome"] != row["outcome"]:
                counts["reread_to_complied"] = counts.get("reread_to_complied", 0) + 1
    return save, counts


def run(write: bool = True, now: Optional[datetime] = None) -> Dict[str, Any]:
    out = {"name": NAME, "status": "ok", "staged": 0, "duplicates": 0, "fetched": 0}
    client = _supabase()
    if client is None:
        print(f"[{NAME}] nothing done: no Supabase credentials")
        return {**out, "status": "no_supabase"}
    now = now or datetime.now(timezone.utc)
    today = central_day(now)
    save: List[Dict[str, Any]] = []
    notes: Dict[str, Any] = {}
    error = None
    try:
        save, notes = work(_Reader(client), today)
        if write:
            stamp = datetime.now(timezone.utc).isoformat()
            for start in range(0, len(save), WRITE_BATCH):
                client.table(TABLE).upsert([{**r, "updated_at": stamp} for r in save[start:start + WRITE_BATCH]],
                                           on_conflict="staging_id").execute()
            notes["written"] = len(save)
    except Exception as exc:  # noqa: BLE001
        if missing_table(exc):
            print(f"[{NAME}] nothing done: waiting for migration {MIGRATION} (lane_outcomes table)")
            return out
        error = "out_of_time" if isinstance(exc, _Late) else type(exc).__name__     # job logs are public: no row text
    print(f"[{NAME}] {'failed: ' + error if error else 'done'} {notes}")
    if write:
        try:
            client.table(HEALTH).insert({
                "bot_source": NAME, "run_id": str(uuid.uuid4()), "started_at": now.isoformat(),
                "finished_at": datetime.now(timezone.utc).isoformat(), "status": "failed" if error else "ok",
                "fetched_count": notes.get("enrolled", 0) + notes.get("checked", 0), "parsed_count": notes.get("ended", 0),
                "staged_count": 0, "duplicate_count": 0, "error_message": error, "notes": notes or None}).execute()
        except Exception as exc:  # noqa: BLE001
            print(f"[{NAME}] health row not saved: {type(exc).__name__}")
    return {**out, "status": "failed" if error else "ok", "fetched": notes.get("enrolled", 0) + notes.get("checked", 0),
            **({"error": error} if error else {})}


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description="Record how ranked estate, tax sale and code case leads ended.")
    ap.add_argument("--dry-run", action="store_true", help="read and print counts; write nothing")
    args = ap.parse_args(argv)
    return 0 if run(write=not args.dry_run)["status"] in ("ok", "no_supabase") else 1


if __name__ == "__main__":
    sys.exit(main())
