"""Source stopwatch summary: one small row a day for the CRM health page.

Every bot run already leaves day counts on its own bot_run_health row
(notes.timing, written by BotBase as rows are staged). This adds the last
30 days of those up into one table, measures how long newly ranked leads
waited between staging and the ranked list, and saves the result as the
day's `source_timing` row in bot_run_health. The site reads the latest one.

It measures. It changes nothing a bot collects and nothing about ranking.

What it reads, all of it thin:
  * bot_run_health rows of the last 30 days that carry notes.timing
  * its own rows of the last 30 days (one a day)
  * once per new ranked snapshot: the staging ids on the latest and the
    previous lead_opportunities days, then staged_at for the ids that are
    new, by primary key. Never a scan of staging.

    python -m src.bots.source_timing_bot            # writes today's row
    python -m src.bots.source_timing_bot --dry-run  # prints counts only
"""

from __future__ import annotations

import argparse
import json
import sys
import uuid
from datetime import date, datetime, time, timedelta, timezone
from typing import Any, Dict, List, Optional

from . import _source_timing as st
from ._base import _supabase

NAME = "source_timing"
PAGE = 500
MAX_PAGES = 40
SNAPSHOT_PAGE = 1000
SNAPSHOT_PAGES = 12        # the ranked list is capped at 5,000 a state
NEW_CAP = 1500             # more new ids than this is a re-rank, not new supply
ID_BATCH = 100
# refresh_lead_quality runs at 03:30 UTC and stamps rows with that UTC date,
# which is the evening before in Central.
REFRESH_UTC = time(3, 30)


def load_run_notes(client, since: datetime, until: datetime) -> List[Any]:
    """notes.timing from every run in the window. Raises rather than return
    part of the history: half a month would read as a faster source."""
    notes: List[Any] = []
    for _ in range(MAX_PAGES):
        res = (client.table("bot_run_health")
               .select("id,timing:notes->timing")
               .gte("started_at", since.isoformat()).lt("started_at", until.isoformat())
               .not_.is_("notes->timing", "null")
               .order("started_at", desc=True).order("id", desc=True)
               .range(len(notes), len(notes) + PAGE - 1).execute())
        page = getattr(res, "data", None) or []
        notes.extend(r.get("timing") for r in page)
        if len(page) < PAGE:
            return notes
    raise RuntimeError("run history exceeded the page limit; refusing a partial summary")


def load_own_rows(client, since: datetime) -> List[Dict[str, Any]]:
    res = (client.table("bot_run_health").select("id,started_at,status,ranked:notes->ranked_day")
           .eq("bot_source", NAME).gte("started_at", since.isoformat())
           .order("started_at", desc=True).limit(80).execute())
    return getattr(res, "data", None) or []


def _snapshot(client, day: str) -> Optional[List[Dict[str, Any]]]:
    rows: List[Dict[str, Any]] = []
    for page in range(SNAPSHOT_PAGES):
        batch = (client.table("lead_opportunities").select("staging_id,bot_source")
                 .eq("captured_on", day).order("rank")
                 .range(page * SNAPSHOT_PAGE, (page + 1) * SNAPSHOT_PAGE - 1).execute().data) or []
        rows.extend(batch)
        if len(batch) < SNAPSHOT_PAGE:
            return rows
    return None


def measure_ranked(client, known_days: set) -> Optional[Dict[str, Any]]:
    """Staged-to-ranked day buckets for leads new on the latest ranked list,
    or None when that snapshot is already measured. A lead counts as new when
    it was not on the previous snapshot."""
    latest = (client.table("lead_opportunities").select("captured_on")
              .order("captured_on", desc=True).limit(1).execute().data) or []
    if not latest:
        return {"skip": "no_ranked_list"}
    day = latest[0]["captured_on"]
    if day in known_days:
        return None
    before = (client.table("lead_opportunities").select("captured_on").lt("captured_on", day)
              .order("captured_on", desc=True).limit(1).execute().data) or []
    if not before:
        # Without an earlier list every lead looks new.
        return {"captured_on": day, "skip": "no_earlier_list"}
    prev_day = before[0]["captured_on"]
    now_rows, prev_rows = _snapshot(client, day), _snapshot(client, prev_day)
    if now_rows is None or prev_rows is None:
        return {"captured_on": day, "prev": prev_day, "skip": "list_too_long"}
    seen = {r.get("staging_id") for r in prev_rows}
    new = [r for r in now_rows if r.get("staging_id") and r["staging_id"] not in seen]
    if len(new) > NEW_CAP:
        return {"captured_on": day, "prev": prev_day, "new": len(new), "skip": "too_many_new"}
    staged_at: Dict[str, Any] = {}
    ids = [r["staging_id"] for r in new]
    for i in range(0, len(ids), ID_BATCH):
        for row in (client.table("homeowner_requests_staging").select("id,staged_at")
                    .in_("id", ids[i:i + ID_BATCH]).execute().data) or []:
            staged_at[row["id"]] = row.get("staged_at")
    ranked_on = st.central_day(datetime.combine(date.fromisoformat(day), REFRESH_UTC, tzinfo=timezone.utc))
    return {"captured_on": day, "prev": prev_day, "new": len(new),
            "by_source": st.ranked_lags(new, staged_at, ranked_on)}


def build(run_notes: List[Any], ranked_days: List[Any], today: date) -> Dict[str, Any]:
    """Pure: stored notes -> the summary the site shows."""
    staged: Dict[str, Dict[str, Any]] = {}
    for note in run_notes:
        st.merge(staged, note)
    ranked: Dict[str, Dict[str, int]] = {}
    done = set()
    for entry in ranked_days:
        if not isinstance(entry, dict) or entry.get("captured_on") in done or not isinstance(entry.get("by_source"), dict):
            continue
        done.add(entry.get("captured_on"))
        for source, hist in entry["by_source"].items():
            total = ranked.setdefault(source, {})
            for bucket, n in st.clean_lags(hist).items():
                total[bucket] = total.get(bucket, 0) + n
    summary = st.summarize(staged, ranked, today)
    summary["ranked_days"] = len(done)
    return summary


def run(dry_run: bool = False) -> Dict[str, Any]:
    out = {"name": NAME, "status": "ok", "staged": 0, "duplicates": 0, "fetched": 0}
    client = _supabase()
    if client is None:
        print(f"[{NAME}] nothing done: no Supabase credentials")
        return {**out, "status": "no_supabase"}
    now = datetime.now(timezone.utc)
    since = now - timedelta(days=st.WINDOW_DAYS)
    today = st.central_day(now)
    try:
        own = load_own_rows(client, since)
        stored = [r.get("ranked") for r in own if isinstance(r.get("ranked"), dict)]
        try:
            ranked_day = measure_ranked(client, {r["captured_on"] for r in stored if r.get("captured_on")})
        except Exception as exc:
            # The ranked list is optional here; the staging figures still stand.
            print(f"[{NAME}] ranked list not read ({type(exc).__name__}); staging figures only")
            ranked_day = None
        todays = next((r for r in own if r.get("status") == "ok"
                       and st.central_day(datetime.fromisoformat(str(r["started_at"]).replace("Z", "+00:00"))) == today), None)
        if ranked_day is None and todays is not None and isinstance(todays.get("ranked"), dict):
            ranked_day = todays["ranked"]      # keep what this morning's run measured
        summary = build(load_run_notes(client, since, now), [ranked_day] + stored, today)
        if ranked_day is not None:
            summary["ranked_day"] = ranked_day
        measured = sum(s["n"] for s in summary["sources"].values())
        out["fetched"] = measured
        print(f"[{NAME}] {len(summary['sources'])} sources, {measured} rows timed, "
              f"{summary['ranked_days']} ranked days, window {summary['window']['from']} to {summary['window']['to']}")
        if dry_run:
            print(json.dumps({k: v for k, v in summary.items() if k != "ranked_day"}, indent=1))
            return out
        row = {"status": "ok", "finished_at": datetime.now(timezone.utc).isoformat(),
               "fetched_count": measured, "parsed_count": len(summary["sources"]),
               "staged_count": 0, "duplicate_count": 0, "error_message": None, "notes": summary}
        if todays is not None:
            # One row a day: the afternoon run replaces the morning's.
            client.table("bot_run_health").update(row).eq("id", todays["id"]).eq("bot_source", NAME).execute()
        else:
            client.table("bot_run_health").insert(
                {**row, "bot_source": NAME, "run_id": str(uuid.uuid4()), "started_at": now.isoformat()}).execute()
        return out
    except Exception as exc:
        print(f"[{NAME}] failed: {type(exc).__name__}")
        if not dry_run:
            try:
                client.table("bot_run_health").insert({
                    "bot_source": NAME, "run_id": str(uuid.uuid4()), "started_at": now.isoformat(),
                    "finished_at": datetime.now(timezone.utc).isoformat(), "status": "failed",
                    "fetched_count": 0, "parsed_count": 0, "staged_count": 0, "duplicate_count": 0,
                    "error_message": type(exc).__name__}).execute()
            except Exception:
                pass
        return {**out, "status": "failed", "error": type(exc).__name__}


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description="Summarize source timing for the CRM health page.")
    ap.add_argument("--dry-run", action="store_true", help="read and print, write nothing")
    args = ap.parse_args(argv)
    return 0 if run(dry_run=args.dry_run)["status"] in ("ok", "no_supabase") else 1


if __name__ == "__main__":
    sys.exit(main())
