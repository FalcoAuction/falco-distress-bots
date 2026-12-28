"""Ranking that learns, in shadow: one small report a week.

Reads how tracked foreclosure leads ended, compares that with the score parts
stored on each lead's first ranked day, and saves the result as a
`rank_learning` row in bot_run_health. The rules are in _rank_learning.

It writes that one health row and nothing else. It never writes to
lead_opportunities, to a staged lead or to any ranking input, and it changes
no weight: the weights are SQL in the site repo and moving one stays a
person's decision.

Weekly, on Monday (Central). Deeds are recorded through the business week and
the results tracker lists them on its own weekly pass, so Monday morning sees
a whole week of results; Sunday is left to the backup and the weekly heavy
job. A missed Monday is made up on the next run. Until the results tables
exist, or without credentials, it does nothing and says why.

What it reads, all of it thin and by key:
  * foreclosure_results whose sale date has passed, in pages by primary key
  * lane_outcomes (estates, tax sales, code cases), six small columns in pages
    by primary key; when the table is missing the report says so and goes on
  * only for leads whose outcome window has closed: their sale_date_events,
    four light staging columns by primary key, and their own row on the list
    of their first ranked day
  * applied call logs (outcome and who was reached, no transcript)
  * the latest ranked list, only when a signal is called 'predicts'
  * the operator's verdicts on Today's five (crm_today_feedback) from the last
    120 days, small columns and never the note, and each judged lead's own
    row on the list of its ranked day. A separate section of the report;
    when the table is missing it says so and the rest is unchanged

    python -m src.bots.rank_learning_bot --report   # print the report, write nothing
    python -m src.bots.rank_learning_bot            # the weekly step (writes on its day)
"""

from __future__ import annotations

import argparse
import sys
import time
import uuid
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

from . import _rank_learning as rl
from ._base import _supabase
from ._sale_events import missing_table
from ._source_timing import central_day

NAME = "rank_learning"
RUN_WEEKDAY = 0            # Monday, Central
PAGE = 500
MAX_PAGES = 20             # 10,000 tracked leads; past that, refuse a partial answer
ID_BATCH = 100
CALL_PAGES = 4
LIST_PAGE = 1000
LIST_PAGES = 5             # the Tennessee list is capped at 5,000
FL_RANK = 100000           # Florida ranks start above this (refresh_lead_quality)
PAUSE = 0.2                # between requests: the database is small
RUN_SECONDS = 240

RESULTS, EVENTS, RANKED, STAGING, CALLS, HEALTH = ("foreclosure_results", "sale_date_events", "lead_opportunities",
                                                   "homeowner_requests_staging", "crm_calls", "bot_run_health")
LANES = "lane_outcomes"     # estates, tax sales and code cases (lane_outcomes_bot)
FEEDBACK = "crm_today_feedback"     # the operator's verdicts (site migration 20261228000100)
PICK_PAGES = 4             # 2,000 verdict rows in the window; one operator gives at most a few a day
PICK_LIST_DAYS = 60        # ranked days read for judged leads, newest first: one small request a day
PICK_COLUMNS = ("id,day,created_at,lead_id,verdict,reason,card_position,lead_rank,ranked_day,days_to_sale,"
                "sale_window,proof,value_flag,next_action")


class _Late(Exception):
    pass


class _Reader:
    """Paced reads with one clock for the whole run."""

    def __init__(self, client):
        self.client, self.deadline, self.requests = client, time.monotonic() + RUN_SECONDS, 0

    def get(self, query) -> List[Dict[str, Any]]:
        if time.monotonic() > self.deadline:
            raise _Late()
        if self.requests and PAUSE:
            time.sleep(PAUSE)
        self.requests += 1
        return getattr(query.execute(), "data", None) or []

    def keyset(self, build, key: str, pages: int, size: Optional[int] = None) -> List[Dict[str, Any]]:
        rows: List[Dict[str, Any]] = []
        last, size = None, size or PAGE
        for _ in range(pages):
            query = build()
            if last is not None:
                query = query.gt(key, last)
            page = self.get(query.order(key).limit(size))
            rows += page
            if len(page) < size:
                return rows
            last = page[-1][key]
        raise RuntimeError(f"more than {pages} pages; refusing a partial answer")

    def by_ids(self, build, column: str, ids: List[str]) -> List[Dict[str, Any]]:
        rows: List[Dict[str, Any]] = []
        for start in range(0, len(ids), ID_BATCH):
            rows += self.get(build().in_(column, ids[start:start + ID_BATCH]).limit(1000))
        return rows


def due(client, now: datetime) -> Tuple[bool, str]:
    """Monday in Central, once; or any day when the last report is over a week old."""
    last = (client.table(HEALTH).select("started_at").eq("bot_source", NAME).eq("status", "ok")
            .order("started_at", desc=True).limit(1).execute().data) or []
    today = central_day(now)
    if last:
        try:
            ran = central_day(datetime.fromisoformat(str(last[0]["started_at"]).replace("Z", "+00:00")))
        except ValueError:
            ran = None
        # Four days, not seven: a week made up on a Wednesday must not push
        # the next Monday's report out.
        if ran and (today - ran).days < 4:
            return False, f"already reported on {ran.isoformat()}"
        if ran and (today - ran).days > 7:
            return True, "catching up a missed week"
    if today.weekday() != RUN_WEEKDAY:
        return False, "runs on Mondays (Central)"
    return True, "Monday"


def _has_reader(county: Any) -> bool:
    # Imported here: the readers pull in the county parcel tools.
    from ._foreclosure_readers import reader_for
    return reader_for(county) != "none"


def _buyer_kind(name: Any) -> str:
    from ._foreclosure_outcome import buyer_kind
    return buyer_kind(name)


def collect(reader: _Reader, today: date) -> Tuple[List[Dict[str, Any]], List[str]]:
    """Tracked leads as _rank_learning.analyze wants them, and what could not be read."""
    client = reader.client
    tracked = reader.keyset(
        lambda: client.table(RESULTS).select("staging_id,bot_source,county,first_sale_date,sale_date,moved_count,"
                                             "first_ranked_on,outcome,open,buyer").lt("sale_date", today.isoformat()),
        "staging_id", MAX_PAGES)
    leads = [{"key": r["staging_id"], "bot_source": r.get("bot_source"), "county": r.get("county"),
              "first_sale_date": r.get("first_sale_date"), "sale_date": r.get("sale_date"),
              "moved_count": r.get("moved_count"), "first_ranked_on": r.get("first_ranked_on"),
              "result": r.get("outcome"), "open": bool(r.get("open")),
              # The grantee's name stops here: only its kind goes on.
              "buyer_kind": _buyer_kind(r.get("buyer")) if r.get("outcome") == "ownership_changed" else None,
              "has_reader": _has_reader(r.get("county")), "events": [], "contact": None, "ranked": None, "now": {}}
             for r in tracked]
    # Everything below is read only for leads old enough to be rated.
    cutoff = (today - timedelta(days=rl.RESULT_DAYS)).isoformat()
    done = {l["key"]: l for l in leads if str(l["sale_date"] or "9") < cutoff}
    sale_ids = sorted(done)
    unread: List[str] = []

    def optional(what: str, step) -> None:
        try:
            step()
        except _Late:
            unread.append(f"{what} (ran out of time)")
        except Exception as exc:  # noqa: BLE001
            unread.append(f"{what} ({'not available yet' if missing_table(exc) else type(exc).__name__})")

    def lanes() -> None:
        # A lead already tracked as a foreclosure keeps that record.
        have = {l["key"] for l in leads}
        for r in reader.keyset(lambda: client.table(LANES).select(
                "staging_id,lane,bot_source,county,first_ranked_on,outcome_class"), "staging_id", MAX_PAGES):
            if r["staging_id"] in have:
                continue
            lead = {"key": r["staging_id"], "lane": r.get("lane"), "lane_class": r.get("outcome_class"),
                    "bot_source": r.get("bot_source"), "county": r.get("county"), "first_ranked_on": r.get("first_ranked_on"),
                    "first_sale_date": None, "sale_date": None, "moved_count": 0, "result": None, "open": False,
                    "buyer_kind": None, "has_reader": True, "events": [], "contact": None, "ranked": None, "now": {}}
            leads.append(lead)
            if str(lead["first_ranked_on"] or "9") < cutoff:
                done[lead["key"]] = lead

    optional("lane outcomes, so estates, tax sales and code cases are not counted", lanes)
    if not done:
        return leads, unread
    ids = sorted(done)

    def events() -> None:
        for e in reader.by_ids(lambda: client.table(EVENTS).select("staging_id,kind,old_date,new_date,seen_at"), "staging_id", sale_ids):
            try:
                seen = central_day(datetime.fromisoformat(str(e["seen_at"]).replace("Z", "+00:00"))).isoformat()
            except (KeyError, ValueError):
                continue
            done[e["staging_id"]]["events"].append({"kind": e.get("kind"), "old_date": e.get("old_date"),
                                                    "new_date": e.get("new_date"), "seen_on": seen})

    def staging() -> None:
        for s in reader.by_ids(lambda: client.table(STAGING).select(
                "id,staging_status,rejection_reason,mortgage_balance,property_value_source"), "id", ids):
            lead = done[s["id"]]
            lead["review"], lead["rejection_reason"] = s.get("staging_status"), s.get("rejection_reason")
            lead["now"] = {"has_recorded_loan": s.get("mortgage_balance") is not None,
                           "value_source": s.get("property_value_source")}

    def calls() -> None:
        rows = reader.keyset(lambda: client.table(CALLS).select("id,staging_id,outcome:ai_result->>outcome,reached:ai_result->>reached")
                             .eq("ai_status", "applied").not_.is_("staging_id", "null"), "id", CALL_PAGES)
        for lead in done.values():
            lead["contact"] = False
        for c in rows:
            if c.get("staging_id") in done and c.get("outcome") in rl.CONTACT_OUTCOMES and c.get("reached") not in rl.NOT_THE_HOUSE:
                done[c["staging_id"]]["contact"] = True

    def history() -> None:
        by_day: Dict[str, List[str]] = {}
        for lead in done.values():
            if lead.get("first_ranked_on"):
                by_day.setdefault(str(lead["first_ranked_on"])[:10], []).append(lead["key"])
        for day in sorted(by_day):
            for row in reader.by_ids(lambda: client.table(RANKED).select(
                    "staging_id,property_value,fit_label,distress_type,sale_date").eq("captured_on", day),
                    "staging_id", sorted(by_day[day])):
                done[row["staging_id"]]["ranked"] = row

    optional("sale date events, so 'owner acted' is not counted", events)
    optional("review status, so rejections and the loan and value source signals are not counted", staging)
    optional("call logs, so 'contact' is not counted", calls)
    optional("first ranked day rows, so value, fit and days to sale are unknown", history)
    return leads, unread


def operator_picks(reader: _Reader, today: date) -> Dict[str, Any]:
    """The operator picks section. Any failure is named in the section and
    never reaches the rest of the report."""
    client = reader.client
    try:
        start = (today - timedelta(days=rl.PICK_WINDOW_DAYS)).isoformat()
        rows = reader.keyset(lambda: client.table(FEEDBACK).select(PICK_COLUMNS).gte("day", start), "id", PICK_PAGES)
    except _Late:
        return rl.picks_unavailable("ran out of time")
    except Exception as exc:  # noqa: BLE001
        return rl.picks_unavailable("the verdicts table is not in this database" if missing_table(exc) else type(exc).__name__)
    latest, _, _ = rl.latest_verdicts(rows)
    by_day: Dict[str, List[str]] = {}
    for lead, row in latest.items():
        if row.get("ranked_day"):
            by_day.setdefault(str(row["ranked_day"])[:10], []).append(lead)
    ranked: Dict[str, Dict[str, Any]] = {}
    unread: List[str] = []
    days = sorted(by_day, reverse=True)
    if len(days) > PICK_LIST_DAYS:
        unread.append(f"ranked list rows for {len(days) - PICK_LIST_DAYS} older ranked days")
    try:
        for day in days[:PICK_LIST_DAYS]:
            for row in reader.by_ids(lambda: client.table(RANKED).select(
                    "staging_id,bot_source,county,property_value,fit_label,distress_type").eq("captured_on", day),
                    "staging_id", sorted(by_day[day])):
                ranked[row["staging_id"]] = row
    except Exception as exc:  # noqa: BLE001
        unread.append("some ranked list rows (" + ("ran out of time" if isinstance(exc, _Late)
                      else "not available yet" if missing_table(exc) else type(exc).__name__) + ")")
    return rl.analyze_picks(rows, ranked, unread)


def latest_list(reader: _Reader) -> Tuple[Optional[str], List[Dict[str, Any]]]:
    """The newest Tennessee ranked list: score and signal columns, no ids."""
    client = reader.client
    latest = reader.get(client.table(RANKED).select("captured_on").order("captured_on", desc=True).limit(1))
    if not latest:
        return None, []
    day = latest[0]["captured_on"]
    rows = reader.keyset(lambda: client.table(RANKED).select(
        "rank,score,bot_source,county,distress_type,property_value,fit_label,sale_date")
        .eq("captured_on", day).lte("rank", FL_RANK), "rank", LIST_PAGES, LIST_PAGE)
    return day, rows


def build(client, today: date) -> Tuple[Dict[str, Any], int]:
    reader = _Reader(client)
    leads, unread = collect(reader, today)
    notes = rl.analyze(leads, today, unread)
    if notes["suggest"]:
        try:
            day, rows = latest_list(reader)
            notes["shadow"] = rl.shadow(rows, notes["suggest"], day) if day else {"skip": "no ranked list"}
        except Exception as exc:  # noqa: BLE001
            notes["shadow"] = {"skip": "ran out of time" if isinstance(exc, _Late) else type(exc).__name__}
    else:
        notes["shadow"] = rl.shadow([], [], None)
    notes["shadow"]["note"] = "Tennessee list only; nothing is written to the ranking"
    notes["operator_picks"] = operator_picks(reader, today)     # last: it never holds up the outcome report
    return notes, len(leads)


def run(report: bool = False, now: Optional[datetime] = None) -> Dict[str, Any]:
    """The weekly step. report=True prints the same report on any day and writes nothing."""
    out = {"name": NAME, "status": "ok", "staged": 0, "duplicates": 0, "fetched": 0}
    client = _supabase()
    if client is None:
        # The operator's report leads with its answer, so no log line goes first.
        print("Not enough data yet: there are no database credentials here, so nothing was read." if report
              else f"[{NAME}] nothing done: no Supabase credentials")
        if report:
            print(rl.render_picks(rl.picks_unavailable("there are no database credentials here")))
        return {**out, "status": "no_supabase"}
    now = now or datetime.now(timezone.utc)
    try:
        if not report:
            ready, why = due(client, now)
            if not ready:
                print(f"[{NAME}] nothing done: {why}")
                return out
        notes, read = build(client, central_day(now))
    except Exception as exc:  # noqa: BLE001
        if missing_table(exc):
            # Before migration 20261224000100 there is nothing to learn from.
            print("Not enough data yet: the sale results tables do not exist in this database (migration 20261224000100)."
                  if report else f"[{NAME}] nothing done: waiting for migration 20261224000100 (sale results tables)")
            return out
        print(f"[{NAME}] failed: {type(exc).__name__}")      # job logs are public: no row text
        if not report:
            try:
                client.table(HEALTH).insert({
                    "bot_source": NAME, "run_id": str(uuid.uuid4()), "started_at": now.isoformat(),
                    "finished_at": datetime.now(timezone.utc).isoformat(), "status": "failed",
                    "fetched_count": 0, "parsed_count": 0, "staged_count": 0, "duplicate_count": 0,
                    "error_message": type(exc).__name__}).execute()
            except Exception:  # noqa: BLE001
                pass
        return {**out, "status": "failed", "error": type(exc).__name__}
    out["fetched"] = read
    if report:
        print(rl.render(notes))
        print(rl.render_picks(notes.get("operator_picks")))
        return out
    verdicts = {name: s["verdict"] for name, s in notes["signals"].items()}
    print(f"[{NAME}] {notes['headline']} tracked={read} rated={notes['cohort']['rated']} "
          f"top25_changed={notes['shadow'].get('changed', 'not read')} verdicts={verdicts}")
    try:
        client.table(HEALTH).insert({
            "bot_source": NAME, "run_id": str(uuid.uuid4()), "started_at": now.isoformat(),
            "finished_at": datetime.now(timezone.utc).isoformat(), "status": "ok",
            "fetched_count": read, "parsed_count": notes["cohort"]["rated"], "staged_count": 0, "duplicate_count": 0,
            "error_message": None, "notes": notes}).execute()
    except Exception as exc:  # noqa: BLE001
        print(f"[{NAME}] report not saved: {type(exc).__name__}")
        return {**out, "status": "failed", "error": type(exc).__name__}
    return out


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description="Check the ranking's signals against recorded outcomes (shadow only).")
    ap.add_argument("--report", action="store_true", help="print the report for the operator; write nothing")
    args = ap.parse_args(argv)
    return 0 if run(report=args.report)["status"] in ("ok", "no_supabase") else 1


if __name__ == "__main__":
    sys.exit(main())
