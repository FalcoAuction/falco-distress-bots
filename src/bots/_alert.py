"""
Post-run alerting for the daily pipeline.

Reads bot_run_health (last 30 days) plus the runner's summary JSON,
decides what a human needs to know, prints it, and emails it through
Resend when RESEND_API_KEY is set and there is at least one alert.
No alerts, no email. Failed delivery makes the job fail visibly.

Before this existed nothing notified anyone. `continue-on-error: true`
on both pipeline steps meant the workflow could not go red, so BatchData
403'd for two months and a WAF blocked mackie_wolf for weeks while every
run looked fine.

Rules (each becomes a heading in the report):
  runner_incomplete    summary missing or never finished (job timeout hit)
  critical_incomplete  a critical bot did not reach a terminal status
  overrun              runner used more than its budget
  layout_changed       a source's file or page changed shape (first time, not twice)
  volume_drop          last two reads far below this source's normal, weekday allowed for
  saved_copy           a source is running on its last good copy
  watcher              the site's own check on this pipeline has stopped
  timed_out            bot hit its per-bot cap in the last 24h
  failed_twice         a bot's last two runs both failed or crashed
  stuck_running        a `running` row older than 3h that nobody closed
  frozen_source        latest status is frozen_source (identical output
                       for frozen_after_runs consecutive runs)
  silent               expected producer hasn't staged a row within its
                       max_silent_days (thresholds from bot_health_monitor)
  skipped_budget       bots the budget gate skipped (informational)

Bots in ACKNOWLEDGED are listed under "known" with the reason and never
alert. Add a bot there when its failure is a decision, not a bug.

    python -m src.bots._alert            # prints; emails if RESEND_API_KEY set
    python -m src.bots._alert --dry-run  # prints only
"""

from __future__ import annotations

import argparse
import json
import os
import re
import statistics
import sys
import uuid
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

try:
    from dotenv import load_dotenv
    _here = Path(__file__).resolve()
    for _parent in [_here.parent, *_here.parents]:
        if (_parent / ".env").exists():
            load_dotenv(_parent / ".env", override=False)
            break
except ImportError:
    pass

from ._base import _supabase
from .bot_health_monitor import EXPECTED_BOTS
from ._paid import PAID_BOTS, paid_data_enabled

SUMMARY_PATH = Path("out/reports/new_bots_summary.json")
RESEND_URL = "https://api.resend.com/emails"
ALERT_FROM = "FALCO Pipeline <falco@falco.llc>"
DEFAULT_ALERT_TO = "falco@falco.llc"
STUCK_AFTER = timedelta(hours=3)
LOOKBACK_DAYS = 30

# Failures that are decisions, not bugs. Listed, never alerted.
ACKNOWLEDGED: Dict[str, str] = {
    "mtn_lis_pendens_rod": "ROD subscriptions not purchased; skipped_no_creds by design",
    "courtlistener_bankruptcy": "retired 2026-11-20: free API tier does not allow commercial use; petitions come from court RSS",
    "bankruptcy_schedule_d": "retired 2026-11-20 with courtlistener_bankruptcy",
    "tn_public_notice": "collection stopped: non-commercial terms; permitted replacement required",
    "tn_lis_pendens": "collection stopped with Tennessee Public Notice; coverage gap",
    "tn_boat_notice": "collection stopped with Tennessee Public Notice; coverage gap",
    "knoxville_poh": "collection stopped 2026-12-15: city site blocks the shared agent; permission or records request required",
    "hud_reo": "collection stopped 2026-12-15: robots.txt disallows all automated reading; inventory only, no leads lost",
    "shelby_receiver_roster": "collection stopped 2026-12-15: county site blocks the shared agent; permission or records request required",
    "usda_rhs": "disabled 2026-12-15: guessed endpoints return HTTP 500; never produced a lead",
    "tn_probate": "disabled 2026-05-06 pending a per-bot cap; the cap exists now, re-enabling is a decision",
}

FAIL_STATUSES = {"failed", "crashed", "timed_out"}
ZERO_STREAK_RUNS = 6  # about three days at two runs a day
LAYOUT_CHANGED = re.compile(r"layout_?changed|schema_changed|columns changed", re.I)
VOLUME_FLOOR = 20     # a source this small swings too much to judge
VOLUME_DROP = 0.4
ALERT_ROW = "pipeline_alert"     # what this report said and whether it was delivered
WATCH_ROW = "pipeline_watch"     # written daily by the site (/api/cron/pipeline-watch)
WATCH_LIMIT = timedelta(hours=50)


def _parse_ts(v: Any) -> Optional[datetime]:
    if not v:
        return None
    try:
        s = str(v).replace("Z", "+00:00")
        d = datetime.fromisoformat(s)
        return d if d.tzinfo else d.replace(tzinfo=timezone.utc)
    except Exception:
        return None


def load_rows(days: int = LOOKBACK_DAYS) -> List[Dict[str, Any]]:
    client = _supabase()
    if client is None:
        raise RuntimeError("no supabase client (missing creds)")
    until = datetime.now(timezone.utc)
    since = (until - timedelta(days=days)).isoformat()
    rows: List[Dict[str, Any]] = []
    # A large limit does not override the PostgREST response cap. Read
    # every page, with a stable ordering and a fixed window for this run.
    for _ in range(100):
        res = (
            client.table("bot_run_health")
            .select("bot_source,status,fetched_count,staged_count,started_at,finished_at,error_message,"
                    "saved_copy:notes->>saved_copy", count="exact")
            .gte("started_at", since)
            .lt("started_at", until.isoformat())
            .order("started_at", desc=True)
            .order("id", desc=True)
            .range(len(rows), len(rows) + 499)
            .execute()
        )
        page = getattr(res, "data", None) or []
        rows.extend(page)
        total = getattr(res, "count", None)
        if total is not None and len(rows) >= total:
            return rows
        if not page:
            if total is not None and len(rows) < total:
                raise RuntimeError("bot_run_health history ended before the reported count")
            return rows
    raise RuntimeError("bot_run_health history exceeded 100 pages; refusing a partial alert report")


def load_summary(path: Path = SUMMARY_PATH) -> Optional[Dict[str, Any]]:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None


def volume_drop(runs: List[Dict[str, Any]]) -> Optional[str]:
    """The last two completed reads against the 20 before them. Court and
    bankruptcy feeds are nearly empty every weekend, so a read is only low
    when it is also low for its own weekday."""
    done = [(t, r.get("fetched_count") or 0) for r in runs
            if r.get("status") not in FAIL_STATUSES | {"running"} and (t := _parse_ts(r.get("started_at")))]
    latest, before = done[:2], [n for _, n in done[2:22]]
    if len(latest) < 2 or len(before) < 10:
        return None
    normal = statistics.median(before)
    if normal < VOLUME_FLOOR or any(n >= VOLUME_DROP * normal for _, n in latest):
        return None
    for at, n in latest:
        same_day = [m for t, m in done[2:]
                    if min((at - t) % timedelta(days=7), (t - at) % timedelta(days=7)) <= timedelta(hours=14)]
        if len(same_day) >= 2 and n >= VOLUME_DROP * statistics.median(same_day):
            return None
    return f"read {latest[0][1]} then {latest[1][1]} before it; normally about {normal:.0f}"


def build_alerts(
    rows: List[Dict[str, Any]],
    summary: Optional[Dict[str, Any]],
    now: Optional[datetime] = None,
    acknowledged: Optional[Dict[str, str]] = None,
    expected: Optional[Dict[str, Dict[str, int]]] = None,
    parked: Optional[frozenset] = None,
) -> Dict[str, List[str]]:
    """Pure: rows (newest first) + summary -> {heading: [lines]}.
    Acknowledged bots go under "known" only."""
    now = now or datetime.now(timezone.utc)
    ack = ACKNOWLEDGED if acknowledged is None else acknowledged
    exp = EXPECTED_BOTS if expected is None else expected
    if parked is None:
        parked = frozenset() if paid_data_enabled() else PAID_BOTS
    out: Dict[str, List[str]] = defaultdict(list)

    by_bot: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for r in rows:
        by_bot[r.get("bot_source") or "?"].append(r)
    for runs in by_bot.values():
        runs.sort(key=lambda r: _parse_ts(r.get("started_at")) or now, reverse=True)

    # ── runner-level ──
    if summary is None:
        out["runner_incomplete"].append("no summary file: the runner never started or was killed before its first flush")
    else:
        if not summary.get("finished_at"):
            done = len(summary.get("bots") or [])
            planned = len(summary.get("planned") or [])
            last = (summary.get("bots") or [{}])[-1].get("bot") if done else "none"
            out["runner_incomplete"].append(
                f"runner killed before finishing: {done}/{planned} bots ran, last was {last} (job timeout?)"
            )
        for name in summary.get("critical_incomplete") or []:
            st = next((b.get("status") for b in summary.get("bots") or [] if b.get("bot") == name), "not reached")
            out["critical_incomplete"].append(f"{name}: {st}")
        el = summary.get("elapsed_seconds") or 0
        bud = summary.get("budget_seconds") or 0
        if bud and el > bud:
            out["overrun"].append(f"runner took {el / 60:.1f} min against a {bud / 60:.0f} min budget")
        skipped = [b["bot"] for b in summary.get("bots") or [] if b.get("status") == "skipped_budget"]
        if skipped:
            out["skipped_budget"].append(", ".join(skipped))

    # ── per-bot ──
    day_ago = now - timedelta(hours=24)
    for bot, runs in sorted(by_bot.items()):
        latest = runs[0]
        if bot == ALERT_ROW:
            continue
        if bot == WATCH_ROW and now - (_parse_ts(latest.get("started_at")) or now) > WATCH_LIMIT:
            out["watcher"].append("the site's daily check on this pipeline has not run in over two days")
            continue
        if bot in ack:
            out["known"].append(f"{bot}: {latest.get('status')} ({ack[bot]})")
            continue
        if bot in parked:
            out["parked"].append(f"{bot}: paid data off (FALCO_PAID_DATA_ENABLED=1 to run)")
            continue

        recent = [r for r in runs if (_parse_ts(r.get("started_at")) or now) >= day_ago]
        if any(r.get("status") == "timed_out" or "BotTimeout" in (r.get("error_message") or "") for r in recent):
            out["timed_out"].append(bot)

        last_two = [r for r in runs if r.get("status") != "running"][:2]
        layout = bool(last_two and LAYOUT_CHANGED.search(last_two[0].get("error_message") or ""))
        if layout:
            out["layout_changed"].append(f"{bot}: {last_two[0]['error_message'].strip().splitlines()[0][:200]}")
        elif len(last_two) == 2 and all(r.get("status") in FAIL_STATUSES for r in last_two):
            err = (last_two[0].get("error_message") or "").strip().splitlines()
            out["failed_twice"].append(f"{bot}: {err[0][:120] if err else last_two[0].get('status')}")

        for r in runs:
            if r.get("status") != "running":
                break   # a later finished run supersedes an older row left "running" by a killed job
            st = _parse_ts(r.get("started_at"))
            if st and now - st > STUCK_AFTER:
                out["stuck_running"].append(f"{bot}: running since {st.strftime('%m-%d %H:%M')} UTC")
                break

        if last_two and last_two[0].get("saved_copy"):
            out["saved_copy"].append(f"{bot}: {last_two[0]['saved_copy'][:200]}")

        if latest.get("status") == "frozen_source":
            out["frozen_source"].append(bot)

        # A source that stops returning anything usually changed its page
        # (Brock & Scott returned zero rows from 2026-08-31 to 11-05 as
        # zero_yield, which no rule caught).
        # A yearly sale list is empty most of the year; this window cannot judge it.
        seasonal = (exp.get(bot) or {}).get("max_silent_days", 0) > LOOKBACK_DAYS
        finished = [r for r in runs if r.get("status") != "running"][:ZERO_STREAK_RUNS]
        if not seasonal and len(finished) == ZERO_STREAK_RUNS and all(
                r.get("status") == "zero_yield" and not (r.get("fetched_count") or 0) for r in finished):
            out["zero_streak"].append(f"{bot}: fetched nothing in its last {ZERO_STREAK_RUNS} runs (source changed or blocked?)")
        elif drop := volume_drop(runs):
            out["volume_drop"].append(f"{bot}: {drop}")

        cfg = exp.get(bot)
        if cfg:
            limit = timedelta(days=cfg.get("max_silent_days", 14))
            if cfg.get("inventory_only"):
                last_ok = next((_parse_ts(r.get("started_at")) for r in runs if r.get("status") == "ok"), None)
                if last_ok is None or now - last_ok > limit:
                    out["silent"].append(f"{bot}: no successful inventory read within {limit.days}d")
                continue
            last_yield = next(
                (_parse_ts(r.get("started_at")) for r in runs if (r.get("staged_count") or 0) > 0), None
            )
            if last_yield is None and not seasonal:
                out["silent"].append(f"{bot}: nothing staged in {LOOKBACK_DAYS}d (limit {limit.days}d)")
            elif last_yield is not None and now - last_yield > limit:
                out["silent"].append(f"{bot}: last staged {(now - last_yield).days}d ago (limit {limit.days}d)")

    # Expected producers with no rows at all in the window never ran.
    for bot, cfg in exp.items():
        if bot not in by_bot and bot not in ack:
            out["silent"].append(f"{bot}: no runs in {LOOKBACK_DAYS}d")

    return dict(out)


ALERT_HEADINGS = [
    "runner_incomplete", "critical_incomplete", "watcher", "layout_changed", "volume_drop", "saved_copy",
    "overrun", "timed_out",
    "failed_twice", "stuck_running", "frozen_source", "zero_streak", "silent",
    "scorecard",
]
INFO_HEADINGS = ["skipped_budget", "parked", "known", "lead_quality"]
REPAIR_HEADINGS = ("layout_changed", "volume_drop")

# ── lead quality scorecard (public.lead_quality_daily, refreshed 03:30 UTC
#    by pg_cron; see falco-site 20261106_lead_quality_scorecard.sql) ──
SCORECARD_STALE_AFTER = timedelta(hours=36)
READY_DROP_ALERT = 0.25  # launch-ready down 25%+ against a week ago


def scorecard_section(latest: List[Dict[str, Any]], week_ago: List[Dict[str, Any]],
                      now: datetime) -> Dict[str, List[str]]:
    """Pure: two snapshots (rows of lead_quality_daily) -> report lines.
    'lead_quality' is informational; 'scorecard' lines are alerts."""
    out: Dict[str, List[str]] = defaultdict(list)
    if not latest:
        out["scorecard"].append("no lead quality snapshot found (pg_cron job lead-quality-refresh not running?)")
        return dict(out)
    day = max(r["captured_on"] for r in latest)
    try:
        captured = datetime.fromisoformat(str(day)).replace(tzinfo=timezone.utc)
        if now - captured > SCORECARD_STALE_AFTER + timedelta(hours=24):
            out["scorecard"].append(f"lead quality snapshot is from {day} (pg_cron job lead-quality-refresh stopped?)")
    except ValueError:
        pass
    total = sum(r.get("total") or 0 for r in latest)
    ready = sum(r.get("launch_ready") or 0 for r in latest)
    before = sum(r.get("launch_ready") or 0 for r in week_ago) if week_ago else None
    trend = f", {before} a week ago" if before is not None else ""
    out["lead_quality"].append(f"{ready} launch-ready of {total} graded ({day}{trend})")
    if before and ready < before * (1 - READY_DROP_ALERT):
        out["scorecard"].append(f"launch-ready leads fell from {before} to {ready} in a week")
    reasons: Dict[str, int] = defaultdict(int)
    for r in latest:
        for k, v in (r.get("reasons") or {}).items():
            reasons[k] += int(v or 0)
    top = sorted(reasons.items(), key=lambda kv: -kv[1])[:4]
    if top:
        out["lead_quality"].append("top blockers: " + ", ".join(f"{k} {v}" for k, v in top))
    prev = {r["bot_source"]: r.get("launch_ready") or 0 for r in week_ago or []}
    for r in sorted(latest, key=lambda r: -(r.get("launch_ready") or 0))[:8]:
        if not r.get("launch_ready"):
            continue
        delta = ""
        if r["bot_source"] in prev:
            d = (r.get("launch_ready") or 0) - prev[r["bot_source"]]
            delta = f" ({d:+d} wk)"
        out["lead_quality"].append(f"{r['bot_source']}: {r['launch_ready']} ready of {r['total']}{delta}")
    return dict(out)


def load_scorecard() -> tuple:
    client = _supabase()
    if client is None:
        return [], []
    latest_day = (client.table("lead_quality_daily").select("captured_on").order("captured_on", desc=True)
                  .limit(1).execute().data or [])
    if not latest_day:
        return [], []
    day = latest_day[0]["captured_on"]
    latest = client.table("lead_quality_daily").select("*").eq("captured_on", day).execute().data or []
    week = (datetime.fromisoformat(day) - timedelta(days=7)).date().isoformat()
    week_ago = client.table("lead_quality_daily").select("*").eq("captured_on", week).execute().data or []
    return latest, week_ago


def alert_count(alerts: Dict[str, List[str]]) -> int:
    return sum(len(alerts.get(h) or []) for h in ALERT_HEADINGS)


def _key(heading: str, line: str) -> str:
    return f"{heading}: {line.split(':', 1)[0]}"      # counts and dates after the name change daily


def new_alerts(alerts: Dict[str, List[str]], previous: Optional[Dict[str, List[str]]]) -> List[str]:
    """Lines that were not in the last report. Several sources sit in the
    report for weeks; a fresh failure must not be lost among them."""
    seen = {_key(h, x) for h, items in (previous or {}).items() for x in items}
    return [f"{h}: {x}" for h in ALERT_HEADINGS for x in alerts.get(h) or [] if _key(h, x) not in seen]


def load_previous() -> Optional[Dict[str, List[str]]]:
    client = _supabase()
    rows = (client.table("bot_run_health").select("notes").eq("bot_source", ALERT_ROW).eq("status", "ok")
            .order("started_at", desc=True).limit(1).execute().data or []) if client is not None else []
    return ((rows[0].get("notes") or {}).get("alerts") if rows else None)


def record(alerts: Dict[str, List[str]], delivered: bool, now: datetime) -> None:
    """The site reads this row, so an undelivered alert still reaches a person."""
    try:
        client = _supabase()
        if client is None:
            return
        n = alert_count(alerts)
        client.table("bot_run_health").insert({
            "bot_source": ALERT_ROW, "run_id": str(uuid.uuid4()), "started_at": now.isoformat(),
            "finished_at": datetime.now(timezone.utc).isoformat(), "status": "ok" if delivered else "failed",
            "fetched_count": n, "parsed_count": n, "staged_count": 0, "duplicate_count": 0,
            "error_message": None if delivered else "the alert email was not delivered",
            "notes": {"alerts": {h: alerts[h] for h in ALERT_HEADINGS if alerts.get(h)}},
        }).execute()
    except Exception as e:
        print(f"[alert] could not record this report: {type(e).__name__}")


def format_report(alerts: Dict[str, List[str]], summary: Optional[Dict[str, Any]], now: datetime,
                  new: Optional[List[str]] = None) -> str:
    lines = [f"FALCO pipeline report {now.strftime('%Y-%m-%d %H:%M')} UTC", ""]
    n = alert_count(alerts)
    lines.append(f"{n} alert(s)" if n else "no alerts")
    if n and new is not None:
        lines += ["", f"== new since the last report ({len(new)})", *(f"  - {x}" for x in new or ["nothing new"])]
    for h in ALERT_HEADINGS:
        items = alerts.get(h) or []
        if items:
            lines.append("")
            lines.append(f"== {h} ({len(items)})")
            for x in items:
                lines.append(f"  - {x}")
                # The next step for a broken source, said where the operator reads about it (see repair.py).
                if h in REPAIR_HEADINGS and re.fullmatch(r"[a-z0-9_]+", bot := x.split(":", 1)[0]):
                    lines.append(f"    to build a repair case on your own machine: python -m src.bots.repair {bot}")
    for h in INFO_HEADINGS:
        items = alerts.get(h) or []
        if items:
            lines.append("")
            lines.append(f"-- {h}")
            lines.extend(f"  - {x}" for x in items)
    if summary and summary.get("bots"):
        lines.append("")
        lines.append(f"-- this run ({(summary.get('elapsed_seconds') or 0) / 60:.1f} min)")
        for b in summary["bots"]:
            lines.append(f"  {b.get('bot', '?'):30s} {b.get('status', '?'):16s} {b.get('elapsed', 0):7.1f}s  staged={b.get('staged', 0)}")
    return "\n".join(lines)


def refusal_reason(res: Any) -> str:
    """Why Resend refused, in fixed words: its own message can quote an
    email address, and this line goes to a job log."""
    try:
        text = str((res.json() or {}).get("message") or "").lower()
    except Exception:
        text = ""
    if "testing emails" in text:
        return "this Resend account has no verified domain, so it can only email its own address"
    if "not verified" in text:
        return "the falco.llc domain is not verified in the Resend account this key belongs to"
    if "restricted" in text or "not authorized" in text:
        return "this key is limited to another domain or to other actions"
    if "api key is invalid" in text or res.status_code == 401:
        return "the key is not valid"
    return "no known reason given"


def send_email(subject: str, text: str) -> bool:
    key = (os.environ.get("RESEND_API_KEY") or "").strip()
    if not key:
        print("[alert] RESEND_API_KEY not set; not emailing")
        return False
    to = (os.environ.get("FALCO_ALERT_TO") or DEFAULT_ALERT_TO).strip()
    try:
        import requests
        res = requests.post(
            RESEND_URL,
            headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
            json={"from": ALERT_FROM, "to": [to], "subject": subject, "text": text},
            timeout=20,
        )
        print(f"[alert] resend HTTP {res.status_code}{'' if res.ok else ': ' + refusal_reason(res)}")
        return res.ok
    except Exception as e:
        print(f"[alert] resend failed: {type(e).__name__}")
        return False


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="print, never email")
    ap.add_argument("--summary", default=str(SUMMARY_PATH))
    args = ap.parse_args(argv)

    now = datetime.now(timezone.utc)
    summary = load_summary(Path(args.summary))
    try:
        rows = load_rows()
        alerts = build_alerts(rows, summary, now=now)
        try:
            for k, v in scorecard_section(*load_scorecard(), now=now).items():
                alerts.setdefault(k, []).extend(v)
        except Exception as e:
            alerts.setdefault("scorecard", []).append(f"could not read lead_quality_daily: {type(e).__name__}: {str(e)[:150]}")
    except Exception as e:
        # Supabase itself is down or creds are wrong. That IS the alert.
        alerts = {"runner_incomplete": [f"could not read bot_run_health: {type(e).__name__}: {str(e)[:200]}"]}
        if summary is None:
            alerts["runner_incomplete"].append("and no summary file")

    try:
        new = new_alerts(alerts, load_previous())
    except Exception:
        new = new_alerts(alerts, None)
    report = format_report(alerts, summary, now, new)
    print(report)

    n = alert_count(alerts)
    if not args.dry_run:
        delivered = not n or send_email(
            f"FALCO pipeline: {len(new)} new, {n - len(new)} ongoing {now.strftime('%Y-%m-%d')}", report)
        record(alerts, delivered, now)
        if not delivered:
            print("::error::Pipeline alert could not be delivered; check Resend credentials and delivery configuration.")
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
