"""
Morning brief: one short plain-text email a day about the pilot worklist.

    python -m src.bots.morning_brief            # build, email, store today's state
    python -m src.bots.morning_brief --dry-run  # print only: no email, no health row

Built by plain code, no model call. Runs from .github/workflows/brief.yml at
12:30 UTC. Read-only against every lead table; the one write is its own
bot_run_health row, whose notes carry today's compact state (per first-trace
card: id, queue, deadline) so tomorrow's brief can say what changed without a
new table.

The database is a small instance, so one brief is a handful of light reads:

  1  first-trace cards, by the indexed card-route filter, plain columns and
     named JSON paths only (never the whole raw_payload or phone_metadata)
  2  the previous brief's notes (one row of bot_run_health)
  3  the stored reasons of the changed cards it will print, by id (at most
     20 rows, only when something changed)
  4  callbacks due (dialer_lead_workflow), 5 their names (staging, by CRM key)
  6  failed bots in the last 24h, 7 the last finished step of the daily run
  8  latest ranked-list day, 9 its exact row count (one row downloaded)

If the cards cannot be read the brief is a two-line email saying so. Never
fails the job.

Distress type: N/A (report only).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

from ._public_job import public_job
from . import _alert
from ._base import BotBase, _supabase
from ._pilot_review import dedupe_worklist
from ._pretrace_check import REMOVE, TRACE, VERIFY
from ._slim_read import STAGING, full_rows

BOT_NAME = "morning_brief"
WORKLIST = "falco.llc/crm/leads/pilot"
FIRST_TRACE = "first_trace_review"
STATE_VERSION = 1

DEADLINE_DAYS = 14
HEADLINE_DAYS = 7
MAX_DEADLINES = 20
MAX_VERIFY = 10
MAX_CHANGES = 10
MAX_CALLBACKS = 15
MAX_FAILED_NAMES = 8
CALLBACK_READ_LIMIT = 100
REASON_CHARS = 240

# The daily runner's last step (src.bots._run_new, end of the list; critical,
# so it runs even when the budget gate skips others). Its newest finished row
# marks the end of the last full run. Update if the runner's tail changes.
LAST_STEP = "pretrace_check"
FAIL_STATUSES = ["failed", "crashed", "timed_out"]

CARD_COLUMNS = (
    "id,owner_name_records,property_address,"
    "lane:raw_payload->pilot_review->>lane,"
    "owner_group_key:raw_payload->pilot_review->>owner_group_key,"
    "property_key:raw_payload->pilot_review->>property_key,"
    "decider:raw_payload->pilot_review->decider->>name,"
    "asset_address:raw_payload->pilot_review->asset->>address,"
    "card_deadline:raw_payload->pilot_review->economics->>deadline,"
    "queue:raw_payload->pretrace_check->>queue,"
    "fact_to_verify:raw_payload->pretrace_check->>fact_to_verify,"
    "check_deadline:raw_payload->pretrace_check->>deadline,"
    "codes:raw_payload->pretrace_check->codes,"
    "check_version:raw_payload->pretrace_check->>version,"
    "checked_on:raw_payload->pretrace_check->>checked_on,"
    "recheck_on:raw_payload->pretrace_check->>recheck_on,"
    "context_generation:raw_payload->pretrace_check->context_generation"
)
# The stored one-sentence reasons are long, so they are read by id for the
# few changed cards the brief will print, not for every card.
DETAIL_COLUMNS = (
    "id,owner_name_records,property_address,"
    "route:raw_payload->pilot_review->>route,"
    "route_reason:raw_payload->pilot_review->>route_reason,"
    "check_reason:raw_payload->pretrace_check->>reason,"
    "decider:raw_payload->pilot_review->decider->>name,"
    "asset_address:raw_payload->pilot_review->asset->>address"
)

LANE_WORDS = {"pre_foreclosure": "foreclosure sale", "tax": "delinquent tax sale", "cre": "commercial property",
              "probate": "probate", "land": "land"}
ACTION_WORDS = {"call": "call", "text": "text", "wait_callback": "wait for callback",
                "hand_to_auction": "hand to auction company", "drop": "drop", "none": "no action set"}
ROUTE_WORDS = {"professional_relationship": "Now a matter for the attorney or trustee, not the owner",
               "research_hold": "Moved back to research", "removed": "Removed"}
_Q_SHORT = {TRACE: "t", VERIFY: "v", REMOVE: "r"}


# ── time in Central, without tzdata ─────────────────────────────────────────

def _nth_sunday(year: int, month: int, n: int) -> date:
    first = date(year, month, 1)
    return first + timedelta(days=(6 - first.weekday()) % 7 + 7 * (n - 1))


def central(when: datetime) -> datetime:
    """A UTC time as US Central wall-clock time (naive). Daylight time runs
    from the second Sunday of March to the first Sunday of November."""
    utc = when.astimezone(timezone.utc).replace(tzinfo=None)
    start = datetime.combine(_nth_sunday(utc.year, 3, 2), datetime.min.time()) + timedelta(hours=8)
    end = datetime.combine(_nth_sunday(utc.year, 11, 1), datetime.min.time()) + timedelta(hours=7)
    return utc - timedelta(hours=5 if start <= utc < end else 6)


def _end_of_central_day_utc(now: datetime) -> datetime:
    local = central(now)
    offset = now.astimezone(timezone.utc).replace(tzinfo=None) - local
    midnight = datetime.combine(local.date() + timedelta(days=1), datetime.min.time())
    return (midnight + offset).replace(tzinfo=timezone.utc)


def day_text(d: Any) -> str:
    """'Tue Dec 1' from a date or an ISO date string."""
    if isinstance(d, str):
        d = date.fromisoformat(d[:10])
    return f"{d:%a %b} {d.day}"


def _time_text(local: datetime) -> str:
    return f"{day_text(local.date())} {local.hour % 12 or 12}:{local:%M} {'am' if local.hour < 12 else 'pm'}"


def _iso_day(v: Any) -> Optional[str]:
    try:
        return date.fromisoformat(str(v)[:10]).isoformat()
    except (TypeError, ValueError):
        return None


def _plural(n: int, one: str, many: Optional[str] = None) -> str:
    return f"{n:,} {one if n == 1 else (many or one + 's')}"


# ── a counting wrapper, so every brief can say what it cost ─────────────────

class Meter:
    """Wraps the database client: counts executed requests and the size of
    what came back."""

    def __init__(self, client):
        self._client = client
        self.queries = 0
        self.bytes = 0
        self.by_table: Dict[str, int] = {}

    def table(self, name: str):
        return _Metered(self, self._client.table(name), name)


class _Metered:
    def __init__(self, meter: Meter, inner: Any, table: str):
        self._meter, self._inner, self._table = meter, inner, table

    def execute(self):
        res = self._inner.execute()
        self._meter.queries += 1
        try:
            size = len(json.dumps(getattr(res, "data", None), default=str))
            self._meter.bytes += size
            self._meter.by_table[self._table] = self._meter.by_table.get(self._table, 0) + size
        except Exception:
            pass
        return res

    def __getattr__(self, name: str):
        attr = getattr(self._inner, name)
        if not callable(attr):
            return _Metered(self._meter, attr, self._table)

        def call(*args, **kwargs):
            return _Metered(self._meter, attr(*args, **kwargs), self._table)
        return call


# ── reads ───────────────────────────────────────────────────────────────────

def read_cards(client, now: Optional[datetime] = None) -> List[Dict[str, Any]]:
    """Every first-trace card, light columns only, by the indexed route filter."""
    def generation():
        try:
            state = client.table("pretrace_context_state").select("generation").eq("singleton", True).limit(1).execute().data or []
            value = state[0].get("generation") if state else None
            return value if type(value) is int else None
        except Exception:
            return None

    before = generation()
    rows: List[Dict[str, Any]] = []
    start = 0
    while True:
        page = (client.table(STAGING).select(CARD_COLUMNS)
                .eq("raw_payload->pilot_review->>route", FIRST_TRACE)
                .order("id").range(start, start + 199).execute().data) or []
        rows.extend(page)
        if len(page) < 200:
            break
        start += 200
    after = generation()
    today = (now or datetime.now(timezone.utc)).astimezone(timezone.utc).date()
    for row in rows:
        try:
            fresh = (before is not None and before == after
                     and type(row.get("context_generation")) is int
                     and row.get("context_generation") == after
                     and row.get("check_version") == "pretrace-check-2"
                     and date.fromisoformat(row.get("checked_on") or "") <= today
                     < date.fromisoformat(row.get("recheck_on") or ""))
        except (ValueError, TypeError):
            fresh = False
        if not fresh:
            row.update(queue=VERIFY, check_stale=True,
                       fact_to_verify="Rerun the final check; its evidence or CRM hold snapshot is no longer current.")
    return rows


def read_previous(client) -> Optional[Dict[str, Any]]:
    """The last successful brief's stored state, or None."""
    rows = (client.table("bot_run_health").select("notes,started_at")
            .eq("bot_source", BOT_NAME).eq("status", "ok")
            .order("started_at", desc=True).limit(1).execute().data) or []
    notes = rows[0].get("notes") if rows else None
    if isinstance(notes, str):
        try:
            notes = json.loads(notes)
        except ValueError:
            notes = None
    if not isinstance(notes, dict) or not isinstance(notes.get("cards"), dict):
        return None
    return notes


def read_callbacks(client, now: datetime) -> List[Dict[str, Any]]:
    """Open CRM workflow rows whose next action is due today or earlier, with
    the owner and address of each."""
    due = (client.table("dialer_lead_workflow").select("listing_slug,status,next_action,next_action_at")
           .lte("next_action_at", _end_of_central_day_utc(now).isoformat())
           .neq("status", "closed_lost").neq("status", "closed_won")
           .order("next_action_at").limit(CALLBACK_READ_LIMIT).execute().data) or []
    slugs = [d["listing_slug"] for d in due if d.get("listing_slug")][:MAX_CALLBACKS]
    names: Dict[str, Dict[str, Any]] = {}
    if slugs:
        found = (client.table(STAGING).select("pipeline_lead_key,owner_name_records,full_name,property_address")
                 .in_("pipeline_lead_key", slugs).execute().data) or []
        names = {r["pipeline_lead_key"]: r for r in found}
    return [{**d, **{k: v for k, v in names.get(d.get("listing_slug"), {}).items() if k != "pipeline_lead_key"}} for d in due]


def read_pipeline(client, now: datetime) -> Dict[str, Any]:
    since = (now - timedelta(hours=24)).isoformat()
    failed = (client.table("bot_run_health").select("bot_source,status")
              .in_("status", FAIL_STATUSES).gte("started_at", since)
              .order("started_at", desc=True).limit(200).execute().data) or []
    last = (client.table("bot_run_health").select("status,started_at,finished_at")
            .eq("bot_source", LAST_STEP).order("started_at", desc=True).limit(1).execute().data) or []
    day = (client.table("lead_opportunities").select("captured_on")
           .order("captured_on", desc=True).limit(1).execute().data) or []
    ranked = None
    if day:
        # An exact row count for that day. rank is not a count: some rows
        # are numbered in their own range. One row comes back, not the list.
        res = (client.table("lead_opportunities").select("captured_on", count="exact")
               .eq("captured_on", day[0]["captured_on"]).limit(1).execute())
        count = getattr(res, "count", None)
        ranked = {"day": day[0]["captured_on"], "count": count}
    return {"failed": failed, "last": last[0] if last else None, "ranked": ranked}


# ── pure: rows -> brief ─────────────────────────────────────────────────────

def _deadline(row: Dict[str, Any]) -> Optional[str]:
    return _iso_day(row.get("check_deadline")) or _iso_day(row.get("card_deadline"))


def _owner(row: Dict[str, Any]) -> str:
    return str(row.get("decider") or row.get("owner_name_records") or "").strip() or "Owner not named"


def _address(row: Dict[str, Any]) -> str:
    """Street and city: the stored address without the state and ZIP."""
    text = str(row.get("property_address") or row.get("asset_address") or "").strip()
    if not text:
        return "no street address"
    parts = [p.strip() for p in text.split(",") if p.strip()]
    while len(parts) > 1 and (parts[-1].upper() in ("TN", "TENNESSEE", "USA") or parts[-1].upper().startswith("TN ")
                              or parts[-1].replace("-", "").isdigit()):
        parts.pop()
    return ", ".join(parts)


def _who(row: Dict[str, Any]) -> str:
    return f"{_owner(row)}, {_address(row)}"


def _sentence(text: Any) -> str:
    text = " ".join(str(text or "").split())
    if len(text) > REASON_CHARS:
        text = text[:REASON_CHARS].rsplit(" ", 1)[0].rstrip(",;:") + "..."
    return text


def queue_words(row: Dict[str, Any]) -> str:
    q = row.get("queue")
    if q == TRACE:
        return "worth tracing now"
    if q == VERIFY:
        return "verify one fact first"
    if q == REMOVE:
        codes = row.get("codes") or []
        if "runway_too_short" in codes:
            return "too close to sale"
        if "deadline_passed" in codes:
            return "date has passed"
        return "removed from pursuit"
    return "not checked yet"


def state_of(cards: List[Dict[str, Any]], today: date) -> Dict[str, Any]:
    """What the next brief compares against: id -> [queue letter, deadline]."""
    return {"brief": STATE_VERSION, "day": today.isoformat(),
            "cards": {str(c["id"]): [_Q_SHORT.get(c.get("queue"), ""), _deadline(c) or ""] for c in cards}}


_CAUTION = {REMOVE: 3, VERIFY: 2, TRACE: 1}


def one_per_property(cards: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Two staged records of the same property and date print once, with the
    more cautious queue."""
    best: Dict[Any, Dict[str, Any]] = {}
    for c in cards:
        key = (c.get("property_key") or str(c["id"]), _deadline(c))
        if key not in best or _CAUTION.get(c.get("queue"), 0) > _CAUTION.get(best[key].get("queue"), 0):
            best[key] = c
    return [c for c in cards if best[(c.get("property_key") or str(c["id"]), _deadline(c))] is c]


def find_changes(cards: List[Dict[str, Any]], previous: Optional[Dict[str, Any]]) -> Optional[Dict[str, List[Any]]]:
    """What differs from the last brief's stored state, or None when there is
    nothing to compare with. new and dropped are cards still on the list;
    left are ids that were worth tracing and are off the first-trace list."""
    if not previous:
        return None
    before: Dict[str, List[str]] = previous["cards"]
    new, dropped, moved = [], [], []
    for c in sorted(cards, key=lambda c: (_deadline(c) or "9999", str(c["id"]))):
        was = before.get(str(c["id"]))
        was_trace = bool(was) and was[0] == "t"
        if c.get("queue") == TRACE and not was_trace:
            new.append(c)
        elif was_trace and c.get("queue") != TRACE:
            dropped.append(c)
        old, cur = (was[1] if was and len(was) > 1 else ""), _deadline(c)
        if old and cur and old != cur:
            moved.append((c, old, cur))
    now = {str(c["id"]) for c in cards}
    left = sorted(i for i, v in before.items() if v and v[0] == "t" and i not in now)
    return {"new": new, "dropped": dropped, "left": left, "moved": moved}


def detail_ids(changes: Optional[Dict[str, List[Any]]]) -> List[str]:
    """Ids whose stored reasons the brief will print: only the lines shown."""
    if not changes:
        return []
    dropped = [str(c["id"]) for c in changes["dropped"]] + changes["left"]
    return sorted({str(c["id"]) for c in changes["new"][:MAX_CHANGES]} | set(dropped[:MAX_CHANGES]))


def change_lines(changes: Dict[str, List[Any]], detail: Dict[str, Dict[str, Any]]) -> Dict[str, List[str]]:
    def reason(rid: Any, *keys: str) -> str:
        row = detail.get(str(rid)) or {}
        return _sentence(next((row[k] for k in keys if row.get(k)), ""))

    new = [f"{_who(c)}. {reason(c['id'], 'route_reason', 'check_reason')}".rstrip() for c in changes["new"]]
    dropped = [f"{_who(c)}. Now {queue_words(c)}. {reason(c['id'], 'check_reason')}".rstrip() for c in changes["dropped"]]
    for rid in changes["left"]:
        row = detail.get(rid)
        if row is None:     # deleted, or past the printed cap where nothing was looked up
            dropped.append("A record that is no longer in the database.")
            continue
        why = ROUTE_WORDS.get(row.get("route"), "No longer on the list")
        dropped.append(f"{_who(row)}. {why}. {_sentence(row.get('route_reason'))}".rstrip())
    moved = [f"{_who(c)}: {'postponed' if cur > old else 'moved up'} from {day_text(old)} to {day_text(cur)}"
             for c, old, cur in changes["moved"]]
    return {"new": new, "dropped": dropped, "moved": moved}


def owners_worth_tracing(cards: List[Dict[str, Any]]) -> int:
    """Owner groups among the trace-now cards, grouped exactly as the CRM
    worklist groups them: the card's stored owner key, and two cards are one
    group when their keys share a person or entity in the same county (the
    site's dedupeWorklist is the same rule on the same stored keys)."""
    minis = [{"route": FIRST_TRACE, "lane": c.get("lane") or "?", "owner_group_key": c.get("owner_group_key"),
              "property_key": c.get("property_key")} for c in cards if c.get("queue") == TRACE]
    return len(dedupe_worklist(minis))


def _capped(lines: List[str], cap: int) -> List[str]:
    out = [f"- {x}" for x in lines[:cap]]
    if len(lines) > cap:
        out.append(f"and {len(lines) - cap} more")
    return out


def _days_left_text(n: int) -> str:
    return "today" if n == 0 else "1 day left" if n == 1 else f"{n} days left"


def build_brief(cards: List[Dict[str, Any]], previous: Optional[Dict[str, Any]], detail: Optional[Dict[str, Dict[str, Any]]],
                callbacks: Optional[List[Dict[str, Any]]], pipeline: Optional[Dict[str, Any]], now: datetime) -> Tuple[str, str]:
    """(subject, text). callbacks or pipeline None means that read failed."""
    local = central(now)
    today = local.date()

    dated = []
    for c in one_per_property(cards):
        d = _deadline(c)
        if d:
            n = (date.fromisoformat(d) - today).days
            if 0 <= n <= DEADLINE_DAYS:
                dated.append((n, d, c))
    dated.sort(key=lambda t: (t[0], _owner(t[2]), str(t[2]["id"])))
    week = sum(1 for n, _, _ in dated if n <= HEADLINE_DAYS)
    owners = owners_worth_tracing(cards)
    n_calls = len(callbacks or [])
    calls_text = f"{n_calls} or more" if n_calls >= CALLBACK_READ_LIMIT else str(n_calls)

    lines = [f"FALCO brief {day_text(today)}", ""]
    lines.append(f"{_plural(owners, 'owner')} worth tracing now. {_plural(week, 'deadline')} in the next {HEADLINE_DAYS} days. "
                 f"{calls_text} callback{'' if n_calls == 1 else 's'} due today.")

    if callbacks is None:
        lines += ["", "CALL BACK TODAY", "Could not read the callback list today."]
    elif callbacks:
        lines += ["", "CALL BACK TODAY"]
        items = []
        for cb in callbacks:
            who = ", ".join(x for x in [str(cb.get("owner_name_records") or cb.get("full_name") or "").strip(),
                                        _address(cb) if cb.get("property_address") else ""] if x) or "Lead not found by its CRM key"
            action = ACTION_WORDS.get(cb.get("next_action"), str(cb.get("next_action") or "no action set").replace("_", " "))
            try:
                at = datetime.fromisoformat(str(cb.get("next_action_at")).replace("Z", "+00:00"))
                at = at if at.tzinfo else at.replace(tzinfo=timezone.utc)
                late = (today - central(at).date()).days
            except ValueError:
                late = 0
            items.append(f"{who}: {action} ({'due today' if late <= 0 else _plural(late, 'day') + ' overdue'})")
        lines += _capped(items, MAX_CALLBACKS)

    lines += ["", "CHANGED SINCE YESTERDAY"]
    found = find_changes(cards, previous)
    changes = change_lines(found, detail or {}) if found is not None else None
    if changes is None:
        lines.append("First brief, nothing to compare.")
    else:
        prev_day = _iso_day(previous.get("day"))
        if prev_day and prev_day != (today - timedelta(days=1)).isoformat() and prev_day != today.isoformat():
            lines.append(f"Compared with the last brief, {day_text(prev_day)}.")
        if not any(changes.values()):
            lines.append("No changes.")
        for key, title in (("new", "Now worth tracing:"), ("dropped", "No longer worth tracing:"), ("moved", "Sale dates moved:")):
            if changes[key]:
                lines.append(title)
                lines += _capped(changes[key], MAX_CHANGES)

    if dated:
        lines += ["", f"DEADLINES IN THE NEXT {DEADLINE_DAYS} DAYS"]
        lines += _capped([f"{day_text(d)}, {_days_left_text(n)}: {_who(c)}. "
                          f"{LANE_WORDS.get(c.get('lane'), str(c.get('lane') or 'lane not set')).capitalize()}. "
                          f"{queue_words(c).capitalize()}." for n, d, c in dated], MAX_DEADLINES)

    verify = sorted((c for c in one_per_property(cards) if c.get("queue") == VERIFY and c.get("fact_to_verify")),
                    key=lambda c: (_deadline(c) or "9999", _owner(c), str(c["id"])))
    if verify:
        lines += ["", "VERIFY ONE FACT FIRST"]
        lines += _capped([f"{_who(c)}: {_sentence(c['fact_to_verify'])}" for c in verify], MAX_VERIFY)

    lines += ["", "PIPELINE"]
    if pipeline is None:
        lines.append("Could not read the pipeline status today.")
    else:
        last = pipeline.get("last")
        if not last:
            lines.append("Last run: no record found.")
        else:
            stamp = _alert._parse_ts(last.get("finished_at") or last.get("started_at"))
            when = _time_text(central(stamp)) + " Central" if stamp else "time not recorded"
            status = str(last.get("status") or "unknown").replace("_", " ")
            lines.append(f"Last run: {'still running, started' if not last.get('finished_at') else 'finished'} {when}"
                         + ("" if not last.get("finished_at") else f", final step {status}") + ".")
        names = list(dict.fromkeys(str(r.get("bot_source") or "?") for r in pipeline.get("failed") or []))
        if names:
            shown = ", ".join(names[:MAX_FAILED_NAMES]) + (f" and {len(names) - MAX_FAILED_NAMES} more" if len(names) > MAX_FAILED_NAMES else "")
            lines.append(f"{_plural(len(names), 'bot')} failed or timed out in the last 24 hours: {shown}")
        else:
            lines.append("No bots failed or timed out in the last 24 hours.")
        ranked = pipeline.get("ranked")
        if not ranked:
            lines.append("Ranked list: no snapshot found")
        elif ranked.get("count") is None:
            lines.append("Ranked list: count not available")
        else:
            lines.append(f"Ranked list: {ranked['count']:,} leads")

    lines += ["", f"Worklist: {WORKLIST}"]
    subject = (f"FALCO brief {day_text(today)}: {_plural(week, 'deadline')} this week, "
               f"{calls_text} callback{'' if n_calls == 1 else 's'} today")
    return clean(subject), clean("\n".join(lines))


def clean(text: str) -> str:
    """No em or en dashes in anything sent, whatever a stored reason contains."""
    return text.replace(" — ", ", ").replace("—", ", ").replace("–", "-")


def fallback(reason: str, now: datetime) -> Tuple[str, str]:
    day = day_text(central(now).date())
    return (f"FALCO brief {day}: could not be built",
            clean(f"The morning brief for {day} could not be built.\nReason: {' '.join(str(reason).split())[:300]}"))


# ── the bot ─────────────────────────────────────────────────────────────────

class MorningBriefBot(BotBase):
    name = BOT_NAME
    description = "Daily plain-text brief of the pilot worklist (email; state kept in bot_run_health notes)"

    def scrape(self) -> List[Any]:
        return []

    def compose(self, client, now: datetime) -> Dict[str, Any]:
        """Read and build. Raises only when the cards themselves cannot be read."""
        cards = read_cards(client, now)
        try:
            previous = read_previous(client)
        except Exception as exc:
            self.logger.warning("previous brief state unreadable (%s)", type(exc).__name__)
            previous = None
        detail: Dict[str, Dict[str, Any]] = {}
        wanted = detail_ids(find_changes(cards, previous))
        if wanted:
            try:
                detail = {str(k): v for k, v in full_rows(client, STAGING, DETAIL_COLUMNS, wanted).items()}
            except Exception as exc:
                self.logger.warning("reasons for the changed cards unreadable (%s)", type(exc).__name__)
        for card in cards:
            if card.get("check_stale"):
                detail.setdefault(str(card["id"]), {})["check_reason"] = card["fact_to_verify"]
        callbacks: Optional[List[Dict[str, Any]]]
        pipeline: Optional[Dict[str, Any]]
        try:
            callbacks = read_callbacks(client, now)
        except Exception as exc:
            self.logger.warning("callbacks unreadable (%s)", type(exc).__name__)
            callbacks = None
        try:
            pipeline = read_pipeline(client, now)
        except Exception as exc:
            self.logger.warning("pipeline status unreadable (%s)", type(exc).__name__)
            pipeline = None
        subject, text = build_brief(cards, previous, detail, callbacks, pipeline, now)
        return {"subject": subject, "text": text, "state": state_of(cards, central(now).date()), "cards": len(cards)}

    def run(self, dry_run: bool = False, now: Optional[datetime] = None) -> Dict[str, Any]:
        now = now or datetime.now(timezone.utc)
        counts = dict(fetched_count=0, parsed_count=0, staged_count=0, duplicate_count=0)
        raw = _supabase()
        meter = Meter(raw) if raw is not None else None
        built, error = None, None
        try:
            if meter is None:
                raise RuntimeError("no database credentials")
            built = self.compose(meter, now)
            subject, text = built["subject"], built["text"]
        except Exception as exc:
            error = f"{type(exc).__name__}: {str(exc)[:300]}"
            subject, text = fallback(f"the database could not be read ({error})", now)

        if public_job():
            print("[brief] built; the text is left out because this log is not private")
        else:
            print(subject)
            print()
            print(text)
        if meter is not None:
            print(f"[brief] {meter.queries} database reads, about {meter.bytes:,} bytes "
                  f"({', '.join(f'{k} {v:,}' for k, v in sorted(meter.by_table.items()))})", file=sys.stderr)
        if dry_run:
            return {"name": self.name, "status": "dry_run", "sent": False, "error": error}

        sent = _alert.send_email(subject, text)
        # Today's state is stored only once the email went out, so a change is
        # never dropped from the next brief without having been reported.
        if built is not None and sent:
            self._report_health(status="ok", started_at=now, finished_at=datetime.now(timezone.utc),
                                **{**counts, "fetched_count": built["cards"], "parsed_count": built["cards"]},
                                notes=built["state"])
        elif (os.environ.get("RESEND_API_KEY") or "").strip():     # no key: printed only, nothing stored
            self._report_health(status="failed", started_at=now, finished_at=datetime.now(timezone.utc), **counts,
                                error_message=error or "brief built but the email was not sent")
        return {"name": self.name, "status": "ok" if built is not None and sent else "failed" if error else "not_sent",
                "sent": sent, "error": error}


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description="FALCO morning brief")
    ap.add_argument("--dry-run", action="store_true", help="print the email; send nothing, store nothing")
    args = ap.parse_args(argv)
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass
    try:
        result = MorningBriefBot().run(dry_run=args.dry_run)
    except Exception as exc:
        print(f"[brief] failed: {type(exc).__name__}", file=sys.stderr)
        return 1
    if args.dry_run:
        return 1 if result.get("error") else 0
    if result.get("status") != "ok" or not result.get("sent"):
        print("::error::Morning brief was not built and delivered successfully.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
