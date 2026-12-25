"""Stopwatch on every source: how many days from the public event to staging.

The business depends on reaching a house early, and nothing showed how much
of the head start each source loses before a lead is even staged. This
module answers that from the rows a bot already holds when it stages them:
no database read, no new column.

EVENT_DATES is the whole map: source -> where its public event date sits in
raw_payload, and what that date means. A source that records no trustworthy
event date maps to None and reads "no event date recorded". A sale date is
never an event date (it is in the future and says nothing about when the
record became public), and neither is the day we read a list.

Days are calendar days in Central time. A date printed without a clock time
is taken as that calendar day; a timestamp is converted to Central first.

Pure functions only. The database side is source_timing_bot.
"""

from __future__ import annotations

import math
import re
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Optional, Tuple

from dateutil.tz import gettz

CENTRAL = gettz("America/Chicago")

# Fewer measured rows than this and the site says "too few to say".
MIN_SAMPLE = 5
# Lags past a year share one bucket: the answer is "over a year" either way,
# and it keeps a run's note small when a source backfills old records.
LAG_CAP = 366
WINDOW_DAYS = 30
EARLIEST_EVENT = date(2000, 1, 1)

# source -> (what the date means, raw_payload paths tried in order), or None.
# Paths are dotted keys into raw_payload. Only fields the bots write today.
EVENT_DATES: Dict[str, Optional[Tuple[str, Tuple[str, ...]]]] = {
    # Foreclosure notices in newspapers
    "memphis_daily_news": ("notice first printed", ("structured.date_of_first_public_notice",)),
    "hamilton_county_herald": ("notice first printed, or the issue read", ("first_publication_date", "publication_date")),
    "nashville_ledger": ("notice printed (issue read)", ("publication_date",)),
    "main_street_media": ("notice printed (issue read)", ("publication_date",)),
    "court_notices": ("notice printed (issue read)", ("publication_date",)),
    "hardeman_tax_notice": ("notice printed (issue read)", ("publication_date",)),
    "tn_public_notice": ("notice printed (issue read)", ("publication_date",)),
    "tn_lis_pendens": ("notice printed (issue read)", ("publication_date",)),
    "tn_boat_notice": ("notice printed (issue read)", ("publication_date",)),
    # Trustee firm sale lists: the list prints the sale date and nothing
    # about when the file was opened or first listed.
    "brock_scott_trustee": None,
    "mackie_wolf_trustee": None,   # report_date is the weekly report, not the first listing
    "rubin_lublin_trustee": None,
    # Register of Deeds
    "shelby_substitute_trustee": ("recorded at the Register of Deeds", ("recorded",)),
    "mtn_lis_pendens_rod": ("recorded at the Register of Deeds", ("extracted.filing_date",)),
    # Courts
    "bankruptcy_events": ("posted on the court docket", ("event_seen", "date_filed")),
    "court_rss": ("posted on the court docket", ("first_seen",)),
    "fl_hillsborough_clerk": ("case filed with the clerk", ("filed",)),
    "fl_pinellas_clerk": ("case filed with the clerk", ("filed",)),
    # Code cases and permits
    "nashville_codes": ("complaint received by Codes", ("nashville_codes.Date_Received",)),
    "memphis_codes": ("reported to the city", ("memphis_311.REPORTED_DATE",)),
    "chattanooga_codes": ("case entered by the city", ("chattanooga_codes.date_entered",)),
    "johnson_city_bdsr": ("case opened by the city", ("johnson_city_bdsr.opened_on",)),
    "mtn_cities_codes": ("reported to the city", ("mt_juliet_issue_review.reported_on",)),
    "fl_code_enforcement": ("case opened by the city", ("opened",)),
    "davidson_demolition": ("permit issued", ("davidson_demolition_permit.Date_Issued",)),
    "knoxville_poh": None,          # the agenda prints the hearing, not when the case opened
    # Other
    "warn_notices": ("posted by the state", ("warn.posted",)),
    "fl_sunbiz": ("filed with the state", ("filed",)),
    # Standing lists and derived signals: a row has no day it became public.
    "davidson_tax_sale": None, "montgomery_tax_sale": None, "shelby_tax_sale": None,
    "tn_tax_delinquent": None, "hamilton_tax_delinquent": None,
    "hud_reo": None, "shelby_receiver_roster": None,
    "church_closure": None, "stalled_build": None, "land_lane": None,
}

# County Register listings loaded from records request replies
# (davidson_register_index and the rest): same field on every one.
SUFFIX_RULES: Tuple[Tuple[str, Tuple[str, Tuple[str, ...]]], ...] = (
    ("_register_index", ("recorded at the Register of Deeds", ("recorded",))),
)


def rule_for(source: str) -> Optional[Tuple[str, Tuple[str, ...]]]:
    """The event date rule for a source; None when it records none. A source
    this map has never heard of also gets None: unknown is not a guess."""
    if source in EVENT_DATES:
        return EVENT_DATES[source]
    for suffix, rule in SUFFIX_RULES:
        if source.endswith(suffix):
            return rule
    return None


_TEXT_FORMATS = ("%m/%d/%Y", "%m/%d/%y", "%B %d, %Y", "%b %d, %Y")


def event_day(value: Any) -> Optional[date]:
    """A Central calendar day from whatever a bot stored, or None when it
    cannot be read as one. Never raises."""
    try:
        if isinstance(value, bool) or value is None:
            return None
        if isinstance(value, (int, float)):
            # Epoch milliseconds from the city open data services. A date-only
            # field arrives as midnight UTC: that is the calendar day itself,
            # and shifting it to Central would move it to the day before.
            if not 946684800000 <= value < 4102444800000:
                return None
            moment = datetime.fromtimestamp(value / 1000, tz=timezone.utc)
            if (moment.hour, moment.minute, moment.second) == (0, 0, 0):
                return moment.date()
            return moment.astimezone(CENTRAL).date()
        if not isinstance(value, str):
            return None
        text = value.strip()
        if not text:
            return None
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
            return date.fromisoformat(text)
        if re.match(r"\d{4}-\d{2}-\d{2}[T ]", text):
            moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
            # No offset means the source printed a local date and time.
            return moment.astimezone(CENTRAL).date() if moment.tzinfo else moment.date()
        text = re.sub(r"\bSept\b", "Sep", text.replace(".", ""))
        for fmt in _TEXT_FORMATS:
            try:
                return datetime.strptime(text, fmt).date()
            except ValueError:
                continue
    except (ValueError, OverflowError, OSError):
        return None
    return None


def central_day(moment: datetime) -> date:
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(CENTRAL).date()


def _dig(raw: Any, path: str) -> Any:
    for key in path.split("."):
        if not isinstance(raw, dict):
            return None
        raw = raw.get(key)
    return raw


def lag_days(source: str, raw_payload: Any, staged_on: date) -> Tuple[str, Optional[int]]:
    """("ok", days) | ("none", None) no event date | ("bad", None) a value
    that is not a date | ("after", None) an event dated after staging."""
    rule = rule_for(source)
    if rule is None:
        return ("none", None)
    unreadable = False
    for path in rule[1]:
        value = _dig(raw_payload, path)
        if value in (None, ""):
            continue
        day = event_day(value)
        if day is None or day < EARLIEST_EVENT:
            unreadable = True
            continue
        if day > staged_on + timedelta(days=1):
            # A record cannot be staged before it exists. The field holds
            # something else (a hearing, a typo): leave it out of the figures.
            return ("after", None)
        if day > staged_on:
            # One day ahead is a UTC date read on a Central evening: same day.
            return ("ok", 0)
        return ("ok", (staged_on - day).days)
    return ("bad" if unreadable else "none", None)


def _blank() -> Dict[str, Any]:
    return {"n": 0, "none": 0, "bad": 0, "after": 0, "lags": {}}


def measure(leads: Iterable[Any], staged_at: datetime) -> Dict[str, Dict[str, Any]]:
    """Per source counts for rows staged just now. `leads` are LeadPayload-like
    (bot_source, raw_payload). Counts and day buckets only: nothing here can
    name a person or a property."""
    staged_on = central_day(staged_at)
    out: Dict[str, Dict[str, Any]] = {}
    for lead in leads:
        source = getattr(lead, "bot_source", None)
        if not source:
            continue
        entry = out.setdefault(source, _blank())
        kind, days = lag_days(source, getattr(lead, "raw_payload", None), staged_on)
        if kind == "ok":
            entry["n"] += 1
            bucket = str(min(days, LAG_CAP))
            entry["lags"][bucket] = entry["lags"].get(bucket, 0) + 1
        else:
            entry[kind] += 1
    return out


def _count(value: Any) -> int:
    return value if isinstance(value, int) and not isinstance(value, bool) and value > 0 else 0


def clean_lags(lags: Any) -> Dict[str, int]:
    """Day buckets from a stored note, dropping anything malformed."""
    out: Dict[str, int] = {}
    if not isinstance(lags, dict):
        return out
    for key, n in lags.items():
        if isinstance(key, str) and key.isdigit() and _count(n):
            bucket = str(min(int(key), LAG_CAP))
            out[bucket] = out.get(bucket, 0) + n
    return out


def merge(into: Dict[str, Dict[str, Any]], more: Any) -> Dict[str, Dict[str, Any]]:
    """Add one run's note to a running total. Whole-day buckets add exactly,
    so the 30 day median is the true one, not a median of medians."""
    if not isinstance(more, dict):
        return into
    for source, entry in more.items():
        if not isinstance(source, str) or not isinstance(entry, dict):
            continue
        lags = clean_lags(entry.get("lags"))
        total = into.setdefault(source, _blank())
        total["n"] += sum(lags.values())      # the buckets are the truth; a stale "n" is not
        for kind in ("none", "bad", "after"):
            total[kind] += _count(entry.get(kind))
        for bucket, n in lags.items():
            total["lags"][bucket] = total["lags"].get(bucket, 0) + n
    return into


def percentile(lags: Dict[str, int], fraction: float) -> Optional[int]:
    """Nearest-rank percentile in whole days: the smallest day count that at
    least `fraction` of the rows reached us within."""
    total = sum(lags.values())
    if total <= 0:
        return None
    need = max(1, math.ceil(fraction * total))
    seen = 0
    for days in sorted(int(k) for k in lags):
        seen += lags[str(days)]
        if seen >= need:
            return days
    return None


def summarize(staged: Dict[str, Dict[str, Any]], ranked: Dict[str, Dict[str, int]],
              window_to: date, days: int = WINDOW_DAYS) -> Dict[str, Any]:
    """The table the CRM health page shows. `staged` is the merged run notes,
    `ranked` is source -> day buckets from staged to the ranked list."""
    sources: Dict[str, Dict[str, Any]] = {}
    for source in sorted(set(staged) | set(ranked)):
        entry = staged.get(source) or _blank()
        rule = rule_for(source)
        row: Dict[str, Any] = {
            "event": rule[0] if rule else None,
            "n": entry["n"], "none": entry["none"], "skipped": entry["bad"] + entry["after"],
            "p50": percentile(entry["lags"], 0.5), "p90": percentile(entry["lags"], 0.9),
        }
        hist = clean_lags(ranked.get(source))
        if hist:
            row.update(rn=sum(hist.values()), r50=percentile(hist, 0.5), r90=percentile(hist, 0.9))
        sources[source] = row
    return {
        "v": 1,
        "window": {"days": days, "from": (window_to - timedelta(days=days)).isoformat(), "to": window_to.isoformat()},
        "min_sample": MIN_SAMPLE,
        "sources": sources,
        # Lets the site say why a source has no figure even when nothing was timed.
        "no_event_date": sorted(s for s, rule in EVENT_DATES.items() if rule is None),
    }


def ranked_lags(new_rows: List[Dict[str, Any]], staged_at_by_id: Dict[str, Any],
                ranked_on: date) -> Dict[str, Dict[str, int]]:
    """Source -> day buckets from staging to the day a lead first appeared on
    the ranked list. Rows whose staging time is missing or later than the
    ranking are left out."""
    out: Dict[str, Dict[str, int]] = {}
    for row in new_rows:
        source, stamp = row.get("bot_source"), staged_at_by_id.get(row.get("staging_id"))
        if not source or not isinstance(stamp, str):
            continue
        try:
            staged_on = central_day(datetime.fromisoformat(stamp.replace("Z", "+00:00")))
        except ValueError:
            continue
        days = (ranked_on - staged_on).days
        if days < 0:
            continue
        bucket = str(min(days, LAG_CAP))
        out.setdefault(source, {})[bucket] = out.get(source, {}).get(bucket, 0) + 1
    return out
