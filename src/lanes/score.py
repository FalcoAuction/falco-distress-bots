"""Pure lane scoring: measurements from counts and a sample, the scorecard,
and the verdict. No network, no files, no clock: the caller passes today.

The questions and thresholds come from the operator's own lane tests of
December 2026 (the seven-test gate of 12/23 and the stop rules written into
the lanes that went ahead). They are fixed here so every lane is asked the
same thing the same way. Change one only with a reason written beside it.

  1 supply   how many real jobs show up a month
  2 size     what one job is worth to the business that would pay
  3 timing   of rows checked by hand, how many are still open (nobody picked)
  4 reach    can the decision maker be found from the feed itself
  5 payers   who pays, may they pay a finder, has one signed
  6 edge     does somebody already sell this list
  7 force    does a date, order or expiring money make the owner act
  8 money    yearly dollars to the operator: worst, base, best

Verdict:
  kill                any KILL rule below is met
  build               no kill, every gate passes on a measured number, a payer
                      has signed, and base money clears the floor. An assumed
                      input anywhere in the money line blocks "build".
  test with 20 calls  everything else: nothing kills it, but guesses remain
                      that only calls can turn into numbers.
"""

from __future__ import annotations

import re
from datetime import date, datetime, timedelta, timezone
from statistics import median
from typing import Any, Dict, List, Optional, Sequence

VERSION = "lane-score-2026-12-25"

# Gate 1 of 12/23: "5+ new a month" or "10+ real openings right now".
SUPPLY_MIN_PER_MONTH = 5
SUPPLY_MIN_OPEN_NOW = 10
# Gate 2: "typical job $10,000+, or recurring work of $3,000+ a year".
JOB_MIN_USD = 10_000
RECURRING_MIN_USD = 3_000
# Gate 3: "prove it on 10+ real rows". The share itself is the stop rule the
# plan review and pond pilots both used: stop when fewer than 3 of 10 are open.
OPEN_MIN_CHECKED = 10
OPEN_MIN_SHARE = 0.3
# Gate 5: "5+ reachable businesses that do this work".
PAYERS_MIN = 5
# Gate 7: "plausible $10,000+ a year".
MONEY_MIN_USD = 10_000
# Not from the notes. Lanes were dropped when the free feed had no address at
# all (ZIP only, address file blocked); half is where this tester draws it.
REACH_MIN_SHARE = 0.5
REACH_MIN_SAMPLE = 20
# Reading the monthly counts. Not from the notes; they only describe a shape.
TREND_RISING, TREND_FALLING = 1.25, 0.75
SEASON_TOP3_SHARE = 0.5      # three months holding half the year is a season

VERDICTS = ("kill", "test with 20 calls", "build")
_PLACEHOLDER = re.compile(r"(?:unknown|n/?a|none|null|not available|tbd|-+)?\Z", re.I)
_STREET = re.compile(r"\s*\d+[A-Za-z]?\s+\S")


# ── Rows ────────────────────────────────────────────────────────────────────


def parse_day(value: Any) -> Optional[date]:
    """A feed's date as a day. ArcGIS sends milliseconds since 1970."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, (int, float)):
        try:
            return datetime.fromtimestamp(value / 1000 if abs(value) > 1e11 else value, timezone.utc).date()
        except (OverflowError, OSError, ValueError):
            return None
    text = str(value).strip()
    if re.fullmatch(r"-?\d{9,}", text):
        return parse_day(int(text))
    for pattern, fmt in ((r"\d{4}-\d{2}-\d{2}", "%Y-%m-%d"), (r"\d{1,2}/\d{1,2}/\d{4}", "%m/%d/%Y")):
        hit = re.match(pattern, text)
        if hit:
            try:
                return datetime.strptime(hit.group(0), fmt).date()
            except ValueError:
                return None
    return None


def blank(value: Any) -> bool:
    return value is None or bool(_PLACEHOLDER.match(str(value).strip()))


def _number(value: Any) -> Optional[float]:
    try:
        return float(str(value).replace(",", "").replace("$", ""))
    except (TypeError, ValueError):
        return None


def _same(a: Any, b: Any) -> bool:
    return str(a if a is not None else "").strip().upper() == str(b).strip().upper()


def matches(row: Dict[str, Any], filters: Sequence[Dict[str, Any]]) -> bool:
    """Whether a row is a real job under the spec's filters. Text compares
    without regard to case, the way the readers write the same test for a server."""
    for f in filters:
        got, op, want = row.get(f["field"]), f["op"], f.get("value")
        if op == "eq":
            ok = _same(got, want)
        elif op == "ne":
            ok = not _same(got, want)
        elif op == "in":
            ok = any(_same(got, w) for w in want)
        elif op == "not_in":
            ok = not any(_same(got, w) for w in want)
        elif op == "contains":
            ok = str(want).upper() in str(got or "").upper()
        elif op == "blank":
            ok = got is None or str(got).strip() == ""
        elif op == "not_blank":
            ok = not (got is None or str(got).strip() == "")
        else:
            n = _number(got)
            ok = n is not None and (n >= want if op == "gte" else n <= want)
        if not ok:
            return False
    return True


def window(today: date, months: int = 12) -> List[str]:
    """The full calendar months before today's month, oldest first, as YYYY-MM.
    The month in progress is left out: it would always read as a drop."""
    year, month, out = today.year, today.month, []
    for _ in range(months):
        month -= 1
        if month == 0:
            year, month = year - 1, 12
        out.append(f"{year:04d}-{month:02d}")
    return out[::-1]


def month_start(key: str) -> date:
    return date(int(key[:4]), int(key[5:7]), 1)


def next_month(key: str) -> date:
    first = month_start(key)
    return date(first.year + (first.month == 12), first.month % 12 + 1, 1)


def local_pull(rows: Sequence[Dict[str, Any]], spec: Dict[str, Any], today: date) -> Dict[str, Any]:
    """The same counts and sample a server reader asks for, taken from rows in
    hand (a local file, or an offline fixture)."""
    feed, job = spec["feed"], spec["real_job"]
    months = window(today)
    start, end = month_start(months[0]), next_month(months[-1])
    monthly = {m: 0 for m in months}
    real: List[Dict[str, Any]] = []
    open_now = undated = 0
    for row in rows:
        day = parse_day(row.get(feed["date_field"]))
        if day is None:
            undated += 1
            continue
        is_job = matches(row, job["filters"])
        if is_job and timedelta(0) <= today - day <= timedelta(days=job["max_age_days"]):
            open_now += 1
        if start <= day < end:
            monthly[day.strftime("%Y-%m")] += 1
            if is_job:
                real.append(row)
    real.sort(key=lambda r: parse_day(r.get(feed["date_field"])), reverse=True)
    return {"monthly": monthly, "real_12m": len(real), "open_now": open_now, "undated": undated,
            "sample": real[:feed["sample_cap"]], "sample_of": "real-job rows of the last 12 full months, newest first"}


# ── Measurements ────────────────────────────────────────────────────────────


def _share(part: int, whole: int) -> Optional[float]:
    return round(part / whole, 4) if whole else None


def measure(pull: Dict[str, Any], spec: Dict[str, Any], today: date) -> Dict[str, Any]:
    """What the feed shows, from monthly counts and the sample. A number that
    could not be measured is None, never zero."""
    feed = spec["feed"]
    months = window(today)
    counts = [int(pull["monthly"].get(m, 0)) for m in months]
    total = sum(counts)
    per_month = round(total / len(months), 2)

    recent, earlier = counts[-3:], counts[:-3]
    trend = None
    if sum(earlier):
        ratio = round((sum(recent) / 3) / (sum(earlier) / len(earlier)), 2)
        trend = {"ratio": ratio, "label": "rising" if ratio >= TREND_RISING else "falling" if ratio <= TREND_FALLING else "flat"}

    season = None
    if total >= 24:
        top = sorted(range(len(counts)), key=lambda i: counts[i], reverse=True)[:3]
        top_share = sum(counts[i] for i in top) / total
        if top_share >= SEASON_TOP3_SHARE:
            season = {"months": sorted(months[i] for i in top), "share_of_year": round(top_share, 2)}

    sample = list(pull.get("sample") or [])
    seen = set().union(*(row.keys() for row in sample)) if sample else set()
    wanted = feed["place_fields"] + feed["contact_fields"] + ([feed["posted_field"]] if feed.get("posted_field") else [])
    missing = [f for f in wanted if sample and f not in seen]
    place = [f for f in feed["place_fields"] if f in seen]
    contact = [f for f in feed["contact_fields"] if f in seen]

    with_address = sum(1 for r in sample if any(_STREET.match(str(r.get(f) or "")) for f in place))
    with_contact = sum(1 for r in sample if any(not blank(r.get(f)) for f in contact))
    keys, repeats = set(), 0
    for r in sample:
        key = "|".join(re.sub(r"\s+", " ", str(r.get(f) or "")).strip().upper() for f in place)
        if key.strip("|"):
            repeats += key in keys
            keys.add(key)

    lags = []
    if feed.get("posted_field") in seen:
        for r in sample:
            event, posted = parse_day(r.get(feed["date_field"])), parse_day(r.get(feed["posted_field"]))
            if event and posted and posted >= event:
                lags.append((posted - event).days)

    real_12m = int(pull["real_12m"])
    duplicate_share = _share(repeats, len(sample)) if place else None
    real_per_month = round(real_12m / len(months), 2)
    return {
        "months": months, "monthly_counts": counts, "records_12m": total, "records_per_month": per_month,
        "trend": trend, "seasonality": season,
        "real_12m": real_12m, "real_share": _share(real_12m, total), "real_per_month": real_per_month,
        # The same place filed twice is one job (129 filings were 106 jobs in the plan review test).
        "distinct_real_per_month": round(real_per_month * (1 - (duplicate_share or 0)), 2),
        "open_now": pull.get("open_now"),
        "sample_size": len(sample), "sample_of": pull.get("sample_of"),
        "address_share": _share(with_address, len(sample)) if place else None,
        "contact_share": _share(with_contact, len(sample)) if contact else None,
        "duplicate_share": duplicate_share,
        "freshness_median_days": median(lags) if lags else None, "freshness_rows": len(lags),
        "missing_fields": missing, "undated_rows": pull.get("undated"),
    }


# ── Scorecard ───────────────────────────────────────────────────────────────


def _range(assumptions: Dict[str, Any], key: str, default: Optional[float] = None) -> Optional[Dict[str, Any]]:
    if key in assumptions:
        return assumptions[key]
    if default is None:
        return None
    return {"low": default, "base": default, "high": default, "basis": "measured", "source": "default"}


def _gate(key: str, question: str, text: str, basis: str, passes: Optional[bool], ratio: Optional[float],
          threshold: str, kills: bool = False) -> Dict[str, Any]:
    return {"key": key, "question": question, "answer": text, "basis": basis, "passes": passes,
            "ratio": None if ratio is None else round(ratio, 2), "threshold": threshold, "kills": kills}


def _usd(n: float) -> str:
    return f"${n:,.0f}"


def _pct(n: Optional[float]) -> str:
    return "not measured" if n is None else f"{n * 100:.0f}%"


def scorecard(spec: Dict[str, Any], m: Dict[str, Any]) -> Dict[str, Any]:
    market, a = spec["market"], spec["assumptions"]
    gates: List[Dict[str, Any]] = []

    # 1 supply
    per_month, open_now = m["distinct_real_per_month"], m.get("open_now")
    supply_ok = per_month >= SUPPLY_MIN_PER_MONTH or (open_now or 0) >= SUPPLY_MIN_OPEN_NOW
    gates.append(_gate(
        "supply", "How many real jobs show up a month?",
        f"{per_month:g} a month after duplicates ({m['records_per_month']:g} records a month, {_pct(m['real_share'])} pass the real-job filters); "
        f"{'not counted' if open_now is None else open_now} fresh right now",
        "measured", supply_ok,
        max(per_month / SUPPLY_MIN_PER_MONTH, (open_now or 0) / SUPPLY_MIN_OPEN_NOW),
        f"{SUPPLY_MIN_PER_MONTH}+ a month or {SUPPLY_MIN_OPEN_NOW}+ fresh now", kills=not supply_ok))

    # 2 size
    job = a["job_size_usd"]
    recurring = _range(a, "recurring_usd_per_year")
    size_ratio = max(job["base"] / JOB_MIN_USD, (recurring["base"] / RECURRING_MIN_USD) if recurring else 0)
    best_size = max(job["high"] / JOB_MIN_USD, (recurring["high"] / RECURRING_MIN_USD) if recurring else 0)
    gates.append(_gate(
        "size", "What is one job worth to the business that would pay?",
        f"{_usd(job['base'])} a job ({_usd(job['low'])} to {_usd(job['high'])})"
        + (f", or {_usd(recurring['base'])} a year repeating" if recurring else ""),
        job["basis"], size_ratio >= 1, size_ratio,
        f"{_usd(JOB_MIN_USD)}+ a job or {_usd(RECURRING_MIN_USD)}+ a year repeating",
        kills=best_size < 1))          # even the high guess is a tiny job

    # 3 timing
    hand = (spec.get("hand_checks") or {}).get("open_share")
    open_assumed = _range(a, "open_share")
    if hand:
        share = hand["open"] / hand["checked"]
        proven = hand["checked"] >= OPEN_MIN_CHECKED
        open_range = {"low": share, "base": share, "high": share}
        gates.append(_gate(
            "timing", "Is the job still open when it shows up (nobody picked yet)?",
            f"{hand['open']} of {hand['checked']} rows checked by hand could be shown open ({_pct(share)})",
            "measured" if proven else "assumed",
            (share >= OPEN_MIN_SHARE) if proven else None, share / OPEN_MIN_SHARE,
            f"{OPEN_MIN_SHARE * 10:g} of 10 or better, on {OPEN_MIN_CHECKED}+ rows", kills=proven and share < OPEN_MIN_SHARE))
    elif open_assumed:
        open_range = open_assumed
        gates.append(_gate(
            "timing", "Is the job still open when it shows up (nobody picked yet)?",
            f"guessed at {_pct(open_assumed['base'])}; no rows checked by hand", "assumed", None,
            open_assumed["base"] / OPEN_MIN_SHARE, f"{OPEN_MIN_SHARE * 10:g} of 10 or better, on {OPEN_MIN_CHECKED}+ rows"))
    else:
        # Unchecked is not "all open". The money line below is then a ceiling.
        open_range = {"low": 1.0, "base": 1.0, "high": 1.0}
        gates.append(_gate(
            "timing", "Is the job still open when it shows up (nobody picked yet)?",
            "not checked: the money below counts every real job as open, so it is a ceiling", "not_checked", None, None,
            f"{OPEN_MIN_SHARE * 10:g} of 10 or better, on {OPEN_MIN_CHECKED}+ rows"))

    # 4 reach
    shares = [s for s in (m.get("address_share"), m.get("contact_share")) if s is not None]
    best = max(shares) if shares else None
    enough = m["sample_size"] >= REACH_MIN_SAMPLE
    gates.append(_gate(
        "reach", "Can the decision maker be found from the feed itself?",
        f"usable street address on {_pct(m.get('address_share'))}, a named owner or contact on {_pct(m.get('contact_share'))} "
        f"of {m['sample_size']} sampled rows" + (f"; fields not in the feed: {', '.join(m['missing_fields'])}" if m["missing_fields"] else ""),
        "measured" if best is not None and enough else "not_checked",
        (best >= REACH_MIN_SHARE) if best is not None and enough else None,
        (best / REACH_MIN_SHARE) if best is not None else None,
        f"address or contact on {_pct(REACH_MIN_SHARE)}+ of {REACH_MIN_SAMPLE}+ sampled rows",
        kills=best is not None and enough and best < REACH_MIN_SHARE))

    # 5 payers
    payers, finder = market["payers_reachable"], market["finder_pay_allowed"]["value"]
    count = payers.get("value")
    payers_ok = None if finder == "not_checked" or count is None else (finder == "yes" and count >= PAYERS_MIN)
    gates.append(_gate(
        "payers", "Who would pay, and may they pay a finder?",
        f"{market.get('payer') or 'payer not named'}; reachable payers: {'not counted' if count is None else count}; "
        f"finder pay allowed: {finder.replace('_', ' ')}; share in writing: {'yes' if market['payer_signed'] else 'no'}",
        "not_checked" if finder == "not_checked" else payers["basis"],
        False if finder == "no" else payers_ok,
        0.0 if finder == "no" else (count / PAYERS_MIN if count is not None else None),
        f"{PAYERS_MIN}+ reachable payers and no rule against paying a finder", kills=finder == "no"))

    # 6 edge
    sold = market["already_sold"]["value"]
    gates.append(_gate(
        "edge", "Does somebody already sell this list?",
        {"yes": "yes", "no": "no seller found", "not_checked": "not searched yet"}[sold]
        + (f" ({market['already_sold']['source']})" if market["already_sold"].get("source") else ""),
        "not_checked" if sold == "not_checked" else "measured",
        None if sold == "not_checked" else sold == "no", None if sold == "not_checked" else float(sold == "no"),
        "nobody sells the same list", kills=sold == "yes"))

    # 7 force
    force = market["force"]["value"]
    gates.append(_gate(
        "force", "Does a date, order or expiring money make the owner act?",
        {"yes": "yes", "no": "no forcing event", "not_checked": "not checked"}[force]
        + (f" ({market['force']['source']})" if market["force"].get("source") else ""),
        "not_checked" if force == "not_checked" else "measured",
        None if force == "not_checked" else force == "yes", None if force == "not_checked" else float(force == "yes"),
        "a rule or deadline that can be quoted"))

    # 8 money: only stated assumptions and the measured supply go in.
    margin = _range(a, "payer_margin", 1.0)
    money = {}
    for case, pick in (("worst", "low"), ("base", "base"), ("best", "high")):
        money[case] = round(per_month * 12 * open_range[pick] * a["reach_rate"][pick] * a["close_rate"][pick]
                            * job[pick] * margin[pick] * a["share"][pick])
    money_inputs = {k: a[k]["basis"] for k in ("job_size_usd", "share", "reach_rate", "close_rate")}
    money_inputs["payer_margin"] = margin["basis"]
    money_inputs["open_share"] = gates[2]["basis"]
    guessed = sorted(k for k, basis in money_inputs.items() if basis != "measured")
    gates.append(_gate(
        "money", "What does a year pay the operator?",
        f"worst {_usd(money['worst'])}, base {_usd(money['base'])}, best {_usd(money['best'])}"
        + (f"; guessed inputs: {', '.join(guessed)}" if guessed else "; every input measured"),
        "assumed" if guessed else "measured", money["base"] >= MONEY_MIN_USD, money["base"] / MONEY_MIN_USD,
        f"{_usd(MONEY_MIN_USD)}+ a year in the base case (kills when even the best case is under it)",
        kills=money["best"] < MONEY_MIN_USD))

    kills = [g["key"] for g in gates if g["kills"]]
    # "build" needs every gate passed on a measured number. A guess, however
    # good it looks, is settled by calls first.
    blockers = [g["key"] for g in gates if g["passes"] is not True or g["basis"] != "measured"]
    if not market["payer_signed"]:
        blockers.append("payer_signed")
    verdict = "kill" if kills else "build" if not blockers else "test with 20 calls"

    return {
        "version": VERSION, "lane": spec["name"], "title": spec.get("title"),
        "verdict": verdict, "killed_by": kills, "blocks_build": [] if kills else blockers,
        # A lane dropped only on guesses deserves one look at the guess first.
        "killed_on_guesses_only": bool(kills) and all(g["basis"] != "measured" for g in gates if g["kills"]),
        "weakest": weakest(gates), "money_usd_per_year": money, "money_inputs": money_inputs,
        "questions": gates, "measurements": m,
    }


def weakest(gates: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    """The one number most likely to kill the lane: the worst failing gate
    (money last, because it is built from the others; a measured failure
    before a guessed one), else the first gate nobody has checked, else the thinnest pass."""
    failing = [g for g in gates if g["passes"] is False]
    if failing:
        pick = min(failing, key=lambda g: (not g["kills"], g["key"] == "money", g["basis"] != "measured",
                                         g["ratio"] if g["ratio"] is not None else 0))
        why = "fails its threshold"
    else:
        unknown = [g for g in gates if g["passes"] is None]
        if unknown:
            pick, why = unknown[0], "not measured yet"
        else:
            pick, why = min(gates, key=lambda g: g["ratio"] if g["ratio"] is not None else 9e9), "thinnest pass"
    return {"key": pick["key"], "why": why, "answer": pick["answer"], "threshold": pick["threshold"], "basis": pick["basis"]}


# ── Text ────────────────────────────────────────────────────────────────────


def summary_text(card: Dict[str, Any], read_on: str, source_note: str) -> str:
    """Plain text for the console and summary.txt. Counts and the spec's own
    words only: nothing from a row."""
    m = card["measurements"]
    lines = [
        f"LANE TEST: {card['title'] or card['lane']}",
        f"Read on {read_on}. {source_note}",
        "",
        f"VERDICT: {card['verdict'].upper()}",
    ]
    if card["killed_by"]:
        lines.append("Killed by: " + ", ".join(card["killed_by"]))
        if card["killed_on_guesses_only"]:
            lines.append("Every killing number is a guess. Check that guess before dropping the lane.")
    elif card["blocks_build"]:
        lines.append("Not ready to build until settled: " + ", ".join(card["blocks_build"]))
    w = card["weakest"]
    lines += [f"Weakest number: {w['key']} ({w['why']}, {w['basis'].replace('_', ' ')}): {w['answer']}. Needs {w['threshold']}.", ""]
    for i, g in enumerate(card["questions"], 1):
        mark = {True: "pass", False: "FAIL", None: "unknown"}[g["passes"]]
        lines += [f"{i}. {g['question']}", f"   {g['answer']}", f"   [{g['basis'].replace('_', ' ')}] {mark}. Needs {g['threshold']}."]
    trend, season = m["trend"], m["seasonality"]
    lines += [
        "",
        "FEED",
        f"Records by month, {m['months'][0]} to {m['months'][-1]}: " + " ".join(str(c) for c in m["monthly_counts"]),
        "Trend, last 3 months against the 9 before: " + (f"{trend['label']} ({trend['ratio']:g}x)" if trend else "not enough history"),
        "Season: " + (f"{', '.join(season['months'])} hold {season['share_of_year'] * 100:.0f}% of the year" if season else "none obvious"),
        f"Sample: {m['sample_size']} rows ({m['sample_of']})",
        f"Same place more than once in the sample: {_pct(m['duplicate_share'])}",
        "Days from event to appearing in the feed (median): "
        + (f"{m['freshness_median_days']:g} over {m['freshness_rows']} rows" if m["freshness_median_days"] is not None else "not measured (needs a second date field)"),
    ]
    if m.get("undated_rows"):
        lines.append(f"Rows with no readable date, left out: {m['undated_rows']}")
    return "\n".join(lines) + "\n"
