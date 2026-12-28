"""Did the ranking's signals predict what happened? Shadow only.

The ranked list (lead_opportunities, built nightly by refresh_lead_quality in
the site repo) scores a lead as expected_fee x fit, with fit weights set by
judgment. This module checks the stored score parts, and a few simple derived
signals, against outcomes the system has recorded since. It changes nothing:
it returns counts, verdicts and what a nudged score would do to the top 25.

Who is counted
  Ranked foreclosure leads with a sale date, from foreclosure_results, and
  ranked estate, tax sale and code case leads, from lane_outcomes (see
  _lane_outcomes for what each lane can and cannot record). Court sales and
  bankruptcy leads have no recorded ending, so their fit weights cannot be
  judged here and the report says so.
  A lead counts once, by its first ranked day, with the score parts stored on
  that day. A lead counts only when its outcome window has fully passed: the
  last known sale date is more than RESULT_DAYS behind us and the results
  tracker has stopped checking. Before that a deed may still be recorded, and
  counting early would favor whatever is recorded fastest.
  Counties with no county record reader can never show "back to the lender",
  so their leads are left out of the rates.

Outcome tiers (recorded facts only)
  good_contact      a logged call reached a person at the house (connected,
                    booked or asked for a callback, not a wrong person)
  good_sold         the trustee's deed went to a third party, or the house
                    changed hands to a third party after the advertised date:
                    someone paid more than the debt, so the equity was real
  good_owner_acted  the sale was cancelled, postponed or moved later after
                    the lead was first ranked, and no deed to the lender
                    appeared in the whole window: the owner was doing something
  no_sale_recorded  the results tracker read the county record after its
                    last check and found no deed. Why is not known (postponed,
                    cancelled, reinstated, or not recorded yet), so it is its
                    own tier and is not good_owner_acted. Counted apart from
                    the good and bad rate unless NO_SALE_COUNTS_AS_GOOD is set.
  bad_lender        the house went back to the lender
  bad_rejected      rejected in review, for a reason other than housekeeping
  bad_past_when_ranked  the sale date was already behind us when first ranked
  A lane lead (estate, tax sale, code case) has no sale date. Its window
  closes RESULT_DAYS after its first ranked day; contact and rejection are
  read the same way, and its recorded ending adds two tiers:
  good_lane_ending  lane_outcomes classes the ending good
  bad_lane_ending   lane_outcomes classes the ending bad
  An ending classed neutral or unknown is left out like any other.

  left out          no deed found, buyer unclear, a listing that only left a
                    list, housekeeping rejections (republished notice, sale
                    passed). Absence is never read as an outcome. A promoted
                    row is a pipeline gate, not something that happened to the
                    house, so it is not a tier.

Verdicts (fixed thresholds, Wilson 95% intervals, standard library only)
  A group needs MIN_BUCKET rated leads to be compared; a signal needs two
  such groups and MIN_TOTAL rated leads.
  predicts          the best and worst groups' intervals do not overlap
  does not predict  every compared group has SOLID_BUCKET leads, the
                    intervals overlap and the rates sit within FLAT_GAP
  too few to say    everything else
  Two 95% intervals that do not overlap is a stricter test than 5%, which is
  the allowance for looking at several signals at once.

Rank and score are not signals: the score is the thing being judged and the
rank decides who gets called, so both would grade themselves.

Pure functions. The database side is rank_learning_bot.
"""

from __future__ import annotations

import math
import re
from datetime import date, timedelta
from typing import Any, Dict, Iterable, List, Optional, Tuple

VERSION = 1
Z = 1.96                 # 95% interval
MIN_BUCKET = 20          # rated leads a group needs before it is compared
MIN_TOTAL = 60           # rated leads a signal needs before any verdict
SOLID_BUCKET = 50        # per group, before "does not predict" may be said
FLAT_GAP = 0.10          # rates this close, with solid groups, read as flat
RESULT_DAYS = 120        # _foreclosure_outcome.CHECK_DAYS[-1]: the last deed check
STEP = 0.10              # the most one signal may nudge a shadow score
MAX_SWING = 0.25         # the most all signals together may nudge it
TOP = 25
SHOWN_BUCKETS = 8

PREDICTS, FLAT, TOO_FEW = "predicts", "does not predict", "too few to say"
GOOD = ("good_contact", "good_sold", "good_owner_acted", "good_lane_ending")
BAD = ("bad_lender", "bad_rejected", "bad_past_when_ranked", "bad_lane_ending")
NO_SALE = "no_sale_recorded"       # the tier, and foreclosure_results' outcome of the same name
# False: the tier is reported on its own and stays out of the good and bad
# rate. True: it is rated as good. The cause is unknown, so the default is off.
NO_SALE_COUNTS_AS_GOOD = False
NOT_COUNTED = ("sale_ahead", "window_open", "no_recorded_outcome")
DECIDED_RESULTS = ("sold_lender", "sold_third_party", "sold_buyer_unclear", "ownership_changed")
CONTACT_OUTCOMES = ("connected", "booked", "callback_requested")
NOT_THE_HOUSE = ("wrong_person", "no_one")
# A rejection for one of these says nothing about whether the lead was real.
HOUSEKEEPING = re.compile(r"republication|duplicate|no longer|passed|completed|inactive|superseded|merged", re.I)

FIRST_DAY, NOW = "as of the first ranked day", "as of now (leaks: research adds to a lead after it is ranked)"
# name -> (when the value is from, may it nudge the shadow score)
SIGNALS: Dict[str, Tuple[str, bool]] = {
    "fit_label": (FIRST_DAY, True),          # the stored fit weight, by its label
    "property_value": (FIRST_DAY, True),     # the stored value; expected_fee is this times a constant
    "days_to_sale": (FIRST_DAY, True),
    "distress_type": (FIRST_DAY, True),
    "source": (FIRST_DAY, True),
    "county": (FIRST_DAY, True),
    "has_recorded_loan": (NOW, False),
    "value_source": (NOW, False),
}

# Where a weight lives. The ranking is SQL in the site repo, not in this one.
WEIGHT_PLACE = ("falco-site, function public.refresh_lead_quality(), the fit CASE. Latest copy: "
                "supabase/migrations/20261124000100_tenant_duplicate_notice_research.sql lines 181 to 197")
FORECLOSURE_LINE = ("line 187: THEN CASE WHEN g.trustee_sale_date IS NOT NULL AND g.trustee_sale_date "
                    "< current_date + 14 THEN 0.5 ELSE 0.9 END")
SCORE_LINE = "line 229: round(expected_fee * fit, 2)"

ALWAYS_UNJUDGED = (
    "fit weights for court sales and bankruptcy leads: no table records how those ended",
    "expected_fee: it is property_value times a constant, so it is judged as property_value",
    "rank and score: left out on purpose, they would grade themselves",
    "a house advertised again under a new notice is a second record and may count twice",
)


def _day(value: Any) -> Optional[date]:
    try:
        return date.fromisoformat(str(value or "")[:10])
    except ValueError:
        return None


def wilson(good: int, n: int, z: float = Z) -> Tuple[float, float]:
    """Wilson score interval for good of n. (0, 1) when there is nothing."""
    if n <= 0:
        return (0.0, 1.0)
    p = good / n
    denom = 1 + z * z / n
    centre = (p + z * z / (2 * n)) / denom
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / denom
    return (max(0.0, centre - half), min(1.0, centre + half))


# ── outcome of one lead ──────────────────────────────────────────────────

def last_sale_day(lead: Dict[str, Any]) -> Optional[date]:
    days = [_day(lead.get("sale_date"))]
    days += [_day(e.get("new_date")) for e in lead.get("events") or [] if e.get("kind") in ("moved", "postponed")]
    days = [d for d in days if d]
    return max(days) if days else None


def owner_acted(lead: Dict[str, Any]) -> bool:
    """A cancelled, postponed or later sale recorded on or after the first
    ranked day. The list for day D is built the evening before in Central, so
    an event seen on day D or later came after it; one seen the day before
    could be either side and is left out. 'not_listed' never counts."""
    first = _day(lead.get("first_ranked_on"))
    if first is None:
        return False
    for e in lead.get("events") or []:
        seen = _day(e.get("seen_on"))
        if seen is None or seen < first:
            continue
        old, new = _day(e.get("old_date")), _day(e.get("new_date"))
        if e.get("kind") == "cancelled" or e.get("kind") == "postponed" or (e.get("kind") == "moved" and old and new and new > old):
            return True
    # The tracker counts later dates from the day it enrolled the lead.
    return isinstance(lead.get("moved_count"), int) and lead["moved_count"] > 0


def classify_lane(lead: Dict[str, Any], today: date) -> str:
    """The tier of an estate, tax sale or code case lead. Only 'good' and
    'bad' from lane_outcomes count; anything else is left out, never bad."""
    first = _day(lead.get("first_ranked_on"))
    if first is None:
        return "no_recorded_outcome"
    # The same wait as a foreclosure, so quick endings are not favored.
    if first + timedelta(days=RESULT_DAYS) >= today:
        return "window_open"
    if lead.get("contact") is True:
        return "good_contact"
    if lead.get("review") == "rejected" and not HOUSEKEEPING.search(str(lead.get("rejection_reason") or "")):
        return "bad_rejected"
    return {"good": "good_lane_ending", "bad": "bad_lane_ending"}.get(lead.get("lane_class"), "no_recorded_outcome")


def classify(lead: Dict[str, Any], today: date) -> str:
    """The tier of one lead. See the module docstring for each."""
    if lead.get("lane"):
        return classify_lane(lead, today)
    last = last_sale_day(lead)
    if last is None:
        return "no_recorded_outcome"
    if last >= today:
        return "sale_ahead"
    result = lead.get("result")
    if last + timedelta(days=RESULT_DAYS) >= today or (lead.get("open") and result not in DECIDED_RESULTS):
        return "window_open"
    first_ranked, first_sale = _day(lead.get("first_ranked_on")), _day(lead.get("first_sale_date"))
    if first_ranked and first_sale and first_sale < first_ranked:
        return "bad_past_when_ranked"
    if lead.get("contact") is True:
        return "good_contact"
    if lead.get("review") == "rejected" and not HOUSEKEEPING.search(str(lead.get("rejection_reason") or "")):
        return "bad_rejected"
    if result == "sold_third_party":
        return "good_sold"
    if result == "sold_lender":
        return "bad_lender"
    if result == "ownership_changed":
        kind = lead.get("buyer_kind")
        return "good_sold" if kind == "third_party" else "bad_lender" if kind == "lender" else "no_recorded_outcome"
    if result == "sold_buyer_unclear":
        return "no_recorded_outcome"
    if owner_acted(lead):
        return "good_owner_acted"
    return NO_SALE if result == NO_SALE else "no_recorded_outcome"


# ── signals ──────────────────────────────────────────────────────────────

def _label(value: Any, pattern: str, limit: int = 40) -> Optional[str]:
    """A group name that can only be a short plain word or phrase. Anything
    else becomes 'other', so a stray address in a column cannot reach a log."""
    if value is None or isinstance(value, bool):
        return None
    text = " ".join(str(value).strip().lower().split())
    if not text:
        return None
    return text if len(text) <= limit and re.fullmatch(pattern, text) else "other"


def value_bucket(value: Any) -> Optional[str]:
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    if not v > 0:
        return None
    return ("under $150k" if v < 150_000 else "$150k to $300k" if v < 300_000
            else "$300k to $600k" if v < 600_000 else "$600k and up")


def days_bucket(sale: Any, ranked_on: Any) -> Optional[str]:
    sale_day, ranked_day = _day(sale), _day(ranked_on)
    if not sale_day or not ranked_day or sale_day < ranked_day:
        return None
    days = (sale_day - ranked_day).days
    return "under 14 days" if days < 14 else "14 to 27 days" if days < 28 else "28 days or more"


def row_buckets(row: Dict[str, Any], ranked_on: Any) -> Dict[str, Optional[str]]:
    """The groups a ranked-list row falls in. Used for the first ranked day of
    a counted lead and for every row of the latest list."""
    county = re.sub(r"\s+county$", "", str(row.get("county") or "").strip(), flags=re.I)
    return {
        "fit_label": _label(row.get("fit_label"), r"[a-z][a-z0-9 ,&-]*"),
        "property_value": value_bucket(row.get("property_value")),
        "days_to_sale": days_bucket(row.get("sale_date"), ranked_on),
        "distress_type": _label(row.get("distress_type"), r"[a-z][a-z_]*"),
        "source": _label(row.get("bot_source"), r"[a-z][a-z0-9_]*"),
        "county": _label(county, r"[a-z][a-z .'-]*", 25),
    }


def lead_buckets(lead: Dict[str, Any]) -> Dict[str, Optional[str]]:
    ranked = lead.get("ranked") if isinstance(lead.get("ranked"), dict) else {}
    out = row_buckets({**ranked, "bot_source": lead.get("bot_source"), "county": lead.get("county")},
                      lead.get("first_ranked_on"))
    now = lead.get("now") if isinstance(lead.get("now"), dict) else {}
    loan = now.get("has_recorded_loan")
    out["has_recorded_loan"] = None if loan is None else ("yes" if loan else "no")
    out["value_source"] = _label(now.get("value_source"), r"[a-z][a-z0-9_.-]*")
    return out


def verdict(buckets: Dict[str, List[int]]) -> Dict[str, Any]:
    """buckets: group -> [good, rated]. The fixed rule in the module docstring."""
    total = sum(n for _, n in buckets.values())
    usable = {k: (g, n) for k, (g, n) in buckets.items() if n >= MIN_BUCKET}
    if total < MIN_TOTAL or len(usable) < 2:
        return {"verdict": TOO_FEW,
                "why": f"{total} rated, {len(usable)} groups of {MIN_BUCKET} or more; needs {MIN_TOTAL} and 2"}
    order = sorted(usable, key=lambda k: (usable[k][0] / usable[k][1], usable[k][1], k))
    low, high = order[0], order[-1]
    gap = usable[high][0] / usable[high][1] - usable[low][0] / usable[low][1]
    if wilson(*usable[low])[1] < wilson(*usable[high])[0]:
        return {"verdict": PREDICTS, "best": high, "worst": low,
                "why": f"{round(gap * 100)} points apart and the 95% ranges do not overlap"}
    if all(n >= SOLID_BUCKET for _, n in usable.values()) and gap < FLAT_GAP:
        return {"verdict": FLAT, "why": f"groups of {SOLID_BUCKET} or more sit within {round(gap * 100)} points"}
    return {"verdict": TOO_FEW, "why": f"{round(gap * 100)} points apart but the 95% ranges overlap"}


def _shown(buckets: Dict[str, List[int]]) -> Dict[str, List[Any]]:
    """group -> [good, rated, low, high], largest groups first, the tail merged."""
    order = sorted(buckets, key=lambda k: (-buckets[k][1], k))
    out: Dict[str, List[Any]] = {}
    for k in order[:SHOWN_BUCKETS]:
        low, high = wilson(*buckets[k])
        out[k] = [buckets[k][0], buckets[k][1], round(low, 2), round(high, 2)]
    rest = order[SHOWN_BUCKETS:]
    if rest:
        out["(smaller groups)"] = [sum(buckets[k][0] for k in rest), sum(buckets[k][1] for k in rest), None, None]
    return out


# ── the whole analysis ───────────────────────────────────────────────────

def analyze(leads: Iterable[Dict[str, Any]], today: date, unread: Iterable[str] = ()) -> Dict[str, Any]:
    """Counts, verdicts and the list of things that could not be judged.

    A lane lead also carries lane and lane_class (from lane_outcomes) and has
    no sale dates.

    leads: one dict per tracked lead: key (used only to count a lead once,
    never returned), first_ranked_on, first_sale_date, sale_date, moved_count,
    result, open, buyer_kind, has_reader, bot_source, county, events
    [{kind, old_date, new_date, seen_on}], review, rejection_reason, contact
    (True, False, or None when calls were not read), ranked (the list row of
    the first ranked day, or None), now {has_recorded_loan, value_source}.
    """
    once: Dict[Any, Dict[str, Any]] = {}
    repeats = 0
    for lead in leads:
        key = lead.get("key")
        kept = once.get(key)
        if kept is None:
            once[key] = lead
            continue
        repeats += 1
        if str(lead.get("first_ranked_on") or "9") < str(kept.get("first_ranked_on") or "9"):
            once[key] = lead

    tiers: Dict[str, int] = {}
    early: Dict[str, int] = {}
    counts = {name: {} for name in SIGNALS}
    rated = good = no_reader = no_history = finishing = 0
    lanes: Dict[str, List[int]] = {}       # lane -> [good, rated, tracked]
    for lead in once.values():
        tier = classify(lead, today)
        tiers[tier] = tiers.get(tier, 0) + 1
        if tier == NO_SALE and NO_SALE_COUNTS_AS_GOOD:
            tier = GOOD[0]      # rated as good from here on; the count above stays its own
        lane = _label(lead.get("lane"), r"[a-z][a-z_]*", 20)
        if lane:
            cell = lanes.setdefault(lane, [0, 0, 0])
            cell[0] += tier in GOOD
            cell[1] += tier in GOOD + BAD
            cell[2] += 1
        if tier == "window_open":
            result = lead.get("result") if lead.get("result") in DECIDED_RESULTS else "still_being_checked"
            early[result] = early.get(result, 0) + 1
            last = last_sale_day(lead) or _day(lead.get("first_ranked_on") if lane else None)
            if last and last + timedelta(days=RESULT_DAYS) < today + timedelta(days=30):
                finishing += 1
        if tier not in GOOD + BAD:
            continue
        if not lead.get("has_reader"):
            no_reader += 1
            continue
        rated += 1
        good += tier in GOOD
        if not isinstance(lead.get("ranked"), dict):
            no_history += 1
        for name, bucket in lead_buckets(lead).items():
            if bucket is not None:
                cell = counts[name].setdefault(bucket, [0, 0])
                cell[0] += tier in GOOD
                cell[1] += 1

    signals: Dict[str, Any] = {}
    for name, (basis, _) in SIGNALS.items():
        signals[name] = {**verdict(counts[name]), "basis": basis,
                         "n": sum(n for _, n in counts[name].values()), "groups": _shown(counts[name])}
    judged = [n for n, s in signals.items() if s["verdict"] != TOO_FEW]

    not_judged = list(ALWAYS_UNJUDGED) + [f"not read this run: {item}" for item in unread]
    if no_reader:
        not_judged.append(f"{no_reader} leads in counties with no county record reader: a lender result can never be recorded there")
    if no_history:
        not_judged.append(f"{no_history} rated leads had no list row on their first ranked day: value, fit and days to sale unknown for them")
    if lanes:
        not_judged.append("estate, tax sale and code case leads are rated by their own lane's endings, so good and bad "
                          "do not mean the same thing across lanes: compare groups inside one lane")
    else:
        not_judged.append("fit weights for estates, tax sales and code cases: no lane outcome rows were read")
    if tiers.get("no_recorded_outcome"):
        not_judged.append(f"{tiers['no_recorded_outcome']} leads finished their window with no recorded outcome: left out, never read as bad")
    if tiers.get(NO_SALE):
        not_judged.append(f"{tiers[NO_SALE]} leads ended with no completed sale on record after the sale date, cause not known: "
                          + ("rated as good (NO_SALE_COUNTS_AS_GOOD is on)" if NO_SALE_COUNTS_AS_GOOD
                             else "reported on their own, not in the good or bad rate"))
    for name in SIGNALS:
        if signals[name]["verdict"] == TOO_FEW:
            not_judged.append(f"{name}: {signals[name]['why']}")

    if judged:
        headline = (f"Enough data for {len(judged)} of {len(SIGNALS)} signals: {rated} leads have a finished "
                    f"outcome window and a recorded outcome ({good} good, {rated - good} bad).")
    else:
        headline = (f"Not enough data yet: {rated} leads have a finished outcome window and a recorded outcome "
                    f"({good} good, {rated - good} bad), and a verdict needs {MIN_TOTAL} with two groups of {MIN_BUCKET}.")
    return {
        "v": VERSION, "as_of": today.isoformat(), "enough": bool(judged), "headline": headline,
        "cohort": {"tracked": len(once), "repeats_dropped": repeats, "rated": rated, "good": good, "bad": rated - good,
                   "finishing_in_30_days": finishing},
        "tiers": dict(sorted(tiers.items())),
        "lanes": {k: {"good": g, "rated": n, "tracked": t} for k, (g, n, t) in sorted(lanes.items())},
        "early_not_used": dict(sorted(early.items())),
        "signals": signals,
        "suggest": suggestions(signals),
        "not_judged": not_judged,
        "thresholds": {"interval": "Wilson 95%", "min_group": MIN_BUCKET, "min_signal": MIN_TOTAL,
                       "flat_needs_group": SOLID_BUCKET, "flat_gap_points": round(FLAT_GAP * 100),
                       "window_days_after_sale": RESULT_DAYS, "step": STEP, "max_swing": MAX_SWING},
    }


# ── shadow ranking ───────────────────────────────────────────────────────

def suggestions(signals: Dict[str, Any]) -> List[Dict[str, Any]]:
    """One capped nudge up and one down for each signal called 'predicts'
    whose value is known on the ranked day. Nothing here is applied."""
    out: List[Dict[str, Any]] = []
    for name, (_, adjustable) in SIGNALS.items():
        s = signals.get(name) or {}
        if s.get("verdict") != PREDICTS or not adjustable:
            continue
        # Days to sale is already inside the fit weight: do not count it twice.
        if name == "days_to_sale" and (signals.get("fit_label") or {}).get("verdict") == PREDICTS:
            continue
        out.append({"signal": name, "group": s["best"], "direction": "up", "step": STEP})
        out.append({"signal": name, "group": s["worst"], "direction": "down", "step": STEP})
    return out


def multiplier(row: Dict[str, Any], suggest: List[Dict[str, Any]], ranked_on: Any) -> float:
    groups = row_buckets(row, ranked_on)
    m = 1.0
    for s in suggest:
        if groups.get(s["signal"]) == s["group"]:
            m *= 1 + s["step"] if s["direction"] == "up" else 1 - s["step"]
    return min(1 + MAX_SWING, max(1 - MAX_SWING, m))


def shadow(rows: List[Dict[str, Any]], suggest: List[Dict[str, Any]], ranked_on: Any) -> Dict[str, Any]:
    """What the nudged score would do to the latest list. rows: rank, score
    and the signal columns; no ids. Positions only, by rank number."""
    current = sorted((r for r in rows if isinstance(r.get("rank"), int)), key=lambda r: r["rank"])
    out: Dict[str, Any] = {"top": TOP, "list_size": len(current), "changed": 0, "largest_move": 0}
    if not current or not suggest:
        return out

    def score(r: Dict[str, Any]) -> float:
        try:
            return float(r.get("score") or 0) * multiplier(r, suggest, ranked_on)
        except (TypeError, ValueError):
            return 0.0
    # Position in the current list, not the stored rank: ranks can skip.
    order = sorted(range(len(current)), key=lambda i: (-score(current[i]), i))
    for new_pos, old_pos in enumerate(order):
        if new_pos >= TOP and old_pos >= TOP:
            continue
        if new_pos < TOP and new_pos != old_pos:
            out["changed"] += 1
        if abs(new_pos - old_pos) > out["largest_move"]:
            out.update(largest_move=abs(new_pos - old_pos), from_rank=old_pos + 1, to_rank=new_pos + 1)
    return out


# ── operator verdicts on Today's picks ───────────────────────────────────
#
# A second, faster reading, kept apart from the outcome tiers above. The
# operator marks each of Today's five as worked, no time or wrong
# (crm_today_feedback, site migration 20261228000100). That is a person's
# judgment of the pick on the day, not what happened to the house, and the
# five were themselves chosen by the ranking, so nothing here says how the
# leads that were never shown would have been judged. It is reported and
# nothing else: no suggestion and no shadow nudge is ever made from it.

PICK_WINDOW_DAYS = 120       # verdicts older than this are not read
PICK_MIN_GROUP = 12          # judged leads a group needs before it is compared
PICK_MIN_SIGNAL = 40         # judged leads a signal needs before any verdict
PICK_SOLID_GROUP = 40        # per group, before "does not separate" may be said
PICK_SEPARATES, PICK_FLAT = "separates good picks from wrong picks", "does not separate them"
GOOD_PICKS, WRONG_PICK = ("worked", "no_time"), "wrong"
PICK_REASONS = ("already_handled", "bad_value", "owner_unreachable", "not_an_opportunity", "wrong_record", "other")
# The card's own snapshot columns and the only values each may show.
PICK_SNAPSHOT: Dict[str, Tuple[str, ...]] = {
    "sale_window": ("in_window", "later", "none", "too_close"),
    "proof": ("owner_and_address", "owner_only", "address_only", "neither"),
    "value_flag": ("sound", "flagged", "none"),
    "next_action": ("confirm_owner", "confirm_address", "pull_notice", "check_value", "follow_firm", "call_owner", "route_firm"),
}
# From the ranked list row of the card's ranked day, then from the card itself.
PICK_SIGNALS = ("fit_label", "distress_type", "property_value", "days_to_sale", "county", "source",
                "card_position", "card_rank") + tuple(PICK_SNAPSHOT)
PICK_CAVEATS = (
    "This measures the operator's judgment of the pick, not what happened to the house.",
    "The leads shown to the operator were chosen by the ranking, so this says nothing about leads it never showed.",
    "One operator, up to five a day. It is reported only: it never changes the ranking or the shadow score.",
)


def _whole(value: Any) -> Optional[int]:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def latest_verdicts(rows: Iterable[Dict[str, Any]]) -> Tuple[Dict[Any, Dict[str, Any]], int, int]:
    """(lead -> the verdict row that counts, rows read, lead-days). The newest
    row for a lead on a day is that day's verdict, and a lead judged on
    several days counts once, by its newest day, so a lead put off day after
    day is not counted as many good picks."""
    kept: Dict[Any, Dict[str, Any]] = {}
    days = set()
    read = 0
    for row in rows:
        lead, day = row.get("lead_id"), _day(row.get("day"))
        if lead is None or day is None:
            continue
        read += 1
        days.add((lead, day))
        stamp = (day.isoformat(), str(row.get("created_at") or ""))
        if lead not in kept or stamp >= kept[lead][0]:
            kept[lead] = (stamp, row)
    return {lead: row for lead, (_, row) in kept.items()}, read, len(days)


def pick_buckets(row: Dict[str, Any], ranked: Optional[Dict[str, Any]]) -> Dict[str, Optional[str]]:
    """The groups one judged card falls in. ranked is its row on the ranked
    list of its ranked day, or None when that was not read."""
    out: Dict[str, Optional[str]] = dict.fromkeys(PICK_SIGNALS)
    if isinstance(ranked, dict):
        out.update(row_buckets(ranked, row.get("ranked_day")))
    # The card's own count of days is what the operator saw.
    days = _whole(row.get("days_to_sale"))
    if days is not None and days >= 0:
        out["days_to_sale"] = "under 14 days" if days < 14 else "14 to 27 days" if days < 28 else "28 days or more"
    position, rank = _whole(row.get("card_position")), _whole(row.get("lead_rank"))
    out["card_position"] = f"card {position}" if position is not None and 1 <= position <= 5 else None
    if rank is not None and rank >= 0:
        out["card_rank"] = ("no rank" if rank == 0 else "rank 1 to 5" if rank <= 5 else "rank 6 to 25" if rank <= 25
                            else "rank 26 and lower")
    for name, allowed in PICK_SNAPSHOT.items():
        value = row.get(name)
        out[name] = None if value is None else value if value in allowed else "other"
    return out


def pick_verdict(buckets: Dict[str, List[int]]) -> Dict[str, Any]:
    """verdict() with this section's own minimums. buckets: group -> [good
    picks, judged]. The same Wilson ranges and the same shape of rule."""
    total = sum(n for _, n in buckets.values())
    usable = {k: (g, n) for k, (g, n) in buckets.items() if n >= PICK_MIN_GROUP}
    if total < PICK_MIN_SIGNAL or len(usable) < 2:
        return {"verdict": TOO_FEW, "why": f"{total} judged, {len(usable)} groups of {PICK_MIN_GROUP} or more; "
                                           f"needs {PICK_MIN_SIGNAL} and 2"}
    order = sorted(usable, key=lambda k: (usable[k][0] / usable[k][1], usable[k][1], k))
    low, high = order[0], order[-1]
    gap = usable[high][0] / usable[high][1] - usable[low][0] / usable[low][1]
    if wilson(*usable[low])[1] < wilson(*usable[high])[0]:
        return {"verdict": PICK_SEPARATES, "best": high, "worst": low,
                "why": f"{round(gap * 100)} points apart and the 95% ranges do not overlap"}
    if all(n >= PICK_SOLID_GROUP for _, n in usable.values()) and gap < FLAT_GAP:
        return {"verdict": PICK_FLAT, "why": f"groups of {PICK_SOLID_GROUP} or more sit within {round(gap * 100)} points"}
    return {"verdict": TOO_FEW, "why": f"{round(gap * 100)} points apart but the 95% ranges overlap"}


def picks_unavailable(why: str) -> Dict[str, Any]:
    return {"available": False, "why": why}


def analyze_picks(rows: Iterable[Dict[str, Any]], ranked: Optional[Dict[Any, Dict[str, Any]]] = None,
                  unread: Iterable[str] = ()) -> Dict[str, Any]:
    """Counts and verdicts for the operator's judged picks. Shadow only.

    rows: crm_today_feedback rows: lead_id (used only to count a lead once,
    never returned), day, created_at, verdict, reason, ranked_day and the
    snapshot columns. Never the note. ranked: lead_id -> its row on the ranked
    list of the card's ranked day (fit_label, distress_type, property_value,
    county, bot_source), for the leads that were read.
    """
    latest, read, lead_days = latest_verdicts(rows)
    ranked = ranked or {}
    counts: Dict[str, Dict[str, List[int]]] = {name: {} for name in PICK_SIGNALS}
    by_verdict: Dict[str, int] = {}
    reasons: Dict[str, int] = {}
    judged = good = no_list_row = 0
    for lead, row in latest.items():
        verdict_ = row.get("verdict")
        if verdict_ not in GOOD_PICKS and verdict_ != WRONG_PICK:
            by_verdict["unreadable"] = by_verdict.get("unreadable", 0) + 1
            continue
        by_verdict[verdict_] = by_verdict.get(verdict_, 0) + 1
        judged += 1
        good += verdict_ in GOOD_PICKS
        if verdict_ == WRONG_PICK:
            reason = row.get("reason") if row.get("reason") in PICK_REASONS else "other"
            reasons[reason] = reasons.get(reason, 0) + 1
        if not isinstance(ranked.get(lead), dict):
            no_list_row += 1
        for name, bucket in pick_buckets(row, ranked.get(lead)).items():
            if bucket is not None:
                cell = counts[name].setdefault(bucket, [0, 0])
                cell[0] += verdict_ in GOOD_PICKS
                cell[1] += 1
    signals = {name: {**pick_verdict(counts[name]), "n": sum(n for _, n in counts[name].values()),
                      "groups": _shown(counts[name])} for name in PICK_SIGNALS}
    said = [n for n, s in signals.items() if s["verdict"] != TOO_FEW]
    tally_ = f"{judged} judged leads in the last {PICK_WINDOW_DAYS} days ({good} good picks, {judged - good} wrong)"
    if said:
        headline = f"Enough verdicts for {len(said)} of {len(PICK_SIGNALS)} signals: {tally_}."
    else:
        headline = (f"Not enough verdicts yet: {tally_}, and a signal needs {PICK_MIN_SIGNAL} "
                    f"with two groups of {PICK_MIN_GROUP}.")
    return {
        "available": True, "enough": bool(said), "headline": headline,
        "counts": {"verdict_rows": read, "lead_days": lead_days, "judged": judged, "good": good, "wrong": judged - good,
                   "no_list_row": no_list_row},
        "by_verdict": dict(sorted(by_verdict.items())),
        "wrong_reasons": dict(sorted(reasons.items(), key=lambda kv: (-kv[1], kv[0]))),
        "signals": signals,
        "not_read": list(unread),
        "thresholds": {"interval": "Wilson 95%", "min_group": PICK_MIN_GROUP, "min_signal": PICK_MIN_SIGNAL,
                       "flat_needs_group": PICK_SOLID_GROUP, "flat_gap_points": round(FLAT_GAP * 100),
                       "window_days": PICK_WINDOW_DAYS},
    }


def render_picks(picks: Optional[Dict[str, Any]]) -> str:
    """The operator picks section of the report, on its own."""
    lines = ["", "Operator picks (Today's five, judged by the operator). A separate reading:"]
    lines += [f"  {text}" for text in PICK_CAVEATS]
    if not picks or not picks.get("available"):
        lines.append(f"  Not available yet: {(picks or {}).get('why', 'not read')}.")
        return "\n".join(lines)
    c, t = picks["counts"], picks["thresholds"]
    lines.append(f"  {picks['headline']}")
    lines.append(f"  Verdict rows read: {c['verdict_rows']}, on {c['lead_days']} lead-days. A lead counts once, by its newest verdict.")
    lines.append("  Good pick means worked or no time. By verdict: "
                 + (", ".join(f"{k} {n}" for k, n in picks["by_verdict"].items()) or "none") + ".")
    lines.append("  Wrong picks by reason: " + (", ".join(f"{k} {n}" for k, n in picks["wrong_reasons"].items()) or "none") + ".")
    if c["no_list_row"]:
        lines.append(f"  {c['no_list_row']} judged leads had no ranked list row read for their day: fit, type, value and county unknown for them.")
    for item in picks["not_read"]:
        lines.append(f"  Not read this run: {item}.")
    lines.append("  Signals:")
    for name, s in picks["signals"].items():
        lines.append(f"    {name}: {s['verdict']} ({s['why']})")
        for group, (g, n, low, high) in s["groups"].items():
            span = f", 95% range {round(low * 100)} to {round(high * 100)}%" if low is not None else ""
            lines.append(f"      {group}: {g} good picks of {n}{span}")
    lines.append(f"  Rules: {t['interval']} ranges; a group needs {t['min_group']} judged leads and a signal {t['min_signal']}; "
                 f"'does not separate' needs groups of {t['flat_needs_group']} within {t['flat_gap_points']} points; "
                 f"verdicts from the last {t['window_days']} days.")
    return "\n".join(lines)


# ── plain text ───────────────────────────────────────────────────────────

def where_to_edit(suggestion: Dict[str, Any]) -> str:
    if suggestion["signal"] == "fit_label" and suggestion["group"].startswith("foreclosure"):
        return f"{WEIGHT_PLACE}; {FORECLOSURE_LINE}"
    if suggestion["signal"] == "fit_label":
        return WEIGHT_PLACE
    return (f"no weight exists for {suggestion['signal']}; it would be a new factor in the same function, {SCORE_LINE}")


def render(notes: Dict[str, Any]) -> str:
    """The operator's report. The first line says whether there is enough data."""
    lines = [notes["headline"], ""]
    c = notes["cohort"]
    lines.append(f"As of {notes['as_of']}. Shadow only: nothing here changes the ranking.")
    lines.append(f"Tracked leads read: {c['tracked']}. Rated: {c['rated']}. "
                 f"Finishing their window in the next 30 days: {c['finishing_in_30_days']}.")
    for lane, n in (notes.get("lanes") or {}).items():
        lines.append(f"  {lane} leads from lane outcomes: {n['tracked']} tracked, {n['rated']} rated, {n['good']} good.")
    lines += ["", "Outcomes by tier (a lead counts once):"]
    lines += [f"  {tier}: {n}" for tier, n in notes["tiers"].items()] or ["  none"]
    if notes["early_not_used"]:
        lines += ["", "Early results, window still open, not used for any verdict:"]
        lines += [f"  {k}: {n}" for k, n in notes["early_not_used"].items()]
    lines += ["", "Signals:"]
    for name, s in notes["signals"].items():
        lines.append(f"  {name}: {s['verdict']} ({s['why']}); {s['basis']}")
        for group, (g, n, low, high) in s["groups"].items():
            span = f", 95% range {round(low * 100)} to {round(high * 100)}%" if low is not None else ""
            lines.append(f"    {group}: {g} good of {n}{span}")
    lines += ["", "Shadow ranking:"]
    if not notes["suggest"]:
        lines.append("  No signal is called 'predicts', so the shadow ranking equals the current one. 0 of the top 25 would change.")
    else:
        for s in notes["suggest"]:
            lines.append(f"  {s['signal']} = {s['group']}: weight {s['direction']} by at most {round(s['step'] * 100)}%")
            lines.append(f"    edit by hand at: {where_to_edit(s)}")
        sh = notes.get("shadow") or {}
        if "changed" in sh:
            move = (f"; largest move is rank {sh['from_rank']} to rank {sh['to_rank']}" if sh.get("largest_move") else "")
            lines.append(f"  On the latest list ({sh['list_size']} leads) {sh['changed']} of the top {sh['top']} positions would change{move}.")
        else:
            lines.append(f"  Latest list not read: {sh.get('skip', 'unknown')}.")
    lines.append(f"  Changing a weight stays a human decision. The weights live in {WEIGHT_PLACE}.")
    lines.append("  That function is checked by text every day (check_safety_gates), so ship a change as a new migration.")
    lines += ["", "Could not judge:"]
    lines += [f"  {item}" for item in notes["not_judged"]]
    t = notes["thresholds"]
    lines += ["", f"Rules: {t['interval']} ranges; a group needs {t['min_group']} rated leads and a signal {t['min_signal']}; "
                  f"'does not predict' needs groups of {t['flat_needs_group']} within {t['flat_gap_points']} points; "
                  f"a lead is rated only {t['window_days_after_sale']} days after its last sale date."]
    return "\n".join(lines)
