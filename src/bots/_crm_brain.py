"""What the CRM brain may read and what it may say. Pure: no network.

The model ranks leads the pre-trace check already cleared, and writes a
hand-check note for research tasks the free-source worker could not finish.
It never changes a card, a route, a queue or a row. Everything it is shown
is already on the lead's card or its research attempt; phones and emails are
left out. Its answer is checked here before anything is stored: a lead it
was not shown is dropped, a lead it skipped keeps its deadline order.
"""
from __future__ import annotations

from datetime import date
from typing import Any, Dict, Iterable, List, Optional

VERSION = 1

# Dollars per million tokens (input, output). A model missing here cannot be
# costed, so the job refuses to run on it rather than run uncapped.
PRICES = {"claude-opus-5-5": (4.0, 20.0), "claude-sonnet-5-5": (2.0, 10.0), "claude-haiku-5-5": (0.1, 0.5)}
CACHE_WRITE, CACHE_READ = 1.25, 0.1

RANK_SYSTEM = (
    "You help one licensed Tennessee auctioneer decide which property owners to call first today. "
    "Each lead below has passed a rules-based check and is cleared for a first contact attempt. "
    "Rank every lead from first call to last. Weigh how soon the deadline is, how much equity the stated value "
    "and known debt leave, how firmly the owner and the sale date are confirmed, and anything on the lead that "
    "makes a sale by auction unlikely. Use only the facts given for each lead. Do not add facts, do not guess at "
    "debt, value or motivation, and do not drop a lead. For each lead write one plain sentence, under 30 words, "
    "saying why it sits where it does, naming the specific fact that decided it. Then write a headline of at most "
    "two sentences for the morning: what today's list looks like and where to start. No dashes used as "
    "punctuation, no sales language."
)

NOTE_SYSTEM = (
    "You help one licensed Tennessee auctioneer finish research on held leads. An automated worker has already "
    "read every free public source it is permitted to use for each lead below and could not settle the fact that "
    "holds the lead back. For each lead, say in plain words: the one fact still missing, where a person would "
    "look for it (the specific county office, record type or document, not a paid data vendor), and what they "
    "would need to see for the hold to clear. If the evidence already saved for the lead appears to answer the "
    "question, set evidence_may_answer to true and say which saved item and why; a person will check it, you are "
    "not clearing anything. Use only what is given. If you cannot tell what is missing, say so. Keep each field "
    "under 40 words. No dashes used as punctuation."
)

RANK_SCHEMA = {
    "type": "object",
    "properties": {
        "headline": {"type": "string"},
        "ranked": {"type": "array", "items": {
            "type": "object",
            "properties": {"lead_id": {"type": "string"}, "why": {"type": "string"}},
            "required": ["lead_id", "why"], "additionalProperties": False}},
    },
    "required": ["headline", "ranked"], "additionalProperties": False,
}

NOTE_SCHEMA = {
    "type": "object",
    "properties": {
        "notes": {"type": "array", "items": {
            "type": "object",
            "properties": {"lead_id": {"type": "string"}, "missing_fact": {"type": "string"},
                           "where_to_look": {"type": "string"}, "clears_when": {"type": "string"},
                           "evidence_may_answer": {"type": "boolean"}, "evidence_basis": {"type": "string"}},
            "required": ["lead_id", "missing_fact", "where_to_look", "clears_when", "evidence_may_answer",
                         "evidence_basis"],
            "additionalProperties": False}},
    },
    "required": ["notes"], "additionalProperties": False,
}


def _d(value: Any) -> Dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _text(value: Any, limit: int = 400) -> str:
    return " ".join(str(value or "").split())[:limit]


def cost_usd(model: str, usage: Any) -> float:
    """Dollars for one response's usage block (object or dict)."""
    def n(key: str) -> int:
        v = usage.get(key) if isinstance(usage, dict) else getattr(usage, key, 0)
        return int(v or 0)
    price_in, price_out = PRICES[model]
    tokens_in = n("input_tokens") + n("cache_creation_input_tokens") * CACHE_WRITE + n("cache_read_input_tokens") * CACHE_READ
    return round((tokens_in * price_in + n("output_tokens") * price_out) / 1_000_000, 4)


def cleared(row: Dict[str, Any]) -> bool:
    """A first-trace card the pre-trace check queued for tracing now."""
    return _d(row.get("pilot_review")).get("route") == "first_trace_review" and _d(row.get("pretrace_check")).get("queue") == "trace_now"


def lead_facts(row: Dict[str, Any]) -> Dict[str, Any]:
    """What the model sees for one cleared lead. Card and check facts only."""
    card, check = _d(row.get("pilot_review")), _d(row.get("pretrace_check"))
    asset, event, econ, avail = _d(card.get("asset")), _d(card.get("event")), _d(card.get("economics")), _d(card.get("availability"))
    facts = {
        "lead_id": row["id"], "lane": card.get("lane"), "county": row.get("county") or card.get("county"),
        "address": asset.get("address"), "owner": card.get("owner_names") or _d(card.get("decider")).get("name"),
        "event": _text(event.get("what")), "deadline": check.get("deadline"), "days_left": check.get("days_left"),
        "date_confirmed_on": check.get("date_confirmed_on"), "owner_record_date": check.get("owner_record_date"),
        "value": econ.get("value"), "value_is_estimate": econ.get("value_is_estimate"),
        "known_debt": econ.get("known_debt"), "money": check.get("money"),
        "listing_status": check.get("listing_status"), "unverified": check.get("fact_to_verify"),
        "notes": [f.get("reason") for f in check.get("other_findings") or [] if isinstance(f, dict)],
        "conflicts": avail.get("conflicts"),
    }
    return {k: v for k, v in facts.items() if v not in (None, "", [], {})}


def deadline_order(rows: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Soonest dated deadline first, then the larger value. The order used to
    choose who is sent to the model and to place anyone it leaves out."""
    def key(row: Dict[str, Any]):
        check, econ = _d(row.get("pretrace_check")), _d(_d(row.get("pilot_review")).get("economics"))
        days = check.get("days_left")
        try:
            value = float(econ.get("value") or 0)
        except (TypeError, ValueError):
            value = 0.0
        return (0, days) if isinstance(days, int) and days >= 0 else (1, 0), -value, str(row.get("id"))
    return sorted(rows, key=key)


def checked_ranking(answer: Any, shown: List[Dict[str, Any]]) -> Dict[str, Any]:
    """The model's ranking, limited to leads it was shown, each once. Leads it
    left out follow in the order they were sent."""
    answer = _d(answer)
    ids = [f["lead_id"] for f in shown]
    allowed, seen, ranked = set(ids), set(), []
    for item in answer.get("ranked") or []:
        lead_id = _d(item).get("lead_id")
        if lead_id in allowed and lead_id not in seen:
            seen.add(lead_id)
            ranked.append({"lead_id": lead_id, "why": _text(_d(item).get("why"), 300), "by": "model"})
    dropped = len(answer.get("ranked") or []) - len(ranked)
    for lead_id in ids:
        if lead_id not in seen:
            ranked.append({"lead_id": lead_id, "why": "Not placed by the model. Kept in deadline order.", "by": "deadline_order"})
    for i, item in enumerate(ranked, 1):
        item["rank"] = i
    return {"headline": _text(answer.get("headline"), 500), "ranked": ranked, "rejected": dropped}


def changes(ranked: List[Dict[str, Any]], shown: List[Dict[str, Any]], previous: Any, today: date) -> Dict[str, Any]:
    """New, gone and closing-this-week, worked out from the lists themselves
    and not by the model."""
    by_id = {f["lead_id"]: f for f in shown}
    before = {str(_d(i).get("lead_id")) for i in _d(previous).get("ranked") or []}
    now = set(by_id)

    def line(lead_id: str) -> Dict[str, Any]:
        f = by_id[lead_id]
        return {"lead_id": lead_id, "address": f.get("address"), "county": f.get("county"), "lane": f.get("lane"),
                "deadline": f.get("deadline"), "days_left": f.get("days_left")}
    order = [i["lead_id"] for i in ranked]
    closing = sorted((line(i) for i in order if isinstance(by_id[i].get("days_left"), int) and 0 <= by_id[i]["days_left"] <= 7),
                     key=lambda x: x["days_left"])
    return {"day": today.isoformat(),
            "new": [line(i) for i in order if i not in before] if before else [],
            "gone": sorted(before - now) if before else [],
            "first_run": not before, "closing_this_week": closing}


def task_facts(row: Dict[str, Any], attempt: Any) -> Dict[str, Any]:
    """What the model sees for one unfinished research task: the card's hold
    and the worker's own record of what it read."""
    card = _d(row.get("pilot_review"))
    asset, event, decider, avail = _d(card.get("asset")), _d(card.get("event")), _d(card.get("decider")), _d(card.get("availability"))
    attempt = _d(attempt)
    research = {k: v for k, v in _d(attempt.get("research")).items() if k not in ("before", "after", "lead_id")}
    facts = {
        "lead_id": row["id"], "lane": card.get("lane"), "county": row.get("county") or card.get("county"),
        "address": asset.get("address"), "parcel": asset.get("parcel"), "asset_tie": asset.get("tie"),
        "event": _text(event.get("what")), "event_status": event.get("status"),
        "named_party": decider.get("name"), "named_party_role": decider.get("role"), "named_party_basis": decider.get("basis"),
        "hold": card.get("route_reason"), "verify_next": avail.get("verify_next"), "conflicts": avail.get("conflicts"),
        "worker_result": attempt.get("reason"), "worker_read": research,
    }
    return {k: v for k, v in facts.items() if v not in (None, "", [], {})}


def checked_notes(answer: Any, shown: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Notes for leads the model was shown, one each."""
    allowed, seen, out = {f["lead_id"] for f in shown}, set(), []
    for item in _d(answer).get("notes") or []:
        item = _d(item)
        lead_id = item.get("lead_id")
        if lead_id in allowed and lead_id not in seen:
            seen.add(lead_id)
            out.append({"lead_id": lead_id, "missing_fact": _text(item.get("missing_fact")),
                        "where_to_look": _text(item.get("where_to_look")), "clears_when": _text(item.get("clears_when")),
                        "evidence_may_answer": item.get("evidence_may_answer") is True,
                        "evidence_basis": _text(item.get("evidence_basis"))})
    return out


def month_start(today: date) -> str:
    return today.replace(day=1).isoformat()


def over_cap(spent: float, cap: float, reserve: float) -> Optional[str]:
    """Why the job may not spend, or None. `reserve` is the most one run can cost."""
    if cap <= 0:
        return "monthly_cap_is_zero"
    if spent + reserve > cap:
        return "monthly_cap_reached"
    return None
