"""Nightly CRM brain: rank the cleared leads, write the morning list, and
leave a hand-check note on research the free-source worker could not finish.

Off unless FALCO_BRAIN_ENABLED=1 and ANTHROPIC_API_KEY is set. Preview by
default; --write stores the run. Reads lead cards and research attempts,
writes only to crm_brain_runs. It changes no lead, card, route or queue, runs
no reader, buys no data and contacts no one. A monthly dollar cap is checked
against the runs already stored before any request is made.
"""
from __future__ import annotations

import argparse
import json
import os
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from ._base import _supabase
from . import _crm_brain as brain

TABLE = "homeowner_requests_staging"
RUNS = "crm_brain_runs"
MAX_TOKENS = 16000


def settings() -> Dict[str, Any]:
    return {"enabled": os.environ.get("FALCO_BRAIN_ENABLED") == "1",
            "model": os.environ.get("FALCO_BRAIN_MODEL") or "claude-opus-5-5",
            "cap": float(os.environ.get("FALCO_BRAIN_MONTHLY_USD") or 40),
            "max_leads": int(os.environ.get("FALCO_BRAIN_MAX_LEADS") or 60),
            "max_notes": int(os.environ.get("FALCO_BRAIN_MAX_NOTES") or 25)}


def cleared_rows(client) -> List[Dict[str, Any]]:
    """First-trace cards with their pre-trace check. Same indexed route
    filter as the worklist, read in pages."""
    rows, start = [], 0
    while True:
        page = (client.table(TABLE)
                .select("id,county,pilot_review:raw_payload->pilot_review,pretrace_check:raw_payload->pretrace_check")
                .eq("raw_payload->pilot_review->>route", "first_trace_review").order("id")
                .range(start, start + 199).execute().data) or []
        rows.extend(r for r in page if brain.cleared(r))
        if len(page) < 200:
            return rows
        start += 200


def research_tasks(client, limit: int) -> List[Dict[str, Any]]:
    """Unfinished research tasks, most urgent first, each with its card and
    the worker's latest attempt."""
    if limit <= 0:
        return []
    tasks = (client.table("held_research_tasks").select("lead_id,priority").eq("status", "human_required")
             .order("priority").order("lead_id").limit(limit).execute().data) or []
    ids = [t["lead_id"] for t in tasks]
    if not ids:
        return []
    cards = {r["id"]: r for r in (client.table(TABLE).select("id,county,pilot_review:raw_payload->pilot_review")
                                  .in_("id", ids).execute().data) or []}
    attempts: Dict[str, Any] = {}
    for a in (client.table("held_research_attempts").select("id,lead_id,result").in_("lead_id", ids)
              .order("id", desc=True).limit(limit * 4).execute().data) or []:
        attempts.setdefault(a["lead_id"], a.get("result"))
    return [brain.task_facts(cards[i], attempts.get(i)) for i in ids if i in cards and cards[i].get("pilot_review")]


def month_spend(client, today: date) -> float:
    rows = (client.table(RUNS).select("cost_usd").gte("day", brain.month_start(today)).limit(1000).execute().data) or []
    return round(sum(float(r.get("cost_usd") or 0) for r in rows), 4)


def previous_ranking(client) -> Optional[Dict[str, Any]]:
    rows = (client.table(RUNS).select("output").eq("kind", "ranking").order("id", desc=True).limit(1).execute().data) or []
    return rows[0].get("output") if rows else None


def ask(llm, model: str, system: str, schema: Dict[str, Any], payload: Any) -> Dict[str, Any]:
    """One request with a fixed answer shape. Returns the parsed answer and
    what it cost; raises on a refusal or a cut-off answer."""
    response = llm.messages.create(
        model=model, max_tokens=MAX_TOKENS, system=system, thinking={"type": "adaptive"},
        output_config={"effort": "medium", "format": {"type": "json_schema", "schema": schema}},
        messages=[{"role": "user", "content": json.dumps(payload, default=str, sort_keys=True)}])
    cost = brain.cost_usd(model, response.usage)
    usage = {"input_tokens": int(getattr(response.usage, "input_tokens", 0) or 0),
             "output_tokens": int(getattr(response.usage, "output_tokens", 0) or 0)}
    if response.stop_reason != "end_turn":
        return {"answer": None, "cost_usd": cost, "usage": usage, "stopped": str(response.stop_reason)}
    text = next((b.text for b in response.content if b.type == "text"), "")
    return {"answer": json.loads(text), "cost_usd": cost, "usage": usage, "stopped": None}


def store(client, kind: str, today: date, model: str, result: Dict[str, Any], output: Any) -> None:
    client.table(RUNS).insert({"day": today.isoformat(), "kind": kind, "model": model, "output": output,
                               "input_tokens": result["usage"]["input_tokens"],
                               "output_tokens": result["usage"]["output_tokens"],
                               "cost_usd": result["cost_usd"]}).execute()


def run(client=None, llm=None, *, write: bool = False, today: Optional[date] = None) -> Dict[str, Any]:
    cfg = settings()
    today = today or datetime.now(timezone.utc).date()
    out: Dict[str, Any] = {"day": today.isoformat(), "write": write, "model": cfg["model"], "status": "ok"}
    if not cfg["enabled"]:
        return {**out, "status": "off", "reason": "FALCO_BRAIN_ENABLED is not 1"}
    if cfg["model"] not in brain.PRICES:
        return {**out, "status": "off", "reason": "model_has_no_price_so_no_cap"}
    client = client or _supabase()
    if client is None:
        return {**out, "status": "off", "reason": "supabase_unavailable"}
    # Read the run table first: with no table there is nowhere to count spend.
    try:
        spent = month_spend(client, today)
    except Exception as exc:  # noqa: BLE001
        return {**out, "status": "off", "reason": f"run_table_unreadable:{type(exc).__name__}"}
    # Two requests at most; each can cost its whole answer plus its prompt.
    reserve = 2 * (MAX_TOKENS * brain.PRICES[cfg["model"]][1] + 150_000 * brain.PRICES[cfg["model"]][0]) / 1_000_000
    out.update(month_spent_usd=spent, monthly_cap_usd=cfg["cap"])
    blocked = brain.over_cap(spent, cfg["cap"], reserve)
    if blocked:
        return {**out, "status": "off", "reason": blocked}

    rows = brain.deadline_order(cleared_rows(client))
    shown = [brain.lead_facts(r) for r in rows[:cfg["max_leads"]]]
    tasks = research_tasks(client, cfg["max_notes"])
    out.update(cleared=len(rows), ranked_sent=len(shown), not_sent=max(0, len(rows) - len(shown)), tasks_sent=len(tasks))
    if not write:
        return {**out, "status": "preview", "reason": "no request made without --write"}
    if llm is None:
        if not os.environ.get("ANTHROPIC_API_KEY"):
            return {**out, "status": "off", "reason": "ANTHROPIC_API_KEY is not set"}
        import anthropic
        llm = anthropic.Anthropic()

    import anthropic as api
    cost = 0.0
    for kind, items, system, schema in (("ranking", shown, brain.RANK_SYSTEM, brain.RANK_SCHEMA),
                                        ("research_notes", tasks, brain.NOTE_SYSTEM, brain.NOTE_SCHEMA)):
        if not items:
            out[kind] = "nothing_to_send"
            continue
        try:
            result = ask(llm, cfg["model"], system, schema, {"today": today.isoformat(), "leads": items})
        except api.AuthenticationError:
            return {**out, "status": "failed", "reason": "api_key_rejected", "cost_usd": cost}
        except api.RateLimitError:
            return {**out, "status": "failed", "reason": "rate_limited", "cost_usd": cost}
        except api.APIStatusError as exc:
            return {**out, "status": "failed", "reason": f"api_status_{exc.status_code}", "cost_usd": cost}
        except api.APIConnectionError:
            return {**out, "status": "failed", "reason": "api_unreachable", "cost_usd": cost}
        except ValueError:
            return {**out, "status": "failed", "reason": f"{kind}_answer_not_json", "cost_usd": cost}
        cost += result["cost_usd"]
        if result["stopped"]:
            # Spend is recorded even when the answer is unusable.
            store(client, kind, today, cfg["model"], result, {"version": brain.VERSION, "failed": result["stopped"]})
            out[kind] = f"stopped_{result['stopped']}"
            out["status"] = "partial"
            continue
        if kind == "ranking":
            ranking = brain.checked_ranking(result["answer"], shown)
            output = {"version": brain.VERSION, **ranking,
                      "changes": brain.changes(ranking["ranked"], shown, previous_ranking(client), today),
                      "leads": {f["lead_id"]: {k: f.get(k) for k in ("address", "county", "lane", "owner", "deadline", "days_left")}
                                for f in shown},
                      "not_sent": out["not_sent"]}
            out[kind] = {"ranked": len(ranking["ranked"]), "rejected": ranking["rejected"]}
        else:
            notes = brain.checked_notes(result["answer"], tasks)
            output = {"version": brain.VERSION, "notes": notes,
                      "leads": {f["lead_id"]: {k: f.get(k) for k in ("address", "county", "lane", "hold")} for f in tasks}}
            out[kind] = {"notes": len(notes)}
        store(client, kind, today, cfg["model"], result, output)
    return {**out, "cost_usd": round(cost, 4)}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--write", action="store_true")
    parser.add_argument("--out")
    args = parser.parse_args()
    result = run(write=args.write)
    text = json.dumps(result, indent=2, default=str)
    if args.out:
        Path(args.out).write_text(text, encoding="utf-8")
    print(text)
    if result["status"] == "failed":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
