import json
import os
import unittest
from datetime import date
from types import SimpleNamespace
from unittest.mock import patch

from src.bots import _crm_brain as brain
from src.bots import crm_brain_worker as worker

TODAY = date(2026, 12, 16)


def lead(i, days, value=200000, queue="trace_now", route="first_trace_review"):
    return {"id": f"L{i}", "county": "davidson",
            "pilot_review": {"route": route, "lane": "pre_foreclosure", "owner_names": [f"Owner {i}"],
                             "asset": {"address": f"{i} Main St"}, "event": {"what": "Trustee sale"},
                             "economics": {"value": value}, "availability": {}},
            "pretrace_check": {"queue": queue, "days_left": days, "deadline": "2026-12-30", "phone": "x"}}


class Query:
    def __init__(self, db, table):
        self.db, self.table, self.filters, self.window = db, table, [], None

    def select(self, *_a, **_k): return self
    def order(self, *_a, **_k): return self
    def limit(self, *_a, **_k): return self
    def gte(self, *_a, **_k): return self
    def eq(self, col, val): self.filters.append((col, val)); return self
    def in_(self, col, vals): self.filters.append((col, set(vals))); return self
    def range(self, a, b): self.window = (a, b); return self
    def insert(self, row): self.db.inserted.append((self.table, row)); return self

    def execute(self):
        if self.table not in self.db.tables:
            raise RuntimeError("no table")
        rows = self.db.tables[self.table]
        for col, val in self.filters:
            if col in ("id", "lead_id", "status", "kind"):
                rows = [r for r in rows if (r.get(col) in val if isinstance(val, set) else r.get(col) == val)]
        if self.window:
            rows = rows[self.window[0]:self.window[1] + 1]
        return SimpleNamespace(data=rows)


class DB:
    def __init__(self, **tables):
        self.tables, self.inserted = tables, []

    def table(self, name): return Query(self, name)


class LLM:
    def __init__(self, answers, stop="end_turn"):
        self.answers, self.calls, self.stop = list(answers), [], stop
        self.messages = self

    def create(self, **kw):
        self.calls.append(kw)
        return SimpleNamespace(stop_reason=self.stop, usage=SimpleNamespace(input_tokens=1000, output_tokens=500),
                               content=[SimpleNamespace(type="thinking"), SimpleNamespace(type="text", text=json.dumps(self.answers.pop(0)))])


class Rules(unittest.TestCase):
    def test_only_cleared_first_trace_leads_count(self):
        self.assertTrue(brain.cleared(lead(1, 5)))
        self.assertFalse(brain.cleared(lead(1, 5, queue="verify_first")))
        self.assertFalse(brain.cleared(lead(1, 5, route="research_hold")))

    def test_facts_leave_out_contact_details(self):
        row = lead(1, 5)
        row["pretrace_check"]["money"] = {"equity": "about $90,000"}
        text = json.dumps(brain.lead_facts(row))
        self.assertIn("1 Main St", text)
        self.assertIn("about $90,000", text)
        self.assertNotIn("phone", text)

    def test_deadline_order_puts_soonest_then_largest_first(self):
        rows = [lead(1, None), lead(2, 20), lead(3, 3, 100000), lead(4, 3, 400000), lead(5, -2)]
        self.assertEqual([r["id"] for r in brain.deadline_order(rows)], ["L4", "L3", "L2", "L1", "L5"])

    def test_ranking_drops_unknown_and_repeated_leads_and_keeps_the_rest(self):
        shown = [brain.lead_facts(lead(i, i)) for i in (1, 2, 3)]
        got = brain.checked_ranking({"headline": "h", "ranked": [
            {"lead_id": "L2", "why": "soon"}, {"lead_id": "ZZ", "why": "made up"}, {"lead_id": "L2", "why": "again"}]}, shown)
        self.assertEqual([(i["lead_id"], i["rank"], i["by"]) for i in got["ranked"]],
                         [("L2", 1, "model"), ("L1", 2, "deadline_order"), ("L3", 3, "deadline_order")])
        self.assertEqual(got["rejected"], 2)

    def test_malformed_answer_falls_back_to_deadline_order(self):
        shown = [brain.lead_facts(lead(i, i)) for i in (1, 2)]
        got = brain.checked_ranking("not an object", shown)
        self.assertEqual([i["lead_id"] for i in got["ranked"]], ["L1", "L2"])

    def test_changes_come_from_the_lists(self):
        shown = [brain.lead_facts(lead(1, 3)), brain.lead_facts(lead(2, 30))]
        ranked = brain.checked_ranking({"ranked": [{"lead_id": "L2", "why": "a"}, {"lead_id": "L1", "why": "b"}]}, shown)["ranked"]
        got = brain.changes(ranked, shown, {"ranked": [{"lead_id": "L2"}, {"lead_id": "L9"}]}, TODAY)
        self.assertEqual([i["lead_id"] for i in got["new"]], ["L1"])
        self.assertEqual(got["gone"], ["L9"])
        self.assertEqual([i["lead_id"] for i in got["closing_this_week"]], ["L1"])
        self.assertTrue(brain.changes(ranked, shown, None, TODAY)["first_run"])

    def test_notes_only_for_leads_shown(self):
        note = {"missing_fact": "m", "where_to_look": "w", "clears_when": "c", "evidence_may_answer": "yes", "evidence_basis": ""}
        got = brain.checked_notes({"notes": [{"lead_id": "L1", **note}, {"lead_id": "L7", **note}]}, [{"lead_id": "L1"}])
        self.assertEqual([n["lead_id"] for n in got], ["L1"])
        self.assertFalse(got[0]["evidence_may_answer"])     # only a real true counts

    def test_task_facts_drop_the_card_copies(self):
        row = {"id": "L1", "county": "knox", "pilot_review": {"lane": "probate", "route_reason": "No fiduciary named"}}
        got = brain.task_facts(row, {"reason": "free_sources_checked", "research": {"before": {"big": 1}, "checks": ["roll"]}})
        self.assertEqual(got["worker_read"], {"checks": ["roll"]})
        self.assertEqual(got["hold"], "No fiduciary named")

    def test_cost_and_cap(self):
        self.assertEqual(brain.cost_usd("claude-opus-5-5", {"input_tokens": 1_000_000, "output_tokens": 100_000}), 6.0)
        self.assertEqual(brain.over_cap(39.5, 40, 1), "monthly_cap_reached")
        self.assertIsNone(brain.over_cap(10, 40, 1))
        self.assertEqual(brain.over_cap(0, 0, 1), "monthly_cap_is_zero")


class Worker(unittest.TestCase):
    def db(self, **extra):
        tables = {worker.TABLE: [lead(1, 9), lead(2, 2), lead(3, 4, queue="verify_first")], worker.RUNS: [],
                  "held_research_tasks": [{"lead_id": "L3", "priority": 1, "status": "human_required"}],
                  "held_research_attempts": [{"id": 1, "lead_id": "L3", "result": {"reason": "unresolved"}}]}
        tables.update(extra)
        return DB(**tables)

    def answers(self):
        note = {"missing_fact": "m", "where_to_look": "w", "clears_when": "c", "evidence_may_answer": False, "evidence_basis": ""}
        return [{"headline": "Start with L2.", "ranked": [{"lead_id": "L2", "why": "Sale in 2 days."}, {"lead_id": "L1", "why": "Later."}]},
                {"notes": [{"lead_id": "L3", **note}]}]

    def test_off_without_the_switch(self):
        with patch.dict(os.environ, {"FALCO_BRAIN_ENABLED": ""}):
            llm = LLM([])
            self.assertEqual(worker.run(self.db(), llm, write=True, today=TODAY)["status"], "off")
            self.assertEqual(llm.calls, [])

    def test_preview_makes_no_request(self):
        with patch.dict(os.environ, {"FALCO_BRAIN_ENABLED": "1"}):
            llm, db = LLM([]), self.db()
            got = worker.run(db, llm, today=TODAY)
            self.assertEqual((got["status"], got["cleared"], got["tasks_sent"]), ("preview", 2, 1))
            self.assertEqual((llm.calls, db.inserted), ([], []))

    def test_no_run_table_means_no_spend(self):
        with patch.dict(os.environ, {"FALCO_BRAIN_ENABLED": "1"}):
            db, llm = self.db(), LLM([])
            del db.tables[worker.RUNS]
            self.assertEqual(worker.run(db, llm, write=True, today=TODAY)["status"], "off")
            self.assertEqual(llm.calls, [])

    def test_cap_stops_the_run(self):
        with patch.dict(os.environ, {"FALCO_BRAIN_ENABLED": "1", "FALCO_BRAIN_MONTHLY_USD": "5"}):
            llm = LLM([])
            got = worker.run(self.db(**{worker.RUNS: [{"cost_usd": 4.9}]}), llm, write=True, today=TODAY)
            self.assertEqual((got["status"], got["reason"]), ("off", "monthly_cap_reached"))
            self.assertEqual(llm.calls, [])

    def test_unpriced_model_is_refused(self):
        with patch.dict(os.environ, {"FALCO_BRAIN_ENABLED": "1", "FALCO_BRAIN_MODEL": "some-model"}):
            self.assertEqual(worker.run(self.db(), LLM([]), write=True, today=TODAY)["reason"], "model_has_no_price_so_no_cap")

    def test_write_stores_ranking_and_notes_and_nothing_on_leads(self):
        with patch.dict(os.environ, {"FALCO_BRAIN_ENABLED": "1"}):
            db, llm = self.db(), LLM(self.answers())
            got = worker.run(db, llm, write=True, today=TODAY)
        self.assertEqual(got["status"], "ok")
        self.assertEqual([t for t, _ in db.inserted], [worker.RUNS, worker.RUNS])
        ranking, notes = db.inserted[0][1], db.inserted[1][1]
        self.assertEqual([i["lead_id"] for i in ranking["output"]["ranked"]], ["L2", "L1"])
        self.assertEqual(ranking["output"]["leads"]["L2"]["address"], "2 Main St")
        self.assertEqual(notes["output"]["notes"][0]["lead_id"], "L3")
        self.assertEqual(ranking["cost_usd"], 0.014)
        sent = json.loads(llm.calls[0]["messages"][0]["content"])
        self.assertEqual([l["lead_id"] for l in sent["leads"]], ["L2", "L1"])
        self.assertEqual(llm.calls[0]["output_config"]["format"]["type"], "json_schema")
        self.assertNotIn("temperature", llm.calls[0])

    def test_cut_off_answer_records_the_spend_only(self):
        with patch.dict(os.environ, {"FALCO_BRAIN_ENABLED": "1", "FALCO_BRAIN_MAX_NOTES": "0"}):
            db, llm = self.db(), LLM(self.answers(), stop="max_tokens")
            got = worker.run(db, llm, write=True, today=TODAY)
        self.assertEqual((got["status"], got["ranking"]), ("partial", "stopped_max_tokens"))
        self.assertEqual(db.inserted[0][1]["output"], {"version": 1, "failed": "max_tokens"})


if __name__ == "__main__":
    unittest.main()
