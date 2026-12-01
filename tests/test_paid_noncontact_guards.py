"""The spend switches also cover grading, property research, and optional AI copy."""
import ast
import json
import os
import unittest
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Dict, Optional
from unittest.mock import Mock, patch

from src.bots import _paid, decision_engine_bot as decision
from src.enrichment import attom_client, attom_enricher


def controls(rows):
    client = Mock()
    client.table.return_value.select.return_value.eq.return_value.execute.return_value = SimpleNamespace(data=rows)
    return client


class PaidNoncontactTests(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.stack.enter_context(patch.dict(os.environ, {"FALCO_PAID_DATA_ENABLED": "1"}))
        self.stack.enter_context(patch("socket.socket.connect", side_effect=AssertionError("network forbidden")))
        self.stack.enter_context(patch("requests.sessions.Session.request", side_effect=AssertionError("network forbidden")))

    def test_noncontact_switch_fails_closed_without_trace_clearance(self):
        for rows in (None, [], {}, [None], [{"enabled": False}], [{"enabled": "true"}],
                     [{"enabled": 1}], [{"enabled": True}, {"enabled": True}]):
            with self.subTest(rows=rows), self.assertRaises(_paid.PaidLookupBlocked):
                _paid.require_paid_data(controls(rows))
        client = controls([{"enabled": True}])
        _paid.require_paid_data(client)
        client.table.assert_called_once_with("automation_controls")
        client.table.return_value.select.assert_called_once_with("enabled")
        client.table.return_value.select.return_value.eq.assert_called_once_with("name", "paid_data")
        client.rpc.assert_not_called()

    def test_db_outage_and_switch_revocation_deny_noncontact_spend(self):
        client = controls([{"enabled": True}])
        client.table.side_effect = RuntimeError("unavailable")
        with self.assertRaisesRegex(_paid.PaidLookupBlocked, "paid_control_unavailable"):
            _paid.require_paid_data(client)
        client = controls([{"enabled": True}])
        def revoke():
            os.environ["FALCO_PAID_DATA_ENABLED"] = "0"
            return SimpleNamespace(data=[{"enabled": True}])
        client.table.return_value.select.return_value.eq.return_value.execute.side_effect = revoke
        with self.assertRaises(_paid.PaidLookupBlocked):
            _paid.require_paid_data(client)

    def test_decision_engine_parks_for_db_off_without_health_or_openai_io(self):
        bot = decision.DecisionEngineBot()
        with patch.object(decision, "_supabase", return_value=controls([{"enabled": False}])), \
                patch.object(bot, "_report_health") as health, patch.object(decision, "OpenAI") as sdk:
            self.assertEqual(bot.run()["status"], "parked_paid_data")
            health.assert_not_called()
            sdk.assert_not_called()
        self.assertIn("decision_engine", _paid.PAID_BOTS)

    def test_runner_counts_parked_decision_engine_as_complete(self):
        from src.bots._run_new import run_pipeline
        with patch.dict(os.environ, {"FALCO_PAID_DATA_ENABLED": "0"}):
            run = Mock(side_effect=AssertionError("must not run"))
            result = run_pipeline([("decision_engine", run)], budget_seconds=500,
                                  reserve_seconds=0, critical={"decision_engine"}, summary_path=None)
            self.assertEqual(result["bots"][0]["status"], "parked_paid_data")
            self.assertEqual(result["critical_incomplete"], [])
            run.assert_not_called()

    def test_decision_direct_call_and_fallback_recheck_db_switch(self):
        bot, client = decision.DecisionEngineBot(), controls([{"enabled": True}])
        bot._client = Mock()
        bot._client.chat.completions.create.return_value = SimpleNamespace(choices=[], usage=None)
        client.table.return_value.select.return_value.eq.return_value.execute.side_effect = [
            SimpleNamespace(data=[{"enabled": True}]), SimpleNamespace(data=[{"enabled": False}])]
        with patch("src.bots._base._supabase", return_value=client):
            with self.assertRaises(_paid.PaidLookupBlocked):
                bot._llm_decide({})
        self.assertEqual(bot._client.chat.completions.create.call_count, 1)
        self.assertEqual(bot._llm_calls, 1)
        with patch.dict(os.environ, {"FALCO_PAID_DATA_ENABLED": "0"}), \
                self.assertRaises(_paid.PaidLookupBlocked):
            bot._call_llm("test", True)
        self.assertEqual(bot._client.chat.completions.create.call_count, 1)

    def test_openai_sdk_cannot_retry_behind_the_guard(self):
        with patch.dict(os.environ, {"OPENAI_API_KEY": "unused"}), patch.object(decision, "OpenAI") as sdk:
            self.assertTrue(decision.DecisionEngineBot()._ensure_client())
            sdk.assert_called_once_with(api_key="unused", max_retries=0)

    def test_attom_direct_and_entrypoint_park_before_any_io_when_off(self):
        with patch.dict(os.environ, {"FALCO_PAID_DATA_ENABLED": "0", "FALCO_ATTOM_API_KEY": "unused"}), \
                patch("src.bots._base._supabase") as db, patch.object(attom_enricher, "query_database") as query, \
                patch("requests.get") as get:
            client = attom_client.AttomClient("unused")
            with self.assertRaisesRegex(attom_client.AttomError, "NONRETRY.*paid_data_disabled"):
                client.property_detail(address1="1 Main St", address2="Nashville, TN")
            self.assertEqual(client.call_count, 0)
            self.assertEqual(attom_enricher.run()["skipped_paid_data_disabled"], 1)
            db.assert_not_called()
            query.assert_not_called()
            get.assert_not_called()

    def test_attom_db_off_does_not_touch_legacy_records(self):
        with patch("src.bots._base._supabase", return_value=controls([{"enabled": False}])), \
                patch.object(attom_enricher, "query_database") as query, patch("requests.get") as get:
            self.assertEqual(attom_enricher.run()["skipped_paid_data_disabled"], 1)
            query.assert_not_called()
            get.assert_not_called()

    def test_attom_retry_rechecks_db_without_conflating_property_and_trace(self):
        client = controls([{"enabled": True}])
        client.table.return_value.select.return_value.eq.return_value.execute.side_effect = [
            SimpleNamespace(data=[{"enabled": True}]), SimpleNamespace(data=[{"enabled": False}])]
        with patch("src.bots._base._supabase", return_value=client), patch("requests.get") as get, \
                patch.object(attom_client.time, "sleep"):
            get.return_value = SimpleNamespace(status_code=429, text="retry")
            attom = attom_client.AttomClient("unused")
            with self.assertRaisesRegex(attom_client.AttomError, "NONRETRY.*paid_data_disabled"):
                attom.property_detail(address1="1 Main St", address2="Nashville, TN")
            self.assertEqual(get.call_count, 1)
            self.assertEqual(attom.call_count, 1)
            client.rpc.assert_not_called()

    def test_pdf_ai_is_optional_and_direct_requests_cannot_bypass_switches(self):
        # The legacy module imports a missing enrichment.streetview module.
        # Execute its real narrative functions independently of PDF/render imports.
        path = Path(__file__).resolve().parents[1] / "src/packaging/pdf_builder.py"
        tree = ast.parse(path.read_text(encoding="utf-8"))
        names = {"_fmt_cur", "_fmt_pct", "_readiness_label", "_deterministic_narratives", "_ai_narratives", "generate_narratives"}
        functions = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name in names]
        functions += [node for node in tree.body if isinstance(node, ast.AnnAssign)
                      and isinstance(node.target, ast.Name) and node.target.id == "_READINESS_LABELS"]
        scope = {"os": os, "json": json, "Any": Any, "Dict": Dict, "Optional": Optional,
                 "paid_data_enabled": _paid.paid_data_enabled, "require_paid_data": _paid.require_paid_data}
        exec(compile(ast.Module(body=functions, type_ignores=[]), str(path), "exec"), scope)
        with patch.dict(os.environ, {"FALCO_PAID_DATA_ENABLED": "0", "FALCO_OPENAI_API_KEY": "unused"}), \
                patch("requests.post") as post:
            self.assertEqual(scope["generate_narratives"]({}), scope["_deterministic_narratives"]({}))
            with self.assertRaises(_paid.PaidLookupBlocked):
                scope["_ai_narratives"]({}, "unused", "test")
            post.assert_not_called()
        with patch("src.bots._base._supabase", return_value=controls([{"enabled": False}])), \
                patch.dict(os.environ, {"FALCO_OPENAI_API_KEY": "unused"}), patch("requests.post") as post:
            self.assertEqual(scope["generate_narratives"]({}), scope["_deterministic_narratives"]({}))
            post.assert_not_called()


if __name__ == "__main__":
    unittest.main()
