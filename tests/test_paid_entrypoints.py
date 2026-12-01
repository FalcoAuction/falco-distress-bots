"""Direct paid-bot calls must not bypass the runner's spend/outreach gates."""
import os
import unittest
from pathlib import Path
from unittest.mock import patch

from src.bots import batchdata_skip_trace_bot as batch
from src.bots import enformion_skip_trace_bot as enformion
from src.bots import middle_tn_twilio_lookup_bot as lookup
from src.bots import middle_tn_dial_probe_bot as probe
from src.bots.middle_tn_skiptrace_bot import MiddleTnSkipTraceBot
from src.bots.boat_owner_skiptrace_bot import BoatOwnerSkiptraceBot
from src.bots.decision_engine_bot import DecisionEngineBot


class PaidEntrypointTests(unittest.TestCase):
    def test_direct_runs_and_inherited_runs_park_before_any_io(self):
        classes = (batch.BatchDataSkipTraceBot, MiddleTnSkipTraceBot,
                   enformion.EnformionSkipTraceBot, BoatOwnerSkiptraceBot,
                   lookup.MiddleTnTwilioLookupBot, DecisionEngineBot)
        for value in ("", "0", "false", "true"):
            for cls in classes:
                with self.subTest(flag=value, bot=cls.name), \
                        patch.dict(os.environ, {"FALCO_PAID_DATA_ENABLED": value}), \
                        patch.object(cls, "_report_health", side_effect=AssertionError("must not write health")), \
                        patch.object(cls, "_candidates", side_effect=AssertionError("must not read leads")), \
                        patch("requests.sessions.Session.request", side_effect=AssertionError("must not request")):
                    result = cls().run()
                    self.assertEqual(result["status"], "parked_paid_data")
                    self.assertEqual(result["fetched"], 0)

    def test_explicit_enable_reaches_existing_run_logic(self):
        # Stop before I/O: proves the opt-in works without querying or spending.
        for cls in (batch.BatchDataSkipTraceBot, enformion.EnformionSkipTraceBot,
                    lookup.MiddleTnTwilioLookupBot):
            with self.subTest(bot=cls.name), \
                    patch.dict(os.environ, {"FALCO_PAID_DATA_ENABLED": "1"}), \
                    patch.object(cls, "_report_health", side_effect=RuntimeError("reached enabled path")):
                with self.assertRaisesRegex(RuntimeError, "reached enabled path"):
                    cls().run()

    def test_paid_data_enable_never_authorizes_bulk_calls(self):
        for value in ("", "0", "1"):
            with self.subTest(flag=value), patch.dict(os.environ, {"FALCO_PAID_DATA_ENABLED": value}), \
                    patch.object(probe.MiddleTnDialProbeBot, "_report_health", side_effect=AssertionError("no writes")), \
                    patch.object(probe, "TwilioClient", side_effect=AssertionError("no calls")):
                self.assertEqual(probe.run()["status"], "parked_outreach")

    def test_retired_experiment_has_no_cron_and_no_executable_job(self):
        workflow = (Path(__file__).resolve().parents[1] / ".github/workflows/middle_tn_phone_validation.yml").read_text()
        self.assertNotIn("  schedule:", workflow)
        conditions = [line.strip() for line in workflow.splitlines() if line.strip().startswith("if:")]
        self.assertEqual(conditions, ["if: ${{ false }}"] * 3)


if __name__ == "__main__":
    unittest.main()
