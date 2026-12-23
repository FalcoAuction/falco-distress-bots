"""Job logs and result files can be read by anyone: no lead contents in them."""

import json
import os
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

os.environ["NEXT_PUBLIC_SUPABASE_URL"] = ""
os.environ["SUPABASE_SERVICE_ROLE_KEY"] = ""
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.bots import _alert  # noqa: E402
from src.bots.held_research_worker import public_result  # noqa: E402


class PublicResultTests(unittest.TestCase):
    def test_ids_and_counts_only(self):
        result = {
            "discovered": 9, "write": True, "by_lane": {"cre": 9}, "source_unavailable": ["id-2"], "unread": [],
            "needs_attention": False, "priority_preview": [{"lead_id": "id-1", "owner": "SAMPLE ADA"}],
            "qualification": {"written": ["id-1"], "failed": [], "note": "SAMPLE ADA"},
            "results": [{"lead_id": "id-1", "status": "resolved", "reason": "qualification_rechecked",
                         "finish": {"ok": True, "patched": True, "reason": "SAMPLE ADA"},
                         "research": {"before": {"decider": {"name": "SAMPLE ADA"}, "asset": {"address": "1 Example Rd"}},
                                      "free_source_checks": [{"name": "SAMPLE ADA"}]}}, {"lead_id": "id-3"}]}
        out = public_result(result)
        text = json.dumps(out)
        self.assertNotIn("SAMPLE", text)
        self.assertNotIn("Example", text)
        self.assertEqual(out["qualification"], {"written": 1, "failed": 0})
        self.assertEqual(out["results"][0], {"lead_id": "id-1", "status": "resolved", "reason": "qualification_rechecked",
                                             "finish_ok": True, "patched": True, "source_checks": 1})


class RefusalTests(unittest.TestCase):
    def test_reason_never_repeats_the_service_message(self):
        cases = [(403, "You can only send testing emails to your own email address (person@example.com).", "no verified domain"),
                 (403, "The falco.llc domain is not verified.", "not verified in the Resend account"),
                 (401, "API key is invalid", "not valid"), (500, "person@example.com", "no known reason")]
        for code, message, expected in cases:
            res = SimpleNamespace(status_code=code, ok=False, json=lambda message=message: {"message": message})
            with mock.patch.dict(os.environ, {"RESEND_API_KEY": "k"}), mock.patch("requests.post", return_value=res), \
                    mock.patch("builtins.print") as printed:
                self.assertFalse(_alert.send_email("s", "t"))
            line = printed.call_args.args[0]
            self.assertIn(expected, line)
            self.assertNotIn("person@", line)


if __name__ == "__main__":
    unittest.main()
