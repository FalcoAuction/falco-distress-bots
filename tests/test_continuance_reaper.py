"""continuance_reaper: a sale moved to a future date puts a row graded
REJECT_FORECLOSED back in front of the grader, except a rejected staging row."""
import unittest
from datetime import date, timedelta
from unittest.mock import patch

from src.bots import _base
from src.bots import continuance_reaper_bot as reaper
from tests._fake_supabase import FakeClient

STAGING, LIVE = "homeowner_requests_staging", "homeowner_requests"
AHEAD = (date.today() + timedelta(days=12)).isoformat()
BEHIND = (date.today() - timedelta(days=12)).isoformat()


def graded(row_id, sale=AHEAD, **columns):
    return {"id": row_id, "trustee_sale_date": sale, "priority_score": 0,
            "phone_metadata": {"decision_engine": {"action": "REJECT_FORECLOSED"}, "kept": [1]}, **columns}


def run(staging=(), live=()):
    client = FakeClient(staging=staging, live=live)
    with patch.object(reaper, "_supabase", return_value=client), patch.object(_base, "_supabase", return_value=None):
        result = reaper.ContinuanceReaperBot().run()
    return client, result


class RejectedRowsTests(unittest.TestCase):
    def test_a_rejected_staging_row_is_not_asked_for_and_not_written(self):
        client, result = run(staging=[graded("a", staging_status="rejected"), graded("b", staging_status="pending"),
                                      graded("c", staging_status=None), graded("d", staging_status="promoted")])
        self.assertEqual(client.written_ids(), ["b", "c", "d"])
        self.assertEqual(result["reaped"], 3)
        self.assertEqual(client.row("a"), graded("a", staging_status="rejected"))
        self.assertNotIn("a", [i for r in client.staging_reads() for i in r["ids"]], "the rejected row was downloaded")

    def test_a_rejected_row_that_reaches_the_reader_anyway_is_dropped(self):
        # in_play() is the same rule in code, for a database that ignored the filter.
        bot = reaper.ContinuanceReaperBot()
        client = FakeClient(staging=[graded("a", staging_status="rejected"), graded("b", staging_status="pending")])
        with patch.object(reaper, "live_only", lambda q: q):
            self.assertEqual([r["id"] for r in bot._candidates(client, STAGING)], ["b"])

    def test_the_live_table_is_read_without_the_status_column(self):
        # homeowner_requests has no staging_status: naming it there fails the read.
        client, result = run(live=[graded("live1"), graded("live2", sale=BEHIND)])
        read = next(r for r in client.reads if r["table"] == LIVE)
        self.assertNotIn("staging_status", read["select"])
        self.assertFalse([f for f in read["filters"] if "staging_status" in str(f)])
        self.assertEqual(client.written_ids(LIVE), ["live1"])
        self.assertEqual(result["status"], "ok")

    def test_what_a_reaped_row_keeps(self):
        client, _ = run(staging=[graded("b", staging_status="pending"), graded("past", sale=BEHIND, staging_status="pending")])
        row = client.row("b")
        self.assertIsNone(row["priority_score"])
        self.assertEqual(row["phone_metadata"]["kept"], [1])
        self.assertEqual(row["phone_metadata"]["decision_engine"]["continuance_previous_action"], "REJECT_FORECLOSED")
        self.assertEqual(client.row("past")["priority_score"], 0)


if __name__ == "__main__":
    unittest.main()
