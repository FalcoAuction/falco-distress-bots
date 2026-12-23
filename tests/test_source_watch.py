"""A source that breaks is noticed the same day, and the notice itself is recorded."""

import csv
import io
import os
import tempfile
import unittest
import zipfile
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import patch

os.environ["NEXT_PUBLIC_SUPABASE_URL"] = ""
os.environ["SUPABASE_SERVICE_ROLE_KEY"] = ""

from src.bots import _alert, _hamilton_assessor_file as county  # noqa: E402

NOW = datetime(2026, 12, 23, 12, tzinfo=timezone.utc)      # a Wednesday
SUMMARY = {"finished_at": "x", "bots": []}


def export(rows=10, columns=None, status=200, stamp="Sat, 19 Dec 2026 10:00:00 GMT"):
    columns = columns or list(county.COLUMNS)
    out = io.StringIO()
    w = csv.writer(out)
    w.writerow(columns)
    for i in range(rows):
        w.writerow(["1" if c in ("MAP", "PARCEL") else str(i) for c in columns])
    data = io.BytesIO()
    with zipfile.ZipFile(data, "w") as z:
        z.writestr("a.csv", out.getvalue())
    return SimpleNamespace(status_code=status, content=data.getvalue(), headers={"Last-Modified": stamp} if stamp else {})


class SavedCopyTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        env = patch.dict(os.environ, {"FALCO_SOURCE_COPY_DIR": folder.name})
        env.start()
        self.addCleanup(env.stop)

    def test_a_good_file_is_used_and_kept(self):
        got = county.load_export(export(), NOW)
        self.assertEqual((got.problem, got.copied), (None, False))
        later = county.load_export(None, NOW + timedelta(days=3))
        self.assertEqual((later.content, later.stamp, later.copied), (got.content, got.stamp, True))

    def test_changed_columns_fall_back_and_name_the_columns(self):
        good = county.load_export(export(), NOW)
        changed = ["APPRAISAL" if c == "APPRAISED_VALUE" else c for c in county.COLUMNS]
        got = county.load_export(export(columns=changed), NOW)
        self.assertTrue(got.copied)
        self.assertEqual(got.content, good.content)
        self.assertEqual(got.problem, "layout_changed: Hamilton assessor columns missing: APPRAISED_VALUE; new: APPRAISAL")

    def test_a_cut_off_file_is_not_read_as_parcels_leaving_the_roll(self):
        county.load_export(export(100), NOW)
        got = county.load_export(export(60), NOW)
        self.assertTrue(got.copied)
        self.assertIn("incomplete: 60 parcels, 100", got.problem)
        self.assertFalse(county.load_export(export(95), NOW).copied)

    def test_no_copy_for_a_refusal_an_old_copy_or_a_damaged_one(self):
        county.load_export(export(), NOW)
        for status in (401, 403, 429):
            self.assertIsNone(county.load_export(export(status=status), NOW).content)
        self.assertIsNotNone(county.load_export(export(status=503), NOW).content)
        self.assertIsNone(county.load_export(None, NOW + timedelta(days=46)).content)
        with open(os.path.join(os.environ["FALCO_SOURCE_COPY_DIR"], "hamilton_assessor.zip"), "ab") as f:
            f.write(b"x")
        self.assertIsNone(county.load_export(None, NOW).content)

    def test_a_copy_without_a_county_date_carries_the_day_it_was_saved(self):
        county.load_export(export(stamp=None), NOW)
        self.assertEqual(county.load_export(None, NOW + timedelta(days=9)).stamp, "Wed, 23 Dec 2026 12:00:00 +0000")

    def test_nothing_is_kept_unless_a_folder_is_set(self):
        with patch.dict(os.environ, {"FALCO_SOURCE_COPY_DIR": ""}):
            self.assertIsNotNone(county.load_export(export(), NOW).content)
        self.assertEqual(os.listdir(os.environ["FALCO_SOURCE_COPY_DIR"]), [])


def runs(bot, counts, status="ok", **over):
    """Newest first, two a day."""
    return [{"bot_source": bot, "status": status, "fetched_count": n, "staged_count": 1,
             "started_at": (NOW - timedelta(hours=12 * i)).isoformat(), **(over if i == 0 else {})}
            for i, n in enumerate(counts)]


def alerts(rows):
    return _alert.build_alerts(rows, SUMMARY, now=NOW, acknowledged={}, expected={}, parked=frozenset())


class RuleTests(unittest.TestCase):
    def test_two_low_reads_alert_and_one_does_not(self):
        self.assertIn("volume_drop", alerts(runs("a", [10, 12] + [100] * 20)))
        self.assertNotIn("volume_drop", alerts(runs("a", [10, 100] + [100] * 20)))
        self.assertNotIn("volume_drop", alerts(runs("a", [1, 1] + [10] * 20)))
        self.assertNotIn("volume_drop", alerts(runs("a", [1, 1] + [100] * 5)))

    def test_a_normal_weekend_is_not_a_drop(self):
        days = [NOW - timedelta(days=3, hours=12 * i) for i in range(50)]     # newest is a Sunday
        weekly = [{"bot_source": "court", "status": "ok", "staged_count": 1, "started_at": d.isoformat(),
                   "fetched_count": 8 if d.weekday() >= 5 else 100} for d in days]
        self.assertNotIn("volume_drop", alerts(weekly))
        self.assertIn("volume_drop", alerts(runs("court", [8, 8] + [100] * 48)))

    def test_a_layout_change_alerts_the_first_time(self):
        out = alerts([
            {**runs("roll", [0])[0], "status": "failed", "error_message": "layout_changed: columns missing: X"},
            *runs("roll", [90, 90])[1:]])
        self.assertEqual(out["layout_changed"], ["roll: layout_changed: columns missing: X"])
        self.assertNotIn("failed_twice", out)

    def test_a_job_that_reads_rows_but_adds_none_is_not_called_empty(self):
        self.assertNotIn("zero_streak", alerts(runs("reparse", [23895] * 8, status="zero_yield")))
        self.assertIn("zero_streak", alerts(runs("reparse", [0] * 8, status="zero_yield")))

    def test_a_yearly_source_is_not_called_silent_by_a_30_day_window(self):
        rows = [{**r, "staged_count": 0} for r in runs("sale", [0] * 8, status="zero_yield")]
        for limit, loud in ((400, False), (14, True)):
            out = _alert.build_alerts(rows, SUMMARY, now=NOW, acknowledged={}, parked=frozenset(),
                                      expected={"sale": {"max_silent_days": limit}})
            self.assertEqual(("silent" in out, "zero_streak" in out), (loud, loud))

    def test_saved_copy_and_a_stopped_site_check_are_reported(self):
        self.assertEqual(alerts(runs("roll", [5], saved_copy="http_503; file dated 2026-12-19"))["saved_copy"],
                         ["roll: http_503; file dated 2026-12-19"])
        old = {**runs(_alert.WATCH_ROW, [0])[0], "started_at": (NOW - timedelta(hours=60)).isoformat()}
        self.assertIn("watcher", alerts([old]))
        self.assertNotIn("watcher", alerts(runs(_alert.WATCH_ROW, [0])))


class DeliveryTests(unittest.TestCase):
    def test_only_unseen_lines_are_new(self):
        before = {"frozen_source": ["land_lane"], "silent": ["a: last staged 9d ago (limit 7d)"]}
        now = {"frozen_source": ["land_lane", "codes"], "silent": ["a: last staged 10d ago (limit 7d)"]}
        self.assertEqual(_alert.new_alerts(now, before), ["frozen_source: codes"])
        self.assertEqual(len(_alert.new_alerts(now, None)), 3)

    def run_main(self, emailed, found):
        inserted, sent = [], []
        client = SimpleNamespace(table=lambda name: SimpleNamespace(
            insert=lambda row: inserted.append(row) or SimpleNamespace(execute=lambda: None)))
        with patch.object(_alert, "_supabase", return_value=client), patch.object(_alert, "load_rows", return_value=[]), \
                patch.object(_alert, "build_alerts", return_value=dict(found)), patch("builtins.print"), \
                patch.object(_alert, "load_scorecard", side_effect=lambda: ([], [])), \
                patch.object(_alert, "scorecard_section", return_value={}), \
                patch.object(_alert, "load_previous", return_value={"silent": ["a: 9d"]}), \
                patch.object(_alert, "send_email", side_effect=lambda s, t: sent.append(s) or emailed):
            return _alert.main([]), inserted, sent

    def test_an_undelivered_alert_is_recorded_as_failed(self):
        code, (row,), sent = self.run_main(False, {"silent": ["a: 10d", "b: 8d"]})
        self.assertEqual((code, row["status"], row["bot_source"]), (1, "failed", "pipeline_alert"))
        self.assertTrue(sent[0].startswith("FALCO pipeline: 1 new, 1 ongoing"))

    def test_a_clean_run_is_recorded_without_an_email(self):
        code, (row,), sent = self.run_main(False, {})
        self.assertEqual((code, row["status"], sent), (0, "ok", []))


if __name__ == "__main__":
    unittest.main()
