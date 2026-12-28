"""New leads first, and how far each scanner has walked.

The five rotating scanners take a full cycle (about 12 runs) to come back to
a row, so a lead staged today could wait days. With FALCO_NEW_LEAD_LANE=1 a
run first takes rows staged in the last 48 hours that the scanner has not
been handed yet (src/bots/_slim_read.py, _RecentPass), inside the same row
and write budgets, without moving the rotation cursor.

The second half covers the counts saved with the cursor and with the run
(bot_run_health notes.scan), which the CRM's Data health page shows.

    python -m unittest tests.test_scan_priority -v
"""

from __future__ import annotations

import copy
import json
import os
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

os.environ["NEXT_PUBLIC_SUPABASE_URL"] = ""
os.environ["SUPABASE_SERVICE_ROLE_KEY"] = ""
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from _fake_supabase import FakeClient  # noqa: E402
from test_scan_coverage import (BUDGET, REJECTED, SCANNERS, STAGING, WRITE_CAPPED, Flaky, InTempDir,  # noqa: E402
                                rid, run, table_of, writes_per_row)
from src.bots import _base, _slim_read  # noqa: E402
from src.bots._slim_read import SCAN_STATS, WorkWindow  # noqa: E402

LANE_ON = mock.patch.dict(os.environ, {"FALCO_NEW_LEAD_LANE": "1"})
OLD = "2026-01-05T12:00:00+00:00"


def hours_ago(h):
    return (datetime.now(timezone.utc) - timedelta(hours=h)).isoformat()


def aged(rows, fresh):
    """Every row staged long ago, except {row number: hours ago}."""
    for n, row in enumerate(rows, 1):
        row["staged_at"] = hours_ago(fresh[n]) if n in fresh else OLD
    return rows


def recent_reads(client):
    return [r for r in client.reads if r["table"] == STAGING and any(f[1] == "staged_at" for f in r["filters"])]


def rotation_reads(client):
    return [r for r in client.reads if r["table"] == STAGING
            and not any(f[0] in ("in", "eq") or f[1] == "staged_at" for f in r["filters"])]


def light(n, fresh=None, rejected=()):
    return aged([{"id": rid(i), "staging_status": "rejected" if i in rejected else "pending"}
                 for i in range(1, n + 1)], fresh or {})


class LaneCase(InTempDir):
    def setUp(self):
        super().setUp()
        SCAN_STATS.clear()

    def file(self, name, table=STAGING, suffix=""):
        path = Path("data/candidate_cursors") / f"{name}-{table}{suffix}.json"
        return json.loads(path.read_text()) if path.exists() else None

    def window(self, client, **kw):
        return WorkWindow(client, STAGING, "id,staging_status", lambda r: True,
                          **{"name": "t", "max_rows": 4, "page_size": 4, "max_pages": 1, **kw})


# ── The pass itself ───────────────────────────────────────────────────────

class RecentPassTests(LaneCase):
    def test_off_unless_the_switch_is_set_and_then_nothing_asks_by_staged_at(self):
        client = FakeClient(light(9, {8: 1}))
        self.assertEqual([r["id"] for r in self.window(client)], [rid(1), rid(2), rid(3), rid(4)])
        self.assertEqual(recent_reads(client), [])
        self.assertIsNone(self.file("t", suffix="-recent"))

    @LANE_ON
    def test_new_rows_come_first_oldest_first_and_the_rotation_reads_that_many_fewer(self):
        client = FakeClient(light(9, {8: 1, 9: 3, 7: 60}))
        window = self.window(client)
        self.assertEqual([r["id"] for r in window.rows], [rid(9), rid(8), rid(1), rid(2)])
        self.assertNotIn("staged_at", window.rows[0])
        self.assertEqual(sum(r["rows"] for r in recent_reads(client) + rotation_reads(client)), 4)
        self.assertLessEqual(len(recent_reads(client)), 2)

    @LANE_ON
    def test_never_more_than_half_the_budget_and_the_rest_wait_for_the_next_run(self):
        client = FakeClient(light(9, {5: 1, 6: 2, 7: 3, 8: 4, 9: 5}))
        handed = []
        for _ in range(3):
            window = self.window(client)
            handed.append([r["id"] for r in window])
        self.assertEqual(handed[0], [rid(9), rid(8), rid(1), rid(2)])
        self.assertEqual(handed[1], [rid(7), rid(6), rid(3), rid(4)])
        # One new row left, so the rotation reads three: 5, 6 and 7. Row 5 was
        # just handed out as new and is not handed out again.
        self.assertEqual(handed[2], [rid(5), rid(6), rid(7)])

    @LANE_ON
    def test_the_rotation_cursor_is_not_moved_by_new_rows(self):
        client = FakeClient(light(9, {8: 1, 9: 3}))
        window = self.window(client, every=1)
        for row in window:
            if row["id"] == rid(8):
                break                               # stopped inside the new rows
        window.save()
        self.assertIsNone(self.file("t")["after"])
        self.assertEqual(self.file("t", suffix="-recent")["id"], rid(9))
        # Next run: the unfinished new row again, then the rotation from the start.
        self.assertEqual([r["id"] for r in self.window(client).rows], [rid(8), rid(1), rid(2), rid(3)])

    @LANE_ON
    def test_a_row_is_not_handed_out_twice_in_one_run(self):
        client = FakeClient(light(9, {2: 1}))
        window = self.window(client)
        self.assertEqual([r["id"] for r in window.rows], [rid(2), rid(1), rid(3)])
        list(window)
        self.assertEqual(self.file("t")["after"], rid(3))

    @LANE_ON
    def test_a_new_row_is_handed_out_once_across_runs(self):
        client = FakeClient(light(9, {8: 1}))
        first = [r["id"] for r in self.window(client)]
        client.reads.clear()
        second = [r["id"] for r in self.window(client)]
        self.assertEqual(first, [rid(8), rid(1), rid(2), rid(3)])
        self.assertEqual(second, [rid(4), rid(5), rid(6), rid(7)])
        self.assertEqual(sum(r["rows"] for r in recent_reads(client)), 0)

    @LANE_ON
    def test_rows_staged_in_one_insert_share_a_timestamp_and_none_is_skipped(self):
        rows = light(9)
        same = hours_ago(2)
        for n in (3, 4, 5, 6, 7):
            rows[n - 1]["staged_at"] = same
        rows[8]["staged_at"] = hours_ago(1)
        client = FakeClient(rows)
        new = []
        for _ in range(4):
            window = self.window(client)
            new.append([r["id"] for r in window.rows[:len(window._recent.rows)]])
            list(window)
        self.assertEqual(new, [[rid(3), rid(4)], [rid(5), rid(6)], [rid(7), rid(9)], []])

    @LANE_ON
    def test_rejected_new_rows_are_passed_not_handed_out(self):
        client = FakeClient(light(9, {8: 2, 9: 1}, rejected=(8,)))
        window = self.window(client)
        self.assertEqual([r["id"] for r in window.rows], [rid(9), rid(1), rid(2)])
        list(window)
        self.assertEqual(self.file("t", suffix="-recent")["id"], rid(9))

    @LANE_ON
    def test_refine_is_applied_to_the_new_rows_too(self):
        client = FakeClient(light(9, {8: 2, 9: 1}))
        window = self.window(client, refine=lambda q: q.neq("id", rid(8)))
        self.assertEqual(window.rows[0]["id"], rid(9))
        self.assertTrue(all(("neq", "id", rid(8)) in r["filters"] for r in recent_reads(client)))

    @LANE_ON
    def test_a_failed_read_of_new_rows_leaves_the_rotation_running(self):
        client = FakeClient(light(9, {8: 1}))
        with mock.patch.object(_slim_read, "_RecentPass", side_effect=RuntimeError("statement timeout")):
            window = self.window(client)
        self.assertEqual([r["id"] for r in window], [rid(1), rid(2), rid(3), rid(4)])
        self.assertEqual(self.file("t")["after"], rid(4))

    @LANE_ON
    def test_a_cursor_older_than_the_window_starts_at_the_window_again(self):
        Path("data/candidate_cursors").mkdir(parents=True)
        (Path("data/candidate_cursors") / f"t-{STAGING}-recent.json").write_text(
            json.dumps({"staged_at": OLD, "id": rid(1)}))
        client = FakeClient(light(9, {8: 1, 7: 49}))
        self.assertEqual(self.window(client).rows[0]["id"], rid(8))
        self.assertEqual([f for f in recent_reads(client)[0]["filters"] if f[1] == "staged_at"][0][0], "gte")

    @LANE_ON
    def test_the_live_table_has_no_new_row_pass(self):
        client = FakeClient([], [{"id": rid(1), "staged_at": hours_ago(1)}])
        WorkWindow(client, "homeowner_requests", "id", lambda r: True, name="t", max_rows=4, page_size=4, max_pages=1)
        self.assertEqual([r for r in client.reads if any(f[1] == "staged_at" for f in r["filters"])], [])


# ── The five scanners ─────────────────────────────────────────────────────

class ScannerLaneTests(LaneCase):
    def table(self, name, fresh, n=12):
        return aged(table_of(name, n), fresh)

    @LANE_ON
    def test_a_lead_staged_today_is_worked_in_the_first_run_and_once_in_the_cycle(self):
        for name in SCANNERS:
            with self.subTest(name):
                client = FakeClient(self.table(name, {9: 1, 12: 2}))
                run(name, client)
                self.assertEqual(sorted(writes_per_row(client)), [rid(1), rid(2), rid(9), rid(12)])
                self.assertLessEqual(sum(r["rows"] for r in recent_reads(client) + rotation_reads(client)), BUDGET)
                self.assertEqual(self.file(name)["after"], rid(2), "the rotation moved by its own rows only")
                for _ in range(4):
                    client.reads.clear()
                    run(name, client)
                    self.assertLessEqual(sum(r["rows"] for r in recent_reads(client) + rotation_reads(client)), BUDGET)
                self.assertEqual(writes_per_row(client), {rid(i): 1 for i in range(1, 13) if i not in REJECTED})

    @LANE_ON
    def test_a_new_lead_inside_the_rotation_window_is_written_once(self):
        for name in SCANNERS:
            with self.subTest(name):
                client = FakeClient(self.table(name, {2: 1}))
                run(name, client)
                self.assertEqual(writes_per_row(client), {rid(1): 1, rid(2): 1})

    @LANE_ON
    def test_new_leads_count_against_the_write_cap(self):
        for name in WRITE_CAPPED:
            with self.subTest(name):
                client = FakeClient(self.table(name, {9: 1, 12: 2}))
                run(name, client, max_writes_per_run=1)
                self.assertEqual(sorted(writes_per_row(client)), [rid(12)])
                self.assertIsNone(self.file(name)["after"])
                run(name, client, max_writes_per_run=1)
                self.assertEqual(sorted(writes_per_row(client)), [rid(9), rid(12)])
                for _ in range(12):
                    run(name, client, max_writes_per_run=1)
                self.assertEqual(writes_per_row(client), {rid(i): 1 for i in range(1, 13) if i not in REJECTED})

    def test_with_the_switch_off_the_scanners_ask_nothing_new(self):
        for name in SCANNERS:
            with self.subTest(name):
                client = FakeClient(self.table(name, {9: 1}))
                run(name, client)
                self.assertEqual(recent_reads(client), [])
                self.assertEqual(sorted(writes_per_row(client)), [rid(1), rid(2), rid(4)])


# ── Counts for the coverage card ──────────────────────────────────────────

class CycleCountTests(LaneCase):
    def test_rows_passed_are_counted_and_a_finished_pass_records_the_table_size(self):
        client = FakeClient(light(9))
        seen = []
        for _ in range(3):
            list(self.window(client))
            seen.append(self.file("t"))
        self.assertEqual(seen[0], {"after": rid(4), "cycle_rows": 4, "last_cycle_rows": None})
        self.assertEqual(seen[1], {"after": rid(8), "cycle_rows": 8, "last_cycle_rows": None})
        self.assertEqual(seen[2], {"after": None, "cycle_rows": 0, "last_cycle_rows": 9})
        self.assertEqual(SCAN_STATS["t"], {"after": None, "at_end": True, "read": 1, "passed": 1, "cycle_rows": 0,
                                           "last_cycle_rows": 9, "new_read": 0, "new_passed": 0})

    def test_a_run_stopped_part_way_counts_only_the_rows_it_finished(self):
        client = FakeClient(light(9, rejected=(2,)))
        window = self.window(client, every=1)
        for row in window:
            if row["id"] == rid(4):
                break
        self.assertEqual(self.file("t"), {"after": rid(3), "cycle_rows": 3, "last_cycle_rows": None})
        self.assertEqual(SCAN_STATS["t"]["passed"], 3)
        self.assertFalse(SCAN_STATS["t"]["at_end"])

    def test_a_save_before_any_row_is_finished_is_not_the_end_of_the_table(self):
        client = FakeClient(light(9))
        self.window(client).save()
        self.assertEqual(self.file("t"), {"after": None, "cycle_rows": 0, "last_cycle_rows": None})
        self.assertFalse(SCAN_STATS["t"]["at_end"])

    def test_a_cursor_file_from_before_the_counts_is_not_guessed_at(self):
        Path("data/candidate_cursors").mkdir(parents=True)
        (Path("data/candidate_cursors") / f"t-{STAGING}.json").write_text(json.dumps({"after": rid(4)}))
        client = FakeClient(light(9))
        list(self.window(client))
        self.assertEqual(self.file("t"), {"after": rid(8), "cycle_rows": None, "last_cycle_rows": None})
        list(self.window(client))
        # The part pass is not recorded as the table size; the next pass is counted whole.
        self.assertEqual(self.file("t"), {"after": None, "cycle_rows": 0, "last_cycle_rows": None})
        for _ in range(3):
            list(self.window(client))
        self.assertEqual(self.file("t"), {"after": None, "cycle_rows": 0, "last_cycle_rows": 9})

    def test_the_plain_reader_saves_the_same_counts(self):
        client = FakeClient(light(9))
        _slim_read.bounded_candidates(client, STAGING, "id,staging_status", lambda r: True, name="p", max_rows=4,
                                      page_size=4, max_pages=1)
        self.assertEqual(self.file("p"), {"after": rid(4), "cycle_rows": 4, "last_cycle_rows": None})

    def test_a_window_on_the_live_table_is_not_reported_as_the_staging_scan(self):
        client = FakeClient([], [{"id": rid(1)}])
        list(WorkWindow(client, "homeowner_requests", "id", lambda r: True, name="t", max_rows=4, page_size=4,
                        max_pages=1))
        self.assertNotIn("t", SCAN_STATS)

    def test_a_failed_staging_read_leaves_no_figures_from_an_earlier_window(self):
        client = Flaky(light(9))
        list(self.window(client))
        client.scans_fail = True
        with self.assertRaises(RuntimeError):
            self.window(client)
        self.assertNotIn("t", SCAN_STATS)

    @LANE_ON
    def test_new_rows_are_counted_apart_from_the_rotation(self):
        client = FakeClient(light(9, {8: 1, 9: 3}))
        list(self.window(client))
        self.assertEqual(SCAN_STATS["t"], {"after": rid(2), "at_end": False, "read": 2, "passed": 2, "cycle_rows": 2,
                                           "last_cycle_rows": None, "new_read": 2, "new_passed": 2})


class RunNotesTests(LaneCase):
    KEYS = {"after", "at_end", "read", "passed", "cycle_rows", "last_cycle_rows", "new_read", "new_passed", "written"}

    def test_each_scanner_saves_its_position_with_the_run_and_nothing_about_people(self):
        for name in SCANNERS:
            with self.subTest(name):
                client = FakeClient(table_of(name))
                with mock.patch.object(_base, "_supabase", lambda: client):
                    run(name, client)
                table, row = client.inserts[-1]
                self.assertEqual((table, row["bot_source"]), ("bot_run_health", name))
                scan = row["notes"]["scan"]
                self.assertEqual(set(scan), self.KEYS)
                self.assertEqual((scan["after"], scan["passed"], scan["cycle_rows"], scan["written"]),
                                 (rid(4), 4, 4, 3))
                self.assertNotIn("scan", (client.inserts[0][1].get("notes") or {}), "the running row has no figures yet")

    def test_a_run_whose_staging_read_failed_saves_no_position(self):
        client = Flaky(table_of("owner_classifier"))
        client.scans_fail = True
        with mock.patch.object(_base, "_supabase", lambda: client):
            run("owner_classifier", client)
        self.assertNotIn("scan", client.inserts[-1][1].get("notes") or {})


if __name__ == "__main__":
    unittest.main()
