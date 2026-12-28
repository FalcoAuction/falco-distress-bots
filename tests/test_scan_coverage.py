"""The enrichers that scan staging reach every row, a window at a time.

Five scanners used to read the first N rows by id on every run, so on a
table larger than N the rest was never worked. They now take the next N rows
after the row the last run finished (src/bots/_slim_read.py, WorkWindow) and
start over at the end of the table. Each test below runs the bot's real
run() against an in-memory table larger than one run's budget.

The second half covers the county readers that already used the rotating
window: rejected rows are no longer sent, and the cap on lookups is the same.

    python -m unittest tests.test_scan_coverage -v
"""

from __future__ import annotations

import copy
import json
import os
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

os.environ["NEXT_PUBLIC_SUPABASE_URL"] = ""
os.environ["SUPABASE_SERVICE_ROLE_KEY"] = ""
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from _fake_supabase import FakeClient, Query  # noqa: E402
from src.bots import (davidson_assessor_bot, davidson_parcels_bot, mortgage_estimator_bot,  # noqa: E402
                      owner_classifier_bot, phone_resolver_bot, probate_property_enricher_bot,
                      shelby_loan_value_bot, skip_trace_enricher_bot, stale_regrade_bot,
                      williamson_assessor_bot)
from src.bots._slim_read import WorkWindow, bounded_candidates, window_pages  # noqa: E402

STAGING = "homeowner_requests_staging"
LIVE = "homeowner_requests"
LIVE_ONLY = ("or", "staging_status.is.null,staging_status.neq.rejected")
REJECTED = (3, 6, 10)          # of ids 1 to 11
BUDGET = 4                     # rows a run, in place of 5,000


def rid(n):
    return f"{n:08d}-0000-0000-0000-000000000000"


def staged(n, status="pending", raw=None, meta=None, **columns):
    row = {"id": rid(n), "staging_status": status, "bot_source": "tn_public_notice", "county": "davidson",
           "distress_type": "PRE_FORECLOSURE", "property_address": f"{n} Main St, Nashville, TN 37201",
           "owner_name_records": "JOHN SMITH", "full_name": None, "property_value": None,
           "property_value_source": None, "mortgage_balance": None, "phone": None, "priority_score": None,
           "admin_notes": None, "trustee_sale_date": None,
           "raw_payload": {"body": "NOTICE", **(raw or {})}, "phone_metadata": {"other_bot": {"keep": "me"}, **(meta or {})}}
    row.update(columns)
    return row


class Killed(BaseException):
    """The process is stopped. Not an Exception, so no bot swallows it."""


class _Query(Query):
    def update(self, patch):
        self.client.note_write()
        return super().update(patch)

    def execute(self):
        if self.client.scans_fail and self.patch is None and self.order_by == "id":
            raise RuntimeError("statement timeout")
        return super().execute()


class Flaky(FakeClient):
    """FakeClient that can fail window reads, or stop at the Nth write."""

    scans_fail = False
    die_on_write = None
    writes = 0

    def note_write(self):
        self.writes += 1
        if self.writes == self.die_on_write:
            raise Killed()

    def table(self, name):
        return _Query(self, name)

    def rpc(self, name, args):
        self.note_write()
        return super().rpc(name, args)


def window_reads(client, table=STAGING):
    """The paged scans: ordered by id, not a read of named rows."""
    return [r for r in client.reads if r["table"] == table
            and not any(f[0] in ("in", "eq") for f in r["filters"])]


def writes_per_row(client):
    count = {}
    for u in client.updates:
        for i in u["ids"]:
            count[i] = count.get(i, 0) + 1
    for _, args in client.rpcs:
        for item in args.get("p_rows", []):
            count[item["id"]] = count.get(item["id"], 0) + 1
    return count


class InTempDir(unittest.TestCase):
    """Cursor files and the read log are written under the working directory."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.addCleanup(os.chdir, os.getcwd())
        os.chdir(folder.name)

    def cursor(self, name, table=STAGING):
        path = Path("data/candidate_cursors") / f"{name}-{table}.json"
        return json.loads(path.read_text())["after"] if path.exists() else "no file"


# ── The window itself ─────────────────────────────────────────────────────

class WorkWindowTests(InTempDir):
    def rows(self, n=9):
        return [{"id": rid(i), "staging_status": "rejected" if i in REJECTED else "pending"} for i in range(1, n + 1)]

    def window(self, client, **kw):
        return WorkWindow(client, STAGING, "id,staging_status", lambda r: True,
                          **{"name": "t", "max_rows": 4, "page_size": 2, "max_pages": 2, **kw})

    def test_cursor_does_not_move_until_rows_are_finished(self):
        client = FakeClient(self.rows())
        window = self.window(client)
        self.assertEqual([r["id"] for r in window.rows], [rid(1), rid(2), rid(4)])
        self.assertEqual(self.cursor("t"), "no file")
        self.assertEqual([r["id"] for r in window], [rid(1), rid(2), rid(4)])
        self.assertEqual(self.cursor("t"), rid(4))

    def test_a_run_stopped_part_way_goes_on_from_the_first_unfinished_row(self):
        client = FakeClient(self.rows())
        window = self.window(client, every=1)
        for row in window:
            if row["id"] == rid(2):
                break                       # row 2 was handed out but not finished
        self.assertEqual(self.cursor("t"), rid(1))
        self.assertEqual([r["id"] for r in self.window(client).rows], [rid(2), rid(4), rid(5)])

    def test_a_failed_page_leaves_the_cursor_where_it_was(self):
        client = Flaky(self.rows())
        list(self.window(client))
        before = self.cursor("t")
        client.scans_fail = True
        with self.assertRaises(RuntimeError):
            self.window(client)
        self.assertEqual(self.cursor("t"), before)

    def test_end_of_table_starts_over(self):
        client = FakeClient(self.rows())
        seen = []
        for _ in range(3):
            seen.append([r["id"] for r in self.window(client)])
        self.assertEqual(seen[0], [rid(1), rid(2), rid(4)])
        self.assertEqual(seen[1], [rid(5), rid(7), rid(8)])
        self.assertEqual(seen[2], [rid(9)])
        self.assertIsNone(self.cursor("t"))
        self.assertEqual([r["id"] for r in self.window(client)], seen[0])

    def test_refine_is_applied_to_every_page_and_the_plain_reader_still_saves(self):
        client = FakeClient(self.rows())
        got = bounded_candidates(client, STAGING, "id,staging_status", lambda r: True, name="p", max_rows=4,
                                 page_size=2, max_pages=2, refine=lambda q: q.neq("id", rid(1)))
        self.assertEqual([r["id"] for r in got], [rid(2), rid(4), rid(5)])
        self.assertTrue(all(("neq", "id", rid(1)) in r["filters"] for r in client.reads))
        self.assertEqual(self.cursor("p"), rid(5))

    def test_page_arithmetic_never_reads_more_than_the_budget(self):
        self.assertEqual(window_pages(5000), (1000, 5))
        self.assertEqual(window_pages(20000), (1000, 20))
        self.assertEqual(window_pages(3), (3, 1))
        self.assertEqual(window_pages(1500), (1000, 1))


# ── The five scanners ─────────────────────────────────────────────────────

SALE = {"shelby_arcgis": {"last_sale_price": 250000, "last_sale_date": "2018-06-15", "appraised": 320000}}
MAIL = {"shelby_arcgis": {"owner_mailing": "9 Beach Rd, Miami, FL 33101", "owner_state": "FL", "owner_zip": "33101"}}
PHONE = {"body": "Substitute Trustee sale. For information call (615) 555-0134."}
HOLD = {"decision_engine": {"action": "HOLD_FOR_DATA", "decided_at": "2026-12-01T00:00:00+00:00"}}

SCANNERS = {
    "mortgage_estimator": (mortgage_estimator_bot, "MortgageEstimatorBot", dict(raw=SALE)),
    "owner_classifier": (owner_classifier_bot, "OwnerClassifierBot", dict()),
    "skip_trace_enricher": (skip_trace_enricher_bot, "SkipTraceEnricherBot", dict(raw=MAIL)),
    "phone_resolver": (phone_resolver_bot, "PhoneResolverBot", dict(raw=PHONE)),
    "stale_regrade": (stale_regrade_bot, "StaleRegradeBot", dict(meta=HOLD, property_value=200000, priority_score=40)),
}
WRITE_CAPPED = ("mortgage_estimator", "owner_classifier", "skip_trace_enricher", "phone_resolver")


def table_of(name, n=11):
    """n rows that all need this scanner's work, three of them rejected."""
    kw = SCANNERS[name][2]
    return [staged(i, "rejected" if i in REJECTED else ("pending", "verified", "promoted")[i % 3], **copy.deepcopy(kw))
            for i in range(1, n + 1)]


def in_play_ids(n=11):
    return [rid(i) for i in range(1, n + 1) if i not in REJECTED]


def run(name, client, budget=BUDGET, **attrs):
    module, cls, _ = SCANNERS[name]
    with mock.patch.object(module, "_supabase", lambda: client), \
            mock.patch.multiple(getattr(module, cls), max_leads_per_run=budget, **attrs):
        return module.run()


def settled(client):
    """Table contents, without the one field that is a clock reading."""
    rows = copy.deepcopy(client.tables[STAGING])
    for row in rows:
        (row["phone_metadata"].get("decision_engine") or {}).pop("stale_regrade_at", None)
    return rows


class ScannerCoverageTests(InTempDir):
    def test_every_row_is_visited_once_a_cycle_and_no_run_reads_past_its_budget(self):
        for name in SCANNERS:
            with self.subTest(name):
                client = FakeClient(table_of(name))
                visited = []
                for _ in range(3):                      # 11 rows, 4 a run
                    client.reads.clear()
                    run(name, client)
                    scans = window_reads(client)
                    self.assertEqual(len(scans), 1, "one page a run at this budget")
                    self.assertLessEqual(scans[0]["rows"], BUDGET)
                    visited += scans[0]["ids"]
                self.assertEqual(sorted(visited), sorted(set(visited)), "a row was read twice in one cycle")
                self.assertEqual(sorted(visited), [rid(i) for i in range(1, 12)])
                self.assertEqual(writes_per_row(client), {i: 1 for i in in_play_ids()})
                self.assertIsNone(self.cursor(name), "the cycle ended at the end of the table")

    def test_the_old_read_stopped_at_the_budget_and_the_first_run_still_reads_those_rows(self):
        for name in SCANNERS:
            with self.subTest(name):
                client = FakeClient(table_of(name))
                run(name, client)
                self.assertEqual(window_reads(client)[0]["ids"], [rid(1), rid(2), rid(3), rid(4)])
                self.assertEqual(sorted(writes_per_row(client)), [rid(1), rid(2), rid(4)])

    def test_the_next_cycle_starts_at_the_first_row_and_writes_nothing_twice(self):
        for name in WRITE_CAPPED:
            with self.subTest(name):
                client = FakeClient(table_of(name))
                for _ in range(3):
                    run(name, client)
                client.reads.clear(), client.updates.clear(), client.rpcs.clear()
                run(name, client)
                self.assertEqual(window_reads(client)[0]["ids"], [rid(1), rid(2), rid(3), rid(4)])
                self.assertEqual(writes_per_row(client), {})

    def test_window_by_window_writes_what_one_pass_over_the_whole_table_writes(self):
        for name in SCANNERS:
            with self.subTest(name):
                one_pass = FakeClient(table_of(name))
                run(name, one_pass, budget=5000, **({"max_writes_per_run": 5000} if name in WRITE_CAPPED else {}))
                self.assertEqual(sorted(writes_per_row(one_pass)), in_play_ids())
                os.remove(Path("data/candidate_cursors") / f"{name}-{STAGING}.json")
                windowed = FakeClient(table_of(name))
                for _ in range(3):
                    run(name, windowed)
                self.assertEqual(settled(windowed), settled(one_pass))
                for i in in_play_ids():
                    self.assertEqual(windowed.row(i)["phone_metadata"]["other_bot"], {"keep": "me"})
                for i in REJECTED:
                    self.assertEqual(windowed.row(rid(i)), table_of(name)[i - 1], "a rejected row was written")

    def test_real_budget_is_five_pages_of_a_thousand(self):
        # 6,500 rows: the run reads 5,000 of them in five requests, as the
        # old read did, and the next run takes the 1,500 that were never read.
        rows = [staged(i, "rejected" if i % 4 == 0 else "pending") for i in range(1, 6501)]
        client = FakeClient(rows)
        self.assertEqual(owner_classifier_bot.OwnerClassifierBot.max_leads_per_run, 5000)
        with mock.patch.object(owner_classifier_bot, "_supabase", lambda: client):
            owner_classifier_bot.run()
            first = window_reads(client)
            client.reads.clear()
            owner_classifier_bot.run()
            second = window_reads(client)
        self.assertEqual([r["rows"] for r in first], [1000] * 5)
        self.assertEqual(first[0]["ids"][0], rid(1))
        # The first run stopped at its write cap, so the second goes on from
        # the row after its last write and still reads at most 5,000.
        self.assertLessEqual(sum(r["rows"] for r in second), 5000)
        self.assertGreater(second[0]["ids"][0], rid(1))
        self.assertEqual(max(writes_per_row(client).values()), 1)

    def test_budgets_are_the_ones_the_old_code_had(self):
        for name in WRITE_CAPPED:
            self.assertEqual(getattr(SCANNERS[name][0], SCANNERS[name][1]).max_leads_per_run, 5000, name)
        self.assertEqual(stale_regrade_bot.StaleRegradeBot.max_leads_per_run, 20000)

    def test_filters_the_old_scans_sent_are_still_sent(self):
        client = FakeClient(table_of("skip_trace_enricher"))
        run("skip_trace_enricher", client)
        self.assertIn(("not.is", "property_address", "null"), window_reads(client)[0]["filters"])
        client = FakeClient(table_of("stale_regrade"))
        run("stale_regrade", client)
        self.assertIn(("not.is", "priority_score", "null"), window_reads(client)[0]["filters"])
        # Keyset, not offset: the second window is "id greater than".
        run("stale_regrade", client)
        self.assertIn("gt", [f[0] for f in window_reads(client)[-1]["filters"]])

    def test_owner_classifier_takes_a_row_with_either_name_as_the_two_old_queries_did(self):
        rows = [staged(1), staged(2, owner_name_records=None, full_name="ACME HOLDINGS LLC"),
                staged(3, owner_name_records=None, full_name=None)]
        client = FakeClient(rows)
        run("owner_classifier", client)
        self.assertEqual(sorted(writes_per_row(client)), [rid(1), rid(2)])
        klass, _ = owner_classifier_bot.classify_owner("ACME HOLDINGS LLC")
        self.assertEqual(client.row(rid(2))["phone_metadata"]["owner_class"], klass)


class ScannerResumeTests(InTempDir):
    def test_a_failed_read_changes_nothing_and_the_next_run_reads_the_same_window(self):
        for name in SCANNERS:
            with self.subTest(name):
                client = Flaky(table_of(name))
                run(name, client)
                before = self.cursor(name)
                client.scans_fail = True
                client.updates.clear(), client.rpcs.clear()
                run(name, client)
                self.assertEqual(writes_per_row(client), {})
                self.assertEqual(self.cursor(name), before)
                client.scans_fail = False
                client.reads.clear()
                run(name, client)
                self.assertEqual(window_reads(client)[0]["ids"], [rid(5), rid(6), rid(7), rid(8)])

    def test_a_run_killed_between_writes_loses_no_row(self):
        for name in SCANNERS:
            with self.subTest(name):
                client = Flaky(table_of(name))
                client.die_on_write = 2
                with self.assertRaises(Killed):
                    run(name, client)
                self.assertEqual(sorted(writes_per_row(client)), [rid(1)])
                for _ in range(4):
                    run(name, client)
                self.assertEqual(writes_per_row(client), {i: 1 for i in in_play_ids()})

    def test_the_write_cap_stops_the_window_and_the_next_run_goes_on_from_there(self):
        for name in WRITE_CAPPED:
            with self.subTest(name):
                client = FakeClient(table_of(name))
                per_run = []
                for _ in range(8):
                    before = sum(writes_per_row(client).values())
                    client.reads.clear()
                    run(name, client, max_writes_per_run=2)
                    per_run.append(sum(writes_per_row(client).values()) - before)
                    self.assertLessEqual(sum(r["rows"] for r in window_reads(client)), BUDGET)
                self.assertLessEqual(max(per_run), 2)
                self.assertEqual(per_run[:4], [2, 2, 2, 2])
                self.assertEqual(writes_per_row(client), {i: 1 for i in in_play_ids()})

    def test_write_cap_default(self):
        for name in WRITE_CAPPED:
            self.assertEqual(getattr(SCANNERS[name][0], SCANNERS[name][1]).max_writes_per_run, 500, name)

    def test_phone_resolver_reads_no_payload_past_the_row_it_stopped_at(self):
        client = FakeClient(table_of("phone_resolver", 250), max_rows=1000)
        run("phone_resolver", client, budget=250, max_writes_per_run=3)
        self.assertEqual(sum(writes_per_row(client).values()), 3)
        self.assertLessEqual(len(client.heavy_ids("raw_payload")), 100)


# ── County readers: rejected rows are not sent, the lookup cap is the same ──

def davidson_row(n, status):
    return staged(n, status, county="davidson")


def county_callers():
    """(label, read the candidates, the cap on lookups, rows that are eligible)."""
    def da(client):
        return [r for r in davidson_assessor_bot.DavidsonAssessorBot()._candidate_leads(client)
                if r["__table__"] == STAGING]

    def wa(client):
        return [r for r in williamson_assessor_bot.WilliamsonAssessorBot()._candidates(client)
                if r["__table__"] == STAGING]

    def probate(client):
        return probate_property_enricher_bot.ProbatePropertyEnricherBot()._candidates_of(client, "PRE_FORECLOSURE")

    return [
        ("davidson_assessor", da, 75, lambda n, s: staged(n, s, county="davidson")),
        ("williamson_assessor", wa, 100, lambda n, s: staged(n, s, county="williamson")),
        ("davidson_parcels", lambda c: davidson_parcels_bot.DavidsonParcelsBot()._candidates(c), 200,
         lambda n, s: staged(n, s, county="davidson")),
        ("shelby_loan_value", lambda c: shelby_loan_value_bot.ShelbyLoanValueBot()._candidates(c), 15,
         lambda n, s: staged(n, s, county="shelby")),
        ("probate_property_enricher", probate, 20,
         lambda n, s: staged(n, s, property_address=None, full_name="JOHN SMITH")),
    ]


class CountyReaderTests(InTempDir):
    def mixed(self, make, n):
        return [make(i, "rejected" if i % 4 == 0 else ("pending", "verified", "promoted")[i % 3]) for i in range(1, n + 1)]

    def test_window_pages_ask_for_rows_in_play_only(self):
        for label, read, _, make in county_callers():
            with self.subTest(label):
                client = FakeClient(self.mixed(make, 40), [{"id": rid(900), "county": "davidson", "property_value": 1}])
                read(client)
                pages = [r for r in window_reads(client) if "lte" not in [f[0] for f in r["filters"]]]
                self.assertTrue(pages)
                for page in pages:
                    self.assertIn(LIVE_ONLY, page["filters"])
                    self.assertFalse([i for i in page["ids"] if client.row(i)["staging_status"] == "rejected"])
                # The live table has no staging_status: it is asked as before.
                for page in window_reads(client, LIVE):
                    self.assertNotIn(LIVE_ONLY, page["filters"])

    def test_lookup_cap_is_unchanged(self):
        self.assertEqual(shelby_loan_value_bot.ShelbyLoanValueBot.max_fetch_per_run, 15)
        for label, read, cap, make in county_callers():
            with self.subTest(label):
                client = FakeClient(self.mixed(make, 1200), max_rows=1000)
                got = read(client)
                self.assertEqual(len(got), cap)
                self.assertFalse([r for r in got if client.row(r["id"])["staging_status"] == "rejected"])
                # And never more rows read than the window allowed before: 8 pages of 250.
                self.assertLessEqual(sum(r["rows"] for r in window_reads(client)), 2000)

    def test_same_candidates_as_before_on_a_mixed_table_inside_one_window(self):
        for label, read, cap, make in county_callers():
            with self.subTest(label):
                rows = self.mixed(make, min(cap, 60) - 2)
                with mock.patch("src.bots._slim_read.live_only", lambda q: q):
                    before = sorted(r["id"] for r in read(FakeClient(rows)))
                for path in Path("data/candidate_cursors").glob("*.json"):
                    path.unlink()
                after = sorted(r["id"] for r in read(FakeClient(rows)))
                self.assertEqual(after, before)
                self.assertEqual(after, sorted(r["id"] for r in rows if r["staging_status"] != "rejected"))

    def test_davidson_parcels_writes_are_identical_on_a_mixed_table(self):
        rows = self.mixed(davidson_row, 30)

        def answer(url, **kw):
            wanted = kw["data"]["where"]
            features = [{"attributes": {"PropAddr": f"{n} MAIN ST", "Owner": "SMITH, JOHN", "TotlAppr": 100000 + n,
                                        "STANPAR": f"P{n}", "OwnDate": 1531717200000}}
                        for n in range(1, 31) if f"'{n} MAIN ST'" in wanted]
            return mock.Mock(status_code=200, json=lambda: {"features": features})

        def run_once(patch_live_only):
            client = FakeClient(rows)
            bot = davidson_parcels_bot.DavidsonParcelsBot()
            fetch = mock.Mock(side_effect=answer)
            stack = [mock.patch.object(davidson_parcels_bot, "_supabase", lambda: client),
                     mock.patch.object(bot, "fetch", fetch),
                     mock.patch.object(bot, "_report_health")]
            if patch_live_only:
                stack.append(mock.patch("src.bots._slim_read.live_only", lambda q: q))
            for p in stack:
                p.start()
            try:
                bot.run()
            finally:
                for p in reversed(stack):
                    p.stop()
            for path in Path("data/candidate_cursors").glob("*.json"):
                path.unlink()
            sent = [copy.deepcopy(item) for _, args in client.rpcs for item in args["p_rows"]]
            for item in sent:
                item["meta_patch"].pop("metro_parcel_checked")
                item.pop("property_value_as_of", None)
            return sorted(sent, key=lambda i: i["id"]), fetch.call_count

        before, lookups_before = run_once(True)
        after, lookups_after = run_once(False)
        self.assertEqual(after, before)
        self.assertEqual(lookups_after, lookups_before)
        self.assertEqual([i["id"] for i in after], [r["id"] for r in rows if r["staging_status"] != "rejected"])


if __name__ == "__main__":
    unittest.main()
