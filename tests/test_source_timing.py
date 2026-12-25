"""Source stopwatch: the event date map, the day arithmetic and the summary.

Every person, address and case in here is invented.
"""

import os
import unittest
from datetime import date, datetime, timezone
from types import SimpleNamespace
from unittest.mock import patch

os.environ["NEXT_PUBLIC_SUPABASE_URL"] = ""
os.environ["SUPABASE_SERVICE_ROLE_KEY"] = ""

from src.bots import _base, _run_new, _source_timing as st, source_timing_bot as bot  # noqa: E402
from tests._fake_supabase import FakeClient  # noqa: E402

# 9:00 Central on Tuesday 2026-12-15 (CST, UTC-6).
STAGED = datetime(2026, 12, 15, 15, 0, tzinfo=timezone.utc)
DAY = date(2026, 12, 15)


def lead(source, raw):
    return SimpleNamespace(bot_source=source, raw_payload=raw, pipeline_lead_key="k")


def ms(*parts):
    return int(datetime(*parts, tzinfo=timezone.utc).timestamp() * 1000)


class MapTests(unittest.TestCase):
    def test_each_mapped_source_reads_its_own_field(self):
        cases = {
            "memphis_daily_news": {"structured": {"date_of_first_public_notice": "12/01/2026"}},
            "hamilton_county_herald": {"first_publication_date": "2026-12-01", "publication_date": "2026-12-08"},
            "main_street_media": {"publication_date": "2026-12-01"},
            "court_notices": {"publication_date": "2026-12-01"},
            "hardeman_tax_notice": {"publication_date": "2026-12-01"},
            "shelby_substitute_trustee": {"recorded": "2026-12-01"},
            "davidson_register_index": {"recorded": "2026-12-01"},
            "mtn_lis_pendens_rod": {"extracted": {"filing_date": "2026-12-01"}},
            "bankruptcy_events": {"date_filed": "2026-12-01"},
            "court_rss": {"first_seen": "2026-12-01T18:00:00+00:00"},
            "fl_hillsborough_clerk": {"filed": "12/01/2026"},
            "fl_pinellas_clerk": {"filed": "2026-12-01"},
            "nashville_codes": {"nashville_codes": {"Date_Received": ms(2026, 12, 1)}},
            "memphis_codes": {"memphis_311": {"REPORTED_DATE": ms(2026, 12, 1, 15, 30)}},
            "chattanooga_codes": {"chattanooga_codes": {"date_entered": "2026-12-01T00:00:00.000"}},
            "johnson_city_bdsr": {"johnson_city_bdsr": {"opened_on": "2026-12-01", "meeting_on": "2026-12-20"}},
            "mtn_cities_codes": {"mt_juliet_issue_review": {"reported_on": "2026-12-01"}},
            "fl_code_enforcement": {"opened": "2026-12-01"},
            "davidson_demolition": {"davidson_demolition_permit": {"Date_Issued": ms(2026, 12, 1)}},
            "warn_notices": {"warn": {"posted": "2026-12-01", "effective": "2027-02-01"}},
            "fl_sunbiz": {"filed": "2026-12-01"},
        }
        for source, raw in cases.items():
            self.assertEqual(st.lag_days(source, raw, DAY), ("ok", 14), source)
        self.assertGreaterEqual(len(cases), 15)

    def test_a_sale_date_is_never_the_event(self):
        # Trustee lists print only the sale date; the weekly report date is not a first listing.
        for source, raw in (("brock_scott_trustee", {"scraped_at": "2026-12-15T15:00:00Z", "fields": {"sale date": "01/05/2027"}}),
                            ("mackie_wolf_trustee", {"report_date": "2026-12-14"}),
                            ("rubin_lublin_trustee", {"scraped_at": "2026-12-15T15:00:00+00:00"}),
                            ("davidson_tax_sale", {"tax_sale": {"sale_date": "2027-01-20"}}),
                            ("some_future_bot", {"publication_date": "2026-12-01"})):
            self.assertEqual(st.lag_days(source, raw, DAY), ("none", None), source)
            self.assertIsNone(st.rule_for(source))
        paths = [p for rule in st.EVENT_DATES.values() if rule for p in rule[1]]
        self.assertFalse([p for p in paths if "sale" in p or "auction" in p or "scraped" in p or "checked" in p])

    def test_memphis_does_not_fall_back_to_the_issue_it_was_read_from(self):
        raw = {"structured": {"date_of_first_public_notice": None}, "publication_date": "2026-12-14"}
        self.assertEqual(st.lag_days("memphis_daily_news", raw, DAY), ("none", None))

    def test_herald_falls_back_to_the_issue_date(self):
        raw = {"first_publication_date": None, "publication_date": "2026-12-11"}
        self.assertEqual(st.lag_days("hamilton_county_herald", raw, DAY), ("ok", 4))


class DayTests(unittest.TestCase):
    def test_formats(self):
        for value in ("2026-12-01", "12/01/2026", "12/1/26", "December 1, 2026", "Dec. 1, 2026", "Sept. 1, 2026"):
            self.assertIsNotNone(st.event_day(value), value)
        self.assertEqual(st.event_day("Dec. 1, 2026"), date(2026, 12, 1))
        self.assertEqual(st.event_day("Sept. 1, 2026"), date(2026, 9, 1))

    def test_bad_values_are_not_dates(self):
        for value in (None, "", "   ", "soon", "13/45/2026", "2026-02-30", True, 0, 12, -5, 1.5e30, [], {"a": 1},
                      "2026-12-01Tnoon", "00/00/0000"):
            self.assertIsNone(st.event_day(value), repr(value))

    def test_a_timestamp_is_read_in_central(self):
        # 03:00 UTC on the 2nd is 9 pm Central on the 1st.
        self.assertEqual(st.event_day("2026-12-02T03:00:00+00:00"), date(2026, 12, 1))
        self.assertEqual(st.event_day("2026-12-02T03:00:00Z"), date(2026, 12, 1))
        self.assertEqual(st.event_day(ms(2026, 12, 2, 3)), date(2026, 12, 1))
        # Summer: 04:30 UTC is 11:30 pm CDT the day before.
        self.assertEqual(st.event_day("2026-07-02T04:30:00+00:00"), date(2026, 7, 1))
        # A date with no clock time is that calendar day, however it is stored.
        self.assertEqual(st.event_day("2026-12-02"), date(2026, 12, 2))
        self.assertEqual(st.event_day(ms(2026, 12, 2)), date(2026, 12, 2))
        self.assertEqual(st.event_day("2026-12-02T00:00:00.000"), date(2026, 12, 2))

    def test_staging_day_is_central_too(self):
        # 02:00 UTC on the 16th is still the 15th in Nashville.
        late = datetime(2026, 12, 16, 2, 0, tzinfo=timezone.utc)
        self.assertEqual(st.central_day(late), DAY)
        out = st.measure([lead("court_notices", {"publication_date": "2026-12-15"})], late)
        self.assertEqual(out["court_notices"]["lags"], {"0": 1})

    def test_bad_future_and_missing_dates_are_counted_apart(self):
        leads = [
            lead("court_notices", {"publication_date": "2026-12-10"}),          # 5 days
            lead("court_notices", {"publication_date": "not a date"}),         # bad
            lead("court_notices", {"publication_date": "1899-12-30"}),         # a spreadsheet zero date
            lead("court_notices", {"publication_date": "2027-01-05"}),         # after staging
            lead("court_notices", {}),                                         # none
            lead("court_notices", None),                                       # none
            lead("court_notices", {"publication_date": "2026-12-16"}),         # a UTC date one day ahead
            lead("court_notices", {"publication_date": "2020-01-01"}),         # years late
        ]
        entry = st.measure(leads, STAGED)["court_notices"]
        self.assertEqual({k: entry[k] for k in ("n", "none", "bad", "after")}, {"n": 3, "none": 2, "bad": 2, "after": 1})
        self.assertEqual(entry["lags"], {"5": 1, "0": 1, str(st.LAG_CAP): 1})

    def test_notes_hold_counts_only(self):
        out = st.measure([lead("court_notices", {"publication_date": "2026-12-10", "text": "Estate of Pat Example, 12 Sample Rd"})], STAGED)
        self.assertNotIn("Example", repr(out))
        self.assertNotIn("Sample", repr(out))


class StatisticsTests(unittest.TestCase):
    def test_percentiles_are_whole_days_by_nearest_rank(self):
        lags = {"1": 5, "3": 4, "20": 1}       # ten rows
        self.assertEqual(st.percentile(lags, 0.5), 1)
        self.assertEqual(st.percentile(lags, 0.9), 3)
        self.assertEqual(st.percentile({"7": 1}, 0.5), 7)
        self.assertEqual(st.percentile({"0": 1, "9": 1}, 0.5), 0)
        self.assertEqual(st.percentile({"0": 1, "9": 1}, 0.9), 9)
        self.assertIsNone(st.percentile({}, 0.5))

    def test_merging_runs_gives_the_true_median_not_a_median_of_medians(self):
        total = {}
        st.merge(total, {"a": {"n": 3, "none": 1, "lags": {"0": 3}}})
        st.merge(total, {"a": {"n": 2, "bad": 1, "after": 2, "lags": {"10": 2}}, "b": {"none": 4}})
        self.assertEqual(total["a"]["n"], 5)
        self.assertEqual(st.percentile(total["a"]["lags"], 0.5), 0)
        self.assertEqual(st.percentile(total["a"]["lags"], 0.9), 10)
        self.assertEqual((total["a"]["none"], total["a"]["bad"], total["a"]["after"], total["b"]["none"]), (1, 1, 2, 4))

    def test_a_damaged_note_cannot_break_or_bend_the_total(self):
        total = {}
        for junk in (None, "x", 5, [], {"a": "x"}, {"a": {"lags": "x"}}, {7: {"lags": {"1": 1}}},
                     {"a": {"n": 900, "none": -3, "bad": "2", "lags": {"x": 4, "2": -1, "3": True, "4": 2.5, "5": 2, "9999": 1}}}):
            st.merge(total, junk)
        self.assertEqual(total["a"], {"n": 3, "none": 0, "bad": 0, "after": 0, "lags": {"5": 2, str(st.LAG_CAP): 1}})

    def test_summary_rows(self):
        staged = st.merge({}, {"court_notices": {"none": 1, "after": 1, "bad": 2, "lags": {"1": 3, "4": 3}},
                               "brock_scott_trustee": {"none": 9}})
        out = st.summarize(staged, {"court_notices": {"0": 4, "2": 1}, "land_lane": {"1": 2}}, DAY)
        self.assertEqual(out["window"], {"days": 30, "from": "2026-11-15", "to": "2026-12-15"})
        self.assertEqual(out["sources"]["court_notices"],
                         {"event": "notice printed (issue read)", "n": 6, "none": 1, "skipped": 3, "p50": 1, "p90": 4,
                          "rn": 5, "r50": 0, "r90": 2})
        self.assertEqual(out["sources"]["brock_scott_trustee"],
                         {"event": None, "n": 0, "none": 9, "skipped": 0, "p50": None, "p90": None})
        self.assertEqual(out["sources"]["land_lane"]["rn"], 2)
        self.assertIn("rubin_lublin_trustee", out["no_event_date"])
        self.assertEqual(out["min_sample"], 5)

    def test_ranked_lags_use_central_days_and_skip_what_cannot_be_timed(self):
        rows = [{"staging_id": "a", "bot_source": "x"}, {"staging_id": "b", "bot_source": "x"},
                {"staging_id": "c", "bot_source": "x"}, {"staging_id": "d", "bot_source": "y"},
                {"staging_id": "e", "bot_source": "x"}]
        staged = {"a": "2026-12-15T15:00:00+00:00",      # 9 am Central on the 15th
                  "b": "2026-12-13T03:00:00+00:00",      # 9 pm Central on the 12th
                  "c": "2026-12-17T15:00:00+00:00",      # after the ranking: left out
                  "d": None, "e": "garbage"}
        self.assertEqual(st.ranked_lags(rows, staged, DAY), {"x": {"0": 1, "3": 1}})


class BaseHookTests(unittest.TestCase):
    """BotBase times the rows it inserts and puts counts on its health row."""

    class _Table:
        def __init__(self, db, name):
            self.db, self.name, self.op, self.payload = db, name, "select", None

        def select(self, *a, **k): return self
        def eq(self, *a, **k): return self
        def in_(self, *a, **k): return self
        def limit(self, *a, **k): return self

        def insert(self, payload):
            self.op, self.payload = "insert", payload
            return self

        def update(self, payload):
            self.op, self.payload = "update", payload
            return self

        def execute(self):
            if self.op == "insert":
                rows = self.payload if isinstance(self.payload, list) else [self.payload]
                self.db.setdefault(self.name, []).extend(rows)
                return SimpleNamespace(data=rows)
            if self.op == "update":
                self.db.setdefault(self.name + ":updates", []).append(self.payload)
            return SimpleNamespace(data=[])

    def _run(self, leads, name="court_notices"):
        db = {}
        client = SimpleNamespace(table=lambda n: self._Table(db, n))

        class Bot(_base.BotBase):
            def scrape(self_inner):
                return leads
        Bot.name = name
        with patch.object(_base, "_supabase", lambda: client):
            result = Bot().run()
        return result, db

    def test_new_rows_are_timed_and_the_note_rides_on_the_final_health_row(self):
        today = st.central_day(datetime.now(timezone.utc))
        leads = [_base.LeadPayload(bot_source="court_notices", pipeline_lead_key="k1", raw_payload={"publication_date": today.isoformat()}),
                 _base.LeadPayload(bot_source="court_notices", pipeline_lead_key="k2", raw_payload={"kind": "x"}),
                 _base.LeadPayload(bot_source="main_street_media", pipeline_lead_key="k3", raw_payload={"publication_date": "2020-01-01"})]
        result, db = self._run(leads)
        self.assertEqual(result["staged"], 3)
        self.assertNotIn("notes", db["bot_run_health"][0])            # the "running" row carries nothing
        final = db["bot_run_health"][-1]
        self.assertEqual(final["notes"]["timing"], {
            "court_notices": {"n": 1, "none": 1, "bad": 0, "after": 0, "lags": {"0": 1}},
            "main_street_media": {"n": 1, "none": 0, "bad": 0, "after": 0, "lags": {str(st.LAG_CAP): 1}}})
        self.assertIn("fingerprint", final["notes"])                  # the existing note is kept

    def test_a_run_that_stages_nothing_adds_nothing(self):
        result, db = self._run([])
        self.assertEqual(result["status"], "zero_yield")
        self.assertNotIn("notes", db["bot_run_health"][-1])

    def test_a_timing_failure_never_blocks_staging(self):
        leads = [_base.LeadPayload(bot_source="court_notices", pipeline_lead_key="k1", raw_payload={"publication_date": "2026-12-01"})]
        with patch.object(st, "measure", side_effect=RuntimeError("boom")):
            result, db = self._run(leads)
        self.assertEqual((result["status"], result["staged"]), ("ok", 1))
        self.assertNotIn("timing", db["bot_run_health"][-1].get("notes") or {})


def health(i, source, started, notes, status="ok"):
    return {"id": i, "bot_source": source, "started_at": started, "status": status, "notes": notes}


class SummaryBotTests(unittest.TestCase):
    NOW = datetime(2026, 12, 15, 15, 0, tzinfo=timezone.utc)

    def _client(self, health_rows=(), opps=(), staging=()):
        client = FakeClient(staging=staging)
        client.tables["bot_run_health"] = list(health_rows)
        client.tables["lead_opportunities"] = list(opps)
        real_insert = client.table("bot_run_health").insert.__func__

        def insert(query, rows, **_):
            query.client.tables.setdefault(query.table, []).append({"id": 999, **rows})
            return real_insert(query, rows)
        patcher = patch("tests._fake_supabase.Query.insert", insert)
        patcher.start()
        self.addCleanup(patcher.stop)
        return client

    def _go(self, client, **kw):
        clock = SimpleNamespace(now=lambda tz=None: self.NOW, fromisoformat=datetime.fromisoformat, combine=datetime.combine)
        with patch.object(bot, "_supabase", lambda: client), patch.object(bot, "datetime", clock):
            return bot.run(**kw)

    def test_no_credentials_does_nothing_and_says_why(self):
        with patch.object(bot, "_supabase", lambda: None):
            self.assertEqual(bot.run()["status"], "no_supabase")

    def test_first_run_with_nothing_recorded_writes_an_empty_summary(self):
        client = self._client()
        self.assertEqual(self._go(client)["status"], "ok")
        table, row = client.inserts[-1]
        self.assertEqual((table, row["bot_source"], row["status"]), ("bot_run_health", "source_timing", "ok"))
        self.assertEqual(row["notes"]["sources"], {})
        self.assertEqual(row["notes"]["ranked_day"], {"skip": "no_ranked_list"})

    def test_thirty_days_of_run_notes_become_one_row(self):
        rows = [
            health(1, "court_notices", "2026-12-14T12:05:00+00:00", {"timing": {"court_notices": {"none": 1, "lags": {"1": 4}}}, "fingerprint": "f"}),
            health(2, "court_notices", "2026-12-10T12:05:00+00:00", {"timing": {"court_notices": {"lags": {"6": 2}}}}),
            health(3, "court_notices", "2026-12-09T12:05:00+00:00", {"fingerprint": "f"}),
            health(4, "court_notices", "2026-12-09T21:05:00+00:00", None),
            health(5, "court_notices", "2026-11-01T12:05:00+00:00", {"timing": {"court_notices": {"lags": {"90": 50}}}}),   # outside the window
        ]
        client = self._client(rows)
        out = self._go(client)
        self.assertEqual((out["status"], out["fetched"]), ("ok", 6))
        notes = client.inserts[-1][1]["notes"]
        self.assertEqual(notes["sources"]["court_notices"],
                         {"event": "notice printed (issue read)", "n": 6, "none": 1, "skipped": 0, "p50": 1, "p90": 6})
        self.assertLess(len(repr(notes)), 4000)
        # Only rows that carry a timing note are downloaded, and only that part of the note.
        read = next(r for r in client.reads if r["table"] == "bot_run_health" and "timing" in r["select"])
        self.assertEqual((read["rows"], read["select"]), (2, "id,timing:notes->timing"))

    def test_the_afternoon_run_updates_the_days_row_instead_of_adding_one(self):
        ranked = {"captured_on": "2026-12-15", "prev": "2026-12-14", "new": 1, "by_source": {"court_notices": {"2": 1}}}
        rows = [health(7, "source_timing", "2026-12-15T12:01:00+00:00", {"ranked_day": ranked}),
                health(6, "source_timing", "2026-12-14T12:01:00+00:00", {"ranked_day": {"captured_on": "2026-12-14", "by_source": {"court_notices": {"0": 1}}}})]
        opps = [{"captured_on": "2026-12-15", "rank": 1, "staging_id": "s1", "bot_source": "court_notices"}]
        client = self._client(rows, opps)
        self._go(client)
        self.assertEqual(client.inserts, [])
        update = client.updates[-1]
        self.assertEqual(update["ids"], [7])
        self.assertEqual(update["patch"]["notes"]["ranked_day"], ranked)      # already measured: kept, not re-read
        self.assertEqual(update["patch"]["notes"]["sources"]["court_notices"]["rn"], 2)
        self.assertEqual(update["patch"]["notes"]["ranked_days"], 2)
        self.assertEqual([r for r in client.reads if r["table"] == "homeowner_requests_staging"], [])

    def test_newly_ranked_leads_are_timed_by_primary_key_only(self):
        opps = ([{"captured_on": "2026-12-15", "rank": i, "staging_id": f"s{i}", "bot_source": "court_notices"} for i in range(1, 5)]
                + [{"captured_on": "2026-12-14", "rank": i, "staging_id": f"s{i}", "bot_source": "court_notices"} for i in range(1, 3)])
        staging = [{"id": "s1", "staged_at": "2026-12-01T15:00:00+00:00"}, {"id": "s2", "staged_at": "2026-12-01T15:00:00+00:00"},
                   {"id": "s3", "staged_at": "2026-12-12T15:00:00+00:00"}, {"id": "s4", "staged_at": "2026-12-14T15:00:00+00:00"}]
        client = self._client((), opps, staging)
        self._go(client)
        day = client.inserts[-1][1]["notes"]["ranked_day"]
        # The 12-15 list is built at 03:30 UTC, the evening of the 14th in Central.
        self.assertEqual(day, {"captured_on": "2026-12-15", "prev": "2026-12-14", "new": 2,
                               "by_source": {"court_notices": {"2": 1, "0": 1}}})
        reads = client.staging_reads()
        self.assertEqual([(r["select"], r["filters"][0][:2]) for r in reads], [("id,staged_at", ("in", "id"))])
        self.assertEqual(sorted(reads[0]["filters"][0][2]), ["s3", "s4"])

    def test_a_first_list_or_a_whole_new_list_is_not_mistaken_for_new_supply(self):
        only = [{"captured_on": "2026-12-15", "rank": 1, "staging_id": "s1", "bot_source": "x"}]
        client = self._client((), only)
        self._go(client)
        self.assertEqual(client.inserts[-1][1]["notes"]["ranked_day"], {"captured_on": "2026-12-15", "skip": "no_earlier_list"})
        many = ([{"captured_on": "2026-12-15", "rank": i, "staging_id": f"n{i}", "bot_source": "x"} for i in range(1, 6)]
                + [{"captured_on": "2026-12-14", "rank": 1, "staging_id": "old", "bot_source": "x"}])
        client = self._client((), many)
        with patch.object(bot, "NEW_CAP", 3):
            self._go(client)
        self.assertEqual(client.inserts[-1][1]["notes"]["ranked_day"]["skip"], "too_many_new")
        self.assertEqual(client.staging_reads(), [])

    def test_an_unreadable_ranked_list_leaves_the_staging_figures(self):
        rows = [health(1, "court_notices", "2026-12-14T12:05:00+00:00", {"timing": {"court_notices": {"lags": {"1": 4}}}})]
        client = self._client(rows)
        with patch.object(bot, "measure_ranked", side_effect=RuntimeError("down")):
            self.assertEqual(self._go(client)["status"], "ok")
        notes = client.inserts[-1][1]["notes"]
        self.assertEqual(notes["sources"]["court_notices"]["n"], 4)
        self.assertNotIn("ranked_day", notes)

    def test_dry_run_writes_nothing(self):
        client = self._client()
        self._go(client, dry_run=True)
        self.assertEqual((client.inserts, client.updates), ([], []))

    def test_registered_early_and_never_critical(self):
        names = [n for n, _ in _run_new.NEW_BOTS]
        self.assertEqual(names.index("source_timing"), names.index("bot_health_monitor") + 1)
        self.assertNotIn("source_timing", _run_new.CRITICAL_BOTS)


if __name__ == "__main__":
    unittest.main()
