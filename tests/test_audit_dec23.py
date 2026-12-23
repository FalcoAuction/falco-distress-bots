"""Regressions for the 2026-12-23 audit: a county file that lost its header,
a refusal recorded as "not found", and paging that skipped or doubled rows."""

import io
import os
import sys
import unittest
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

os.environ["NEXT_PUBLIC_SUPABASE_URL"] = ""
os.environ["SUPABASE_SERVICE_ROLE_KEY"] = ""
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from _fake_supabase import FakeClient  # noqa: E402
from src.bots import (_owner_lookup, auto_promoter_bot, bot_health_monitor, court_notices_bot,  # noqa: E402
                      mortgage_amortizer_bot, probate_property_enricher_bot)
from src.bots._hamilton_assessor_file import COLUMNS, LayoutChanged, assessor_rows  # noqa: E402
from src.bots._held_research_sources import (HAMILTON_ASSESSOR_URL, SourceUnavailable,  # noqa: E402
                                             validate_county_archive)
from src.bots.hamilton_assessor_bot import HamiltonAssessorBot  # noqa: E402

STAGING, LIVE = "homeowner_requests_staging", "homeowner_requests"


def parcel(n, **over):
    values = dict.fromkeys(COLUMNS, "")
    values.update(OWNER_NAME_1="SAMPLE ADA", ST_ADDRESS=f"{n} EXAMPLE CIR", MAP="129H ", GROUP="K  ",
                  PARCEL=f"{n:03d}       ", STATE_GRID=f"129H K {n:03d}", MAIL_STATE="TN", LAND_VALUE="   60000",
                  BUILD_VALUE="  246800", APPRAISED_VALUE="  306800", ASSESSED_VALUE="   76700",
                  SALE_1_DATE="01-01-1970", **over)
    return [values[c] for c in COLUMNS] + ["", ""]


def archive(rows, header=False):
    lines = ([",".join(COLUMNS)] if header else []) + [",".join(f'"{v}"' for v in r) for r in rows]
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as z:
        z.writestr("AssessorExport.csv", "\r\n".join(lines) + "\r\n")
    return buffer.getvalue()


class HamiltonFileTests(unittest.TestCase):
    def test_same_records_with_and_without_the_header(self):
        rows = [parcel(n) for n in range(1, 80)]
        with_header, without = list(assessor_rows(archive(rows, header=True))), list(assessor_rows(archive(rows)))
        self.assertEqual(len(without), 79)
        self.assertEqual([r["PARCEL"] for r in without], [r["PARCEL"] for r in with_header])
        got = HamiltonAssessorBot._extract_record(without[0])
        self.assertEqual((got["parcel"], got["owner"], got["appraised"], got["property_address"]),
                         ("129H-K-001", "SAMPLE ADA", 306800.0, "1 EXAMPLE CIR"))

    def test_a_moved_column_is_refused_not_misread(self):
        shifted = [[""] + r[:-1] for r in (parcel(n) for n in range(1, 60))]
        for bad in (shifted, [r[:40] for r in map(parcel, range(1, 9))], []):
            with self.assertRaises(LayoutChanged):
                list(assessor_rows(archive(bad)))

    def test_one_malformed_row_does_not_stop_the_file(self):
        rows = [parcel(n) for n in range(1, 60)]
        rows[7][COLUMNS.index("STATE_GRID")] = "ODD"
        self.assertEqual(len(list(assessor_rows(archive(rows)))), 59)

    def test_held_research_accepts_it_and_still_rejects_a_changed_file(self):
        validate_county_archive(HAMILTON_ASSESSOR_URL, archive([parcel(1)]))
        for body in (b"not a zip", archive([["Error"]])):
            with self.assertRaises(SourceUnavailable):
                validate_county_archive(HAMILTON_ASSESSOR_URL, body)


class ProbateTests(unittest.TestCase):
    def run_bot(self, county):
        row = {"id": "a", "bot_source": "court_notices", "distress_type": "PRE_FORECLOSURE", "full_name": "Ada Sample",
               "owner_name_records": None, "county": county, "property_address": None, "property_value": None,
               "raw_payload": {}, "staging_status": "pending"}
        bot = probate_property_enricher_bot.ProbatePropertyEnricherBot()
        parked = []
        with mock.patch.object(probate_property_enricher_bot, "_supabase", lambda: object()), \
                mock.patch.object(bot, "_report_health"), mock.patch.object(bot, "fetch"), \
                mock.patch.object(bot, "_candidates", return_value=[row]), \
                mock.patch.object(bot, "_park", side_effect=lambda c, r, result, detail=None: parked.append(result)), \
                mock.patch.object(probate_property_enricher_bot, "_tpad_session"), \
                mock.patch.object(probate_property_enricher_bot, "_tpad_search_by_owner",
                                  side_effect=probate_property_enricher_bot.TpadUnavailable("refused")):
            return bot.run(), parked

    def test_a_refusal_is_not_recorded_as_no_parcel(self):
        result, parked = self.run_bot("wilson")
        self.assertEqual(parked, ["source_unavailable"])
        self.assertEqual((result["not_found"], result["source_unavailable"]), (0, 1))

    def test_a_stopped_county_no_longer_ends_the_run(self):
        self.assertNotIn("williamson", _owner_lookup.supported_counties())
        result, parked = self.run_bot("williamson")
        self.assertEqual(parked, ["unsupported_county"])
        self.assertIsNone(result["error"])


def lead(n, **over):
    return {"id": f"{n:06d}", "staging_status": "pending", "bot_source": "tn_public_notice", "county": "davidson",
            "distress_type": "PRE_FORECLOSURE", "property_address": f"{n} Main St", "owner_name_records": f"JOHN SMITH{n}",
            "pipeline_lead_key": f"k{n}", "property_value": 300000, "mortgage_balance": 100000,
            "raw_payload": {}, "phone_metadata": {"rod_lookup": {"original_principal": 175000, "document_date": "2014-05-02"}},
            **over}


class PromoterTests(unittest.TestCase):
    def promote(self, client):
        with mock.patch.object(auto_promoter_bot, "_supabase", lambda: client), \
                mock.patch.object(auto_promoter_bot, "land_gate", lambda row, client=None: True), \
                mock.patch.object(auto_promoter_bot, "record_field"), \
                mock.patch.object(auto_promoter_bot.AutoPromoterBot, "_report_health") as health, \
                mock.patch.dict(os.environ, {"FALCO_AUTO_PROMOTE_MAX": "5000", "FALCO_PAID_DATA_ENABLED": "0"}):
            return auto_promoter_bot.AutoPromoterBot().run(), health

    def test_every_row_past_the_first_page_is_reached_while_promoting(self):
        client = FakeClient([lead(n) for n in range(1, 1501)])
        result, _ = self.promote(client)
        self.assertEqual(result["promoted"], 1500)

    def test_rows_without_an_address_are_not_downloaded(self):
        client = FakeClient([lead(1), lead(2, property_address=None), lead(3, distress_type=None)])
        self.promote(client)
        self.assertEqual(client.staging_reads()[0]["ids"], ["000001"])

    def test_no_promotion_without_the_duplicate_index(self):
        client = FakeClient([lead(1)])
        real = client.table

        def table(name):
            if name == LIVE:
                raise ConnectionError("down")
            return real(name)
        with mock.patch.object(client, "table", side_effect=table):
            result, health = self.promote(client)
        self.assertEqual(result["status"], "failed")
        self.assertEqual(client.written_ids(), [])


class AmortizerTests(unittest.TestCase):
    def run_bot(self, client):
        with mock.patch.object(mortgage_amortizer_bot, "_supabase", lambda: client), \
                mock.patch.object(mortgage_amortizer_bot, "record_field") as history:
            return mortgage_amortizer_bot.run(), history

    def test_an_unchanged_balance_is_written_and_logged_once(self):
        client = FakeClient([], [lead(1, mortgage_balance=None)])
        first, history = self.run_bot(client)
        self.assertEqual((len(client.updates), history.call_count), (1, 1))
        second, history = self.run_bot(client)
        self.assertEqual((len(client.updates), history.call_count, second["duplicates"]), (1, 0, 1))

    def test_a_new_value_or_an_overwritten_balance_is_still_written(self):
        for change in ({"property_value": 400000}, {"mortgage_balance": 5}):
            client = FakeClient([], [lead(1, mortgage_balance=None)])
            self.run_bot(client)
            client.row("000001", LIVE).update(change)
            self.run_bot(client)
            self.assertEqual(len(client.updates), 2, change)


class HealthAndNoticesTests(unittest.TestCase):
    def test_monitor_reads_past_twenty_pages_and_sees_arrival_times(self):
        now = datetime.now(timezone.utc).isoformat()
        client = FakeClient([{"id": f"{n:06d}", "bot_source": "court_rss", "property_value": None, "staged_at": now}
                             for n in range(20500)])
        rows = bot_health_monitor.BotHealthMonitor()._fetch_all(client, STAGING, "bot_source")
        self.assertEqual((len(rows), rows[0]["ingested"]), (20500, now))

    def test_notices_stop_after_two_dead_connections_and_say_so(self):
        bot = court_notices_bot.CourtNoticesBot()
        with mock.patch.object(bot, "fetch", return_value=None) as fetch, \
                mock.patch.object(bot, "_cheatham", return_value=[]):
            with self.assertRaisesRegex(RuntimeError, "no court notice edition"):
                bot.scrape()
        self.assertLessEqual(fetch.call_count, 2 * len(court_notices_bot.PUBLICATIONS))


if __name__ == "__main__":
    unittest.main()
