"""Sale date changes: what becomes an event, once each. Invented data, no network."""

from __future__ import annotations

import os
import sys
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
os.environ.setdefault("SUPABASE_URL", "http://localhost")
os.environ.setdefault("SUPABASE_SERVICE_ROLE_KEY", "test")

from src.bots import _run_new, sale_date_watch_bot  # noqa: E402
from src.bots._sale_events import list_events, printed_events, reissue_events  # noqa: E402
from src.bots._trustee_notice import interrupted, sale_date  # noqa: E402
from tests._fake_supabase import FakeClient  # noqa: E402

TODAY = date(2026, 12, 23)
NOW = "2026-12-23T18:00:00+00:00"
HOUSE = "100 Example St, Memphis, TN 38100"


def row(**over):
    return {"id": "a", "bot_source": "memphis_daily_news", "property_address": HOUSE, "trustee_sale_date": "2027-01-07",
            "staged_at": "2026-12-01T12:00:00+00:00", "track": None, "calendar": None, **over}


class Wording(unittest.TestCase):
    def test_only_a_statement_about_this_sale_counts(self):
        self.assertEqual(interrupted("The sale has been cancelled."), "cancelled")
        self.assertEqual(interrupted("NOTICE OF POSTPONEMENT OF TRUSTEE'S SALE"), "postponed")
        self.assertEqual(interrupted("This sale was withdrawn by the lender"), "cancelled")
        self.assertIsNone(interrupted("If the sale is postponed, a new date will be announced."))
        self.assertIsNone(interrupted("In the event the sale is cancelled, the deposit is returned."))
        self.assertIsNone(interrupted("The sale will be held December 3, 2026."))

    def test_reading_the_date_is_unchanged(self):
        self.assertIsNone(sale_date("If the sale is postponed. The sale will be held on December 3, 2026"))


class Lists(unittest.TestCase):
    def test_a_listing_gone_from_a_read_list_is_not_listed_and_never_cancelled(self):
        gone = row(track={"dates": ["2027-01-07"], "status": "withdrawn", "since": "2026-12-20"})
        found = list_events([gone], TODAY, NOW)
        self.assertEqual([(e["kind"], e["old_date"], e["new_date"]) for e in found], [("not_listed", "2027-01-07", None)])
        for quiet in ({"status": "unverified"}, {"status": "manual"}, {"status": "passed"}, None):
            track = {"dates": ["2027-01-07"], "since": "2026-12-20", **quiet} if quiet else None
            self.assertEqual(list_events([row(track=track)], TODAY, NOW), [])

    def test_a_past_or_replaced_date_is_quiet(self):
        track = {"dates": ["2026-12-10"], "status": "withdrawn", "since": "2026-12-08"}
        self.assertEqual(list_events([row(track=track)], TODAY, NOW), [])
        self.assertEqual(list_events([row(track=track, trustee_sale_date="2026-12-10")], TODAY, NOW), [])

    def test_a_calendar_postponement_we_did_not_apply(self):
        cal = {"status": "postponed", "listing": {"date": "2027-02-04", "prior_date": "2027-01-07"}}
        found = list_events([row(calendar=cal)], TODAY, NOW)
        self.assertEqual([(e["kind"], e["old_date"], e["new_date"]) for e in found], [("postponed", "2027-01-07", "2027-02-04")])
        self.assertEqual(list_events([row(calendar=cal, trustee_sale_date="2027-02-04")], TODAY, NOW), [])


class Reissued(unittest.TestCase):
    def test_a_new_notice_with_a_later_date_moves_the_older_record(self):
        old = row(trustee_sale_date="2026-12-10", staged_at="2026-11-10T12:00:00+00:00")
        new = row(id="b", bot_source="mackie_wolf_trustee", staged_at="2026-12-12T12:00:00+00:00")
        found = reissue_events([new, old])
        self.assertEqual([(e["staging_id"], e["old_date"], e["new_date"], e["source"]) for e in found],
                         [("a", "2026-12-10", "2027-01-07", "mackie_wolf_trustee")])

    def test_another_unit_zip_or_a_much_later_notice_is_not_a_move(self):
        old = row(trustee_sale_date="2026-09-10", staged_at="2026-08-10T12:00:00+00:00")
        late = row(id="b", staged_at="2026-12-12T12:00:00+00:00")
        self.assertEqual(reissue_events([old, late]), [])
        old = row(trustee_sale_date="2026-12-10", staged_at="2026-11-10T12:00:00+00:00")
        for where in ("100 Example St Unit 2, Memphis, TN 38100", "100 Example St, Memphis, TN 38101", "100 Example St"):
            self.assertEqual(reissue_events([old, {**late, "property_address": where}]), [])


class Printed(unittest.TestCase):
    def test_a_cancellation_notice_lands_on_the_dated_record(self):
        notice = row(id="n", trustee_sale_date=None, staged_at="2026-12-20T12:00:00+00:00", body="The sale has been cancelled.")
        found = printed_events([notice], [row()])
        self.assertEqual([(e["staging_id"], e["kind"], e["old_date"]) for e in found], [("a", "cancelled", "2027-01-07")])
        self.assertEqual([e["staging_id"] for e in printed_events([notice], [])], ["n"])
        self.assertEqual(printed_events([{**notice, "body": "The sale will be held."}], [row()]), [])


class Events(FakeClient):
    """Honours the unique event key, as the table does."""

    def table(self, name):
        query = super().table(name)
        if name == "sale_date_events":
            rows = self.tables.setdefault(name, [])

            def upsert(new, **options):
                assert options == {"on_conflict": "event_key", "ignore_duplicates": True}
                added = [r for r in new if r["event_key"] not in {x["event_key"] for x in rows}]
                rows.extend(added)
                query.execute = lambda: type("R", (), {"data": added})()
                return query
            query.upsert = upsert
        return query


class Run(unittest.TestCase):
    def staged(self):
        return {"id": "a", "bot_source": "memphis_daily_news", "distress_type": "PRE_FORECLOSURE", "staging_status": "pending",
                "property_address": HOUSE, "trustee_sale_date": "2999-01-07", "staged_at": "2026-12-01T12:00:00+00:00",
                "raw_payload": {"preforeclosure_sale_track": {"dates": ["2999-01-07"], "status": "withdrawn", "since": "2026-12-20"}}}

    def test_a_second_run_adds_nothing_and_no_lead_is_touched(self):
        client = Events([self.staged()])
        with patch.object(sale_date_watch_bot, "_supabase", return_value=client), \
                patch.object(sale_date_watch_bot.SaleDateWatchBot, "_report_health"):
            first, second = sale_date_watch_bot.run(), sale_date_watch_bot.run()
        self.assertEqual((first["status"], first["staged"]), ("ok", 1))
        self.assertEqual((second["status"], second["staged"]), ("all_dupes", 0))
        self.assertEqual((client.updates, client.rpcs), ([], []))
        self.assertEqual(client.heavy_ids("raw_payload"), [])

    def test_before_the_migration_it_waits(self):
        class Missing(FakeClient):
            def table(self, name):
                if name == "sale_date_events":
                    raise RuntimeError("{'code': 'PGRST205'}")
                return super().table(name)
        with patch.object(sale_date_watch_bot, "_supabase", return_value=Missing()), \
                patch.object(sale_date_watch_bot.SaleDateWatchBot, "_report_health"):
            self.assertEqual(sale_date_watch_bot.run()["status"], "ok")

    def test_order(self):
        names = [n for n, _ in _run_new.NEW_BOTS]
        self.assertEqual(names.index("sale_date_watch"), names.index("preforeclosure_review") + 1)
        self.assertGreater(names.index("foreclosure_results"), names.index("hamilton_assessor"))
        self.assertLess(names.index("foreclosure_results"), names.index("decision_engine"))


if __name__ == "__main__":
    unittest.main()
