"""No completed sale on record: which ended rows may say so, the marking pass
and its limits, a deed that turns up later, and the shadow report's tier.
Invented people, addresses and instruments; no network."""

from __future__ import annotations

import os
import sys
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
os.environ.setdefault("SUPABASE_URL", "http://localhost")
os.environ.setdefault("SUPABASE_SERVICE_ROLE_KEY", "test")

from src.bots import _foreclosure_readers as readers, _rank_learning as rl  # noqa: E402
from src.bots import foreclosure_results_bot as module  # noqa: E402
from src.bots._foreclosure_outcome import (CHECK_DAYS, LATER_DEED, LIVE_READERS, NO_SALE, checked, enrolled,  # noqa: E402
                                           no_sale_on_record, redated, settled)
from tests.test_foreclosure_closer import lead, listed, row  # noqa: E402
from tests.test_foreclosure_results import Store, deed, ranked  # noqa: E402

SALE = "2026-08-20"
LAST = date(2026, 12, 18)           # day 120 after SALE
TODAY = date(2026, 12, 28)
OWNER = "Pat Example"


def ended(**over):
    """A row as the last county check leaves it when it read no deed."""
    return row(**{"sale_date": SALE, "first_sale_date": SALE, "reason": "no_deed_found", "open": False, "next_check_on": None,
                  "checks": 7, "last_checked_on": LAST.isoformat(), **over})


class Rule(unittest.TestCase):
    def test_the_last_check_read_a_live_record_and_found_no_deed(self):
        self.assertEqual(LAST, date.fromisoformat(SALE) + timedelta(days=CHECK_DAYS[-1]))
        for reader in LIVE_READERS:
            self.assertTrue(no_sale_on_record(ended(), reader, TODAY), reader)
        self.assertEqual(NO_SALE, "no_sale_recorded")

    def test_every_other_reason_keeps_its_reason(self):
        for reason in ("no_deed_yet", "not_checked", "parcel_not_matched", "no_current_county_source", "no_usable_address",
                       "source_not_read", "several_parcels", "lead_record_gone", LATER_DEED, "listed_trustee_deed", None, ""):
            self.assertFalse(no_sale_on_record(ended(reason=reason), "shelby", TODAY), reason)

    def test_a_record_read_from_a_saved_file_or_not_at_all_does_not_qualify(self):
        for reader in ("hamilton", "comptroller", "none", None, ""):
            self.assertFalse(no_sale_on_record(ended(), reader, TODAY), reader)

    def test_never_before_the_window_ends(self):
        day_119 = (LAST - timedelta(days=1)).isoformat()
        self.assertFalse(no_sale_on_record(ended(last_checked_on=day_119), "shelby", TODAY))
        self.assertFalse(no_sale_on_record(ended(last_checked_on=None), "shelby", TODAY))
        self.assertFalse(no_sale_on_record(ended(open=True), "shelby", TODAY))
        self.assertFalse(no_sale_on_record(ended(next_check_on="2026-12-30"), "shelby", TODAY))
        self.assertTrue(no_sale_on_record(ended(), "shelby", LAST))                         # the last check day itself
        self.assertFalse(no_sale_on_record(ended(), "shelby", LAST - timedelta(days=1)))    # a check dated ahead of today
        self.assertFalse(no_sale_on_record(ended(sale_date="not a date"), "shelby", TODAY))

    def test_a_row_with_a_result_or_any_deed_fact_is_left(self):
        for outcome in ("pending", "moved", "sold_lender", "sold_third_party", "sold_buyer_unclear", "ownership_changed", NO_SALE):
            self.assertFalse(no_sale_on_record(ended(outcome=outcome), "shelby", TODAY), outcome)
        for fact in ("buyer", "deed_date", "recorded_on", "evidence_ref"):
            self.assertFalse(no_sale_on_record(ended(**{fact: "2026-09-01"}), "shelby", TODAY), fact)


class LastCheck(unittest.TestCase):
    """The reasons the rule reads are the ones the county check writes."""

    def start(self):
        return settled(enrolled(None, ranked(sale=SALE, day="2026-08-01")), date(2026, 8, 21))

    def test_only_a_read_on_or_after_the_last_check_day_ends_the_row(self):
        early = checked(self.start(), {"deed": None}, OWNER, LAST - timedelta(days=1))
        self.assertEqual((early["reason"], early["open"], early["next_check_on"]), ("no_deed_yet", True, LAST.isoformat()))
        self.assertFalse(no_sale_on_record(early, "shelby", TODAY))
        final = checked(early, {"deed": None}, OWNER, LAST)
        self.assertEqual((final["outcome"], final["reason"], final["open"], final["next_check_on"]), ("unknown", "no_deed_found", False, None))
        self.assertTrue(no_sale_on_record(final, "shelby", TODAY))
        self.assertEqual(redated(final, "2027-03-01"), final)       # an ended row is not reopened by a new date

    def test_a_last_check_that_could_not_match_or_read_qualifies_nothing(self):
        for hold in ("parcel_not_matched", "several_parcels", "no_usable_address", "no_current_county_source", "lead_record_gone"):
            final = checked(self.start(), {"hold": hold}, OWNER, LAST)
            self.assertEqual((final["reason"], final["open"]), (hold, False))
            self.assertFalse(no_sale_on_record(final, "shelby", TODAY), hold)
        unread = checked(self.start(), {"unread": True}, OWNER, LAST)
        self.assertEqual((unread["reason"], unread["open"], unread["checks"]), ("source_not_read", True, 0))
        self.assertFalse(no_sale_on_record(unread, "shelby", TODAY))

    def test_an_older_deed_is_no_deed_but_a_later_unclear_one_is_remembered(self):
        older = checked(self.start(), {"deed": deed(deed_date="2026-08-01", recorded_on="2026-08-05")}, OWNER, LAST)
        self.assertEqual(older["reason"], "no_deed_found")
        # After the sale, to the same name: nothing shows a sale, but something was recorded.
        same_name = {"deed": deed(trustee_deed=False, buyer="EXAMPLE PAT", deed_date="2026-09-10", recorded_on=None)}
        seen = checked(self.start(), same_name, OWNER, date(2026, 9, 20))
        self.assertEqual((seen["reason"], seen["open"]), (LATER_DEED, True))
        final = checked(seen, {"deed": None}, OWNER, LAST)        # Shelby's last check does not read back that far
        self.assertEqual((final["outcome"], final["reason"], final["open"]), ("unknown", LATER_DEED, False))
        self.assertFalse(no_sale_on_record(final, "shelby", TODAY))
        nameless = checked(self.start(), {"deed": deed(trustee_deed=False, deed_date="2026-09-10")}, None, LAST)
        self.assertEqual(nameless["reason"], LATER_DEED)
        # A real result still closes it as before.
        sold = checked(seen, {"deed": deed(deed_date="2026-09-12", recorded_on="2026-09-20")}, OWNER, LAST)
        self.assertEqual((sold["outcome"], sold["reason"]), ("sold_third_party", None))


class Refusing(Store):
    """The table before migration 20261229000200: the old outcome check."""

    def table(self, name):
        query = super().table(name)
        if name == "foreclosure_results":
            real = query.update

            def update(patch_):
                if patch_.get("outcome") == NO_SALE:
                    raise RuntimeError("{'code': '23514', 'message': 'new row violates check constraint'}")
                return real(patch_)
            query.update = update
        return query


class Pass(unittest.TestCase):
    def client(self, results, kind=Store):
        client = kind([lead()])
        client.tables["foreclosure_results"] = [dict(r) for r in results]
        return client

    def mark(self, client, day=TODAY):
        return module.ForeclosureResultsBot().record_no_sale(client, day)

    def outcomes(self, client):
        return {r["staging_id"]: r["outcome"] for r in client.tables["foreclosure_results"]}

    def test_only_qualifying_rows_are_marked_and_the_rest_are_counted(self):
        results = [ended(), ended(staging_id="yet", reason="no_deed_yet", open=True, next_check_on="2026-12-30"),
                   ended(staging_id="file", county="Hamilton"), ended(staging_id="state", county="Bedford"),
                   ended(staging_id="held", reason="parcel_not_matched"), ended(staging_id="unclear", reason=LATER_DEED),
                   ended(staging_id="never", reason="not_checked", last_checked_on=None),
                   ended(staging_id="live", county="Davidson County"), ended(staging_id="sold", outcome="sold_lender", reason=None)]
        client = self.client(results)
        with patch.object(readers, "reader_for", lambda county: {"Shelby": "shelby", "Davidson County": "davidson",
                                                                 "Hamilton": "hamilton", "Bedford": "comptroller"}[county]):
            notes = self.mark(client)
        self.assertEqual(notes, {"no_sale_left_unknown": 2, "no_sale_marked": 2})
        self.assertEqual(self.outcomes(client), {"a": NO_SALE, "live": NO_SALE, "yet": "unknown", "file": "unknown", "state": "unknown",
                                                 "held": "unknown", "unclear": "unknown", "never": "unknown", "sold": "sold_lender"})
        marked = next(r for r in client.tables["foreclosure_results"] if r["staging_id"] == "a")
        # The reason and the check dates stay, so the row can be put back by outcome alone.
        self.assertEqual((marked["reason"], marked["open"], marked["last_checked_on"], marked["checks"]),
                         ("no_deed_found", False, LAST.isoformat(), 7))

    def test_reads_are_thin_filtered_and_capped_and_the_write_is_guarded(self):
        client = self.client([ended(staging_id=f"{n:04d}") for n in range(module.NO_SALE_PER_RUN + 30)])
        self.assertEqual(self.mark(client), {"no_sale_marked": module.NO_SALE_PER_RUN})
        self.assertLessEqual(len(client.reads), 2)
        for read in client.reads:
            self.assertEqual(read["table"], "foreclosure_results")
            self.assertEqual(read["select"], module.NO_SALE_COLUMNS)
            self.assertNotIn("*", read["select"])
            self.assertEqual([f[:2] for f in read["filters"]], [("eq", "open"), ("eq", "outcome"), ("eq", "reason"),
                                                                ("gte", "sale_date"), ("lte", "sale_date"),
                                                                (read["filters"][5][0], "staging_id")])
            self.assertEqual([f[2] for f in read["filters"][:3]], [False, "unknown", "no_deed_found"])
        self.assertEqual(sum(r["rows"] for r in client.reads), module.NO_SALE_PER_RUN)
        self.assertEqual(len(client.updates), 1)
        write = client.updates[0]
        self.assertEqual(set(write["patch"]), {"outcome", "updated_at"})
        self.assertEqual([f[:2] for f in write["filters"]], [("in", "staging_id"), ("eq", "open"), ("eq", "outcome"), ("eq", "reason")])
        self.assertEqual(len(write["filters"][0][2]), module.NO_SALE_PER_RUN)
        # The next run takes what was left, and a third has nothing to do.
        self.assertEqual(self.mark(client), {"no_sale_marked": 30})
        del client.reads[:], client.updates[:]
        self.assertEqual(self.mark(client), {})
        self.assertEqual(client.updates, [])
        self.assertEqual(set(self.outcomes(client).values()), {NO_SALE})

    def test_rows_that_never_qualify_do_not_block_the_ones_behind_them(self):
        stuck = [ended(staging_id=f"0{n:03d}", county="Hamilton") for n in range(module.NO_SALE_PER_RUN)]
        client = self.client(stuck + [ended(staging_id="f000")])
        done = 0
        for offset in range(16):        # the start moves through the ids over sixteen days
            done += self.mark(client, TODAY + timedelta(days=offset)).get("no_sale_marked", 0)
        self.assertEqual((done, self.outcomes(client)["f000"]), (1, NO_SALE))

    def test_the_window_is_also_asked_of_the_database(self):
        recent = ended(sale_date=(TODAY - timedelta(days=CHECK_DAYS[-1] - 1)).isoformat())
        old = ended(staging_id="old", sale_date="2025-11-01", last_checked_on="2026-03-10")
        client = self.client([recent, old])
        self.assertEqual(self.mark(client), {})
        self.assertEqual(sum(r["rows"] for r in client.reads), 0)

    def test_before_the_migration_the_rows_stay_as_they_were(self):
        client = self.client([ended(), ended(staging_id="b")], kind=Refusing)
        before = [dict(r) for r in client.tables["foreclosure_results"]]
        self.assertEqual(self.mark(client), {"no_sale_waiting_for": "migration 20261229000200", "no_sale_held_back": 2})
        self.assertEqual(client.tables["foreclosure_results"], before)

    def test_any_other_failure_is_not_taken_for_the_missing_migration(self):
        class Down(Store):
            def table(self, name):
                query = super().table(name)

                def update(patch_):
                    raise RuntimeError("connection reset")
                query.update = update
                return query
        with self.assertRaises(RuntimeError):
            self.mark(self.client([ended()], kind=Down))


class Later(unittest.TestCase):
    """The second look still covers a marked row."""

    def look(self, client, day):
        bot = module.ForeclosureResultsBot()
        return bot.close_unknown(client, bot._open(client), day)

    def client(self, deeds, **over):
        client = Store([lead()])
        client.tables["foreclosure_results"] = [ended(outcome=NO_SALE, **over)]
        client.tables["trustee_deeds"] = [dict(d) for d in deeds]
        return client

    def test_a_deed_listed_after_the_last_check_makes_it_a_sale(self):
        client = self.client([listed(recorded_on="2027-01-15")])
        notes = self.look(client, date(2027, 1, 20))
        got = client.tables["foreclosure_results"][0]
        self.assertEqual((got["outcome"], got["reason"], got["recorded_on"], got["open"]),
                         ("sold_third_party", "listed_trustee_deed", "2027-01-15", False))
        self.assertEqual((notes["closer_looked"], notes["closer_closed"]), (1, 1))

    def test_without_one_it_stays_and_is_counted_apart_from_unknown(self):
        # A deed the last check already read past changes nothing either.
        client = self.client([listed(recorded_on="2026-12-01")])
        client.tables["foreclosure_results"].append(row(staging_id="b", reason="no_deed_yet"))
        client.tables["homeowner_requests_staging"].append(lead("b", "200 Example St, Memphis, TN 38100"))
        notes = self.look(client, TODAY)
        self.assertEqual(notes, {"closer_looked": 2, "closer_closed": 0, "closer_no_sale_county_check_read_past_the_deed": 1,
                                 "closer_unknown_no_deed_yet": 1})
        self.assertEqual(client.tables["foreclosure_results"][0]["outcome"], NO_SALE)

    def test_a_marked_row_over_a_year_old_is_no_longer_read(self):
        client = self.client([listed(recorded_on="2026-01-15")], sale_date="2025-11-01", first_sale_date="2025-11-01")
        self.assertEqual(self.look(client, date(2027, 1, 20)), {})


class Run(unittest.TestCase):
    def go(self, client, **patches):
        real = datetime

        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return real(TODAY.year, TODAY.month, TODAY.day, 18, tzinfo=timezone.utc)

        self.health = []
        with patch.object(module, "_supabase", return_value=client), patch.object(module, "datetime", Clock), \
                patch.object(module.ForeclosureResultsBot, "_report_health", lambda bot, **kw: self.health.append(kw)), \
                patch.object(readers, "davidson_trustee_deeds", return_value=[]), \
                patch.object(readers.ShelbyDeeds, "_get", side_effect=readers.Unread), \
                patch.multiple(module.ForeclosureResultsBot, _late=module.ForeclosureResultsBot._late, **patches):
            return module.run()

    def client(self, kind=Store):
        client = kind([lead()])
        client.tables["foreclosure_results"] = [ended()]
        client.tables["trustee_deeds"] = []
        return client

    def test_the_run_marks_it_and_says_so_in_the_health_row(self):
        client = self.client()
        self.assertEqual(self.go(client)["status"], "ok")
        self.assertEqual(client.tables["foreclosure_results"][0]["outcome"], NO_SALE)
        notes = self.health[0]["notes"]
        self.assertEqual((notes["no_sale_marked"], notes["closer_no_sale_no_deed_found"]), (1, 1))
        self.assertEqual(self.health[0]["parsed_count"], 0)         # not a sale, so not a decided result
        self.assertNotIn("Example", str(notes))
        self.go(client)
        self.assertNotIn("no_sale_marked", self.health[0]["notes"])     # the second run's own row

    def test_deployed_before_the_migration_it_reports_and_changes_nothing(self):
        client = self.client(Refusing)
        self.assertEqual(self.go(client)["status"], "ok")
        notes = self.health[0]["notes"]
        self.assertEqual((notes["no_sale_waiting_for"], notes["no_sale_held_back"]), ("migration 20261229000200", 1))
        self.assertEqual((client.tables["foreclosure_results"][0]["outcome"], client.tables["foreclosure_results"][0]["reason"]),
                         ("unknown", "no_deed_found"))
        self.assertIsNone(self.health[0]["error_message"])

    def test_a_failure_here_does_not_hide_the_rest_of_the_run(self):
        def broken(bot, client, today):
            raise RuntimeError("100 Example St")
        client = self.client()
        self.assertEqual(self.go(client, record_no_sale=broken)["status"], "ok")
        notes = self.health[0]["notes"]
        self.assertEqual((notes["no_sale_not_run"], notes["closer_looked"]), ("RuntimeError", 1))
        self.assertNotIn("Example", str(notes))


class ShadowTier(unittest.TestCase):
    DAY = date(2027, 6, 14)
    OLD = DAY - timedelta(days=150)

    def lead(self, key, result, **over):
        ranked_on = (self.OLD - timedelta(days=30)).isoformat()
        return {"key": key, "bot_source": "court_notices", "county": "Davidson", "first_ranked_on": ranked_on,
                "first_sale_date": self.OLD.isoformat(), "sale_date": self.OLD.isoformat(), "moved_count": 0, "result": result,
                "open": False, "buyer_kind": None, "has_reader": True, "events": [], "review": "pending", "rejection_reason": None,
                "contact": False, "ranked": {"property_value": 250000, "fit_label": "Foreclosure", "distress_type": "TRUSTEE_NOTICE",
                                             "sale_date": self.OLD.isoformat()}, "now": {}, **over}

    def leads(self):
        return ([self.lead(f"n{i}", rl.NO_SALE) for i in range(3)] + [self.lead("g", "sold_third_party"), self.lead("b", "sold_lender")])

    def test_it_is_its_own_tier_and_never_owner_acted_by_itself(self):
        self.assertEqual(rl.classify(self.lead("a", rl.NO_SALE), self.DAY), "no_sale_recorded")
        self.assertNotIn(rl.NO_SALE, rl.GOOD + rl.BAD)
        self.assertEqual(rl.classify(self.lead("a", "unknown"), self.DAY), "no_recorded_outcome")
        # What was recorded about the lead still comes first.
        after = (self.OLD - timedelta(days=20)).isoformat()
        acted = self.lead("a", rl.NO_SALE, events=[{"kind": "postponed", "old_date": None, "new_date": None, "seen_on": after}])
        self.assertEqual(rl.classify(acted, self.DAY), "good_owner_acted")
        self.assertEqual(rl.classify(self.lead("a", rl.NO_SALE, contact=True), self.DAY), "good_contact")
        self.assertEqual(rl.classify(self.lead("a", rl.NO_SALE, review="rejected", rejection_reason="not a real lead"), self.DAY), "bad_rejected")
        recent = (self.DAY - timedelta(days=100)).isoformat()
        self.assertEqual(rl.classify(self.lead("a", rl.NO_SALE, sale_date=recent), self.DAY), "window_open")

    def test_by_default_it_is_reported_apart_and_stays_out_of_the_rate(self):
        self.assertFalse(rl.NO_SALE_COUNTS_AS_GOOD)
        notes = rl.analyze(self.leads(), self.DAY)
        self.assertEqual(notes["tiers"], {"bad_lender": 1, "good_sold": 1, "no_sale_recorded": 3})
        self.assertEqual((notes["cohort"]["rated"], notes["cohort"]["good"], notes["cohort"]["bad"]), (2, 1, 1))
        self.assertEqual(notes["signals"]["fit_label"]["groups"]["foreclosure"][:2], [1, 2])
        line = [n for n in notes["not_judged"] if "no completed sale on record" in n]
        self.assertEqual(len(line), 1)
        self.assertTrue(line[0].startswith("3 leads") and line[0].endswith("not in the good or bad rate"))
        text = rl.render({**notes, "shadow": {}})
        self.assertIn("  no_sale_recorded: 3", text)
        self.assertIn(line[0], text)
        self.assertNotIn("\u2014", text)

    def test_the_switch_rates_it_as_good_and_keeps_its_own_count(self):
        with patch.object(rl, "NO_SALE_COUNTS_AS_GOOD", True):
            notes = rl.analyze(self.leads(), self.DAY)
        self.assertEqual(notes["tiers"], {"bad_lender": 1, "good_sold": 1, "no_sale_recorded": 3})
        self.assertEqual((notes["cohort"]["rated"], notes["cohort"]["good"], notes["cohort"]["bad"]), (5, 4, 1))
        self.assertEqual(notes["signals"]["fit_label"]["groups"]["foreclosure"][:2], [4, 5])
        self.assertTrue(any(n.endswith("rated as good (NO_SALE_COUNTS_AS_GOOD is on)") for n in notes["not_judged"]))

    def test_the_weekly_step_passes_the_outcome_through(self):
        self.assertEqual(rl.NO_SALE, NO_SALE)


if __name__ == "__main__":
    unittest.main()
