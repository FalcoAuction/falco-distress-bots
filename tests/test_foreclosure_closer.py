"""The second look at unknown foreclosure results: each closing rule, each
refusal, the reads it makes and the paths where it does nothing. Invented
people, addresses, parcels and instruments; no network."""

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

from src.bots import _foreclosure_closer as closer, _foreclosure_readers as readers  # noqa: E402
from src.bots import foreclosure_results_bot as module  # noqa: E402
from src.bots._foreclosure_outcome import decide  # noqa: E402
from tests.test_foreclosure_results import Store  # noqa: E402

TODAY = date(2026, 12, 28)
SALE = "2026-12-03"
OWNER = "Pat Example"
STREET = "100 Example St, Memphis, TN 38100"


def row(**over):
    return {"staging_id": "a", "bot_source": "memphis_daily_news", "county": "Shelby", "first_sale_date": SALE,
            "sale_date": SALE, "moved_count": 0, "first_seen_on": "2026-11-02", "first_ranked_on": "2026-11-10",
            "last_ranked_on": "2026-11-12", "best_rank": 40, "outcome": "unknown", "reason": "source_not_read",
            "buyer": None, "price": None, "deed_date": None, "recorded_on": None, "evidence_source": None,
            "evidence_ref": None, "open": True, "checks": 0, "last_checked_on": None, "next_check_on": "2026-12-13", **over}


def listed(**over):
    return {"county": "shelby", "instrument": "26000001", "recorded_on": "2026-12-10", "deed_date": None,
            "address": "100 EXAMPLE ST", "price": 150000, "buyer_kind": "third_party", "lead_check": "had",
            "staging_id": "a", "checked_on": "2026-12-20", **over}


def lead(i="a", address=STREET, county="Shelby", **over):
    return {"id": i, "bot_source": "memphis_daily_news", "county": county, "property_address": address,
            "full_name": OWNER, "owner_name_records": None, "trustee_sale_date": SALE,
            "staged_at": "2026-11-03T02:00:00+00:00", "parcel_key": None, "raw_payload": {}, "phone_metadata": {}, **over}


def decided(**over):
    return row(**{"staging_id": "b", "outcome": "sold_lender", "reason": None, "buyer": "EXAMPLE BANK NA", "price": None,
                  "deed_date": "2026-12-04", "recorded_on": "2026-12-10", "evidence_source": "Shelby County Register of Deeds",
                  "evidence_ref": "instrument 26000001", "open": False, "next_check_on": None, **over})


class SameHouse(unittest.TestCase):
    def place(self, **over):
        return closer.place({"county": "Davidson", "property_address": "100 Example St, Nashville, TN 37200", **over})

    def test_the_same_street_unit_and_zip(self):
        self.assertEqual(closer.same_house(self.place(), self.place()), "address")
        self.assertIsNone(closer.same_house(self.place(), self.place(property_address="100 Example St, Nashville, TN 37201")))
        self.assertIsNone(closer.same_house(self.place(), self.place(property_address="100 Example St Unit 4, Nashville, TN 37200")))
        # No ZIP on one side: the street name repeats across a county.
        self.assertIsNone(closer.same_house(self.place(), self.place(property_address="100 Example St, Nashville, TN")))

    def test_a_parcel_key_alone_is_not_enough(self):
        key = {"parcel_key": "davidson|00000000100"}
        other = "900 Other Rd, Nashville, TN"
        self.assertIsNone(closer.same_house(self.place(**key), self.place(**key, property_address=other)))
        self.assertEqual(closer.same_house(self.place(**key), self.place(**key, property_address="100 Example St, Nashville, TN")), "parcel")
        printed = {**key, "parcel": "000-00-0-001.00"}
        self.assertEqual(closer.same_house(self.place(**printed), self.place(**printed, property_address="Lot 4")), "parcel")
        self.assertIsNone(closer.same_house(self.place(**printed), self.place(**key, property_address="Lot 4")))
        self.assertIsNone(closer.same_house(self.place(**printed), self.place(**printed, property_address="900 Other Rd, Nashville, TN 37299")))

    def test_the_document_parcel_is_compared_in_the_keys_spelling(self):
        self.assertTrue(self.place(parcel_key="davidson|000000A00100CO", notice_parcel="000000A00100")["document_parcel"])
        self.assertTrue(closer.place({"county": "Shelby", "parcel_key": "shelby|D0242NE00083", "parcel": "D0242N0E000830"})["document_parcel"])
        self.assertFalse(self.place(parcel_key="davidson|00000000100", parcel="00000000200")["document_parcel"])
        self.assertFalse(self.place(parcel="00000000100")["document_parcel"])


class Listed(unittest.TestCase):
    def got(self, *deeds, owner=OWNER, today=TODAY, **over):
        return closer.from_listed(row(**over), [{"own": True, **d} for d in deeds], owner, today)

    def test_a_listed_deed_after_the_sale_is_a_sale(self):
        result, why = self.got(listed())
        self.assertEqual((result["outcome"], result["reason"], why), ("sold_third_party", "listed_trustee_deed", None))
        self.assertEqual((result["evidence_source"], result["evidence_ref"], result["recorded_on"], result["price"]),
                         ("Shelby County Register of Deeds", "instrument 26000001", "2026-12-10", 150000))
        self.assertEqual(self.got(listed(buyer_kind="lender", price=None))[0]["outcome"], "sold_lender")
        self.assertEqual(self.got(listed(buyer_kind="unclear"))[0]["outcome"], "sold_buyer_unclear")
        self.assertEqual(self.got({**listed(), "own": False})[0]["reason"], "listed_trustee_deed_same_house")

    def test_no_buyer_is_ever_written(self):
        for kind in ("lender", "third_party", "unclear"):
            self.assertIsNone(self.got(listed(buyer_kind=kind))[0]["buyer"])

    def test_without_a_price_only_a_lender_settles_it(self):
        for kind in ("third_party", "unclear", None, "something else"):
            self.assertEqual(self.got(listed(buyer_kind=kind, price=None)), (None, "listed_deed_not_conclusive"), kind)
            self.assertEqual(self.got(listed(buyer_kind=kind, price=0)), (None, "listed_deed_not_conclusive"), kind)

    def test_the_deed_must_fall_in_the_window(self):
        self.assertEqual(self.got(listed(recorded_on="2026-12-02")), (None, None))
        self.assertEqual(self.got(listed(deed_date="2026-12-02")), (None, None))
        self.assertEqual(self.got(listed(recorded_on="2027-06-02")), (None, None))      # day 181
        self.assertEqual(self.got(listed(recorded_on="2027-06-01"))[0]["outcome"], "sold_third_party")
        self.assertEqual(self.got(listed(recorded_on=SALE))[0]["outcome"], "sold_third_party")

    def test_davidsons_label_is_shared_with_family_trusts(self):
        metro = {"county": "davidson", "instrument": "TR-20261210 0000001", "deed_date": "2026-12-04"}
        result, _ = self.got(listed(**metro))
        self.assertEqual((result["outcome"], result["evidence_source"], result["evidence_ref"]),
                         ("sold_third_party", "Metro Nashville parcel record", "TR-20261210 0000001"))
        self.assertEqual(self.got(listed(**metro), owner="EXAMPLE FAMILY TRUST"), (None, "listed_deed_not_conclusive"))
        self.assertEqual(self.got(listed(**metro), owner=None), (None, "listed_deed_not_conclusive"))
        self.assertEqual(self.got(listed(**metro, buyer_kind="lender"), owner=None)[0]["outcome"], "sold_lender")

    def test_two_deeds_that_disagree_decide_nothing(self):
        later = listed(instrument="26000002", recorded_on="2026-12-20", buyer_kind="lender")
        self.assertEqual(self.got(listed(), later), (None, "listed_deeds_disagree"))
        same = self.got(listed(), {**later, "buyer_kind": "third_party"})[0]
        self.assertEqual(same["evidence_ref"], "instrument 26000001")        # the first recorded

    def test_the_county_check_goes_first(self):
        # Its check came due on the 13th: the list stands in from the 27th.
        self.assertEqual(self.got(listed(), today=date(2026, 12, 26)), (None, "left_to_the_county_check"))
        self.assertEqual(self.got(listed(), today=date(2026, 12, 27))[0]["outcome"], "sold_third_party")
        self.assertEqual(self.got(listed(recorded_on="2026-12-02"), today=date(2026, 12, 20)), (None, None))
        ended = {"open": False, "next_check_on": None, "reason": "no_deed_found", "last_checked_on": "2026-12-09"}
        self.assertEqual(self.got(listed(), today=date(2026, 12, 11), **ended)[0]["outcome"], "sold_third_party")

    def test_a_deed_the_county_check_read_past_is_left(self):
        for reason in ("no_deed_yet", "no_deed_found", "source_not_read"):
            self.assertEqual(self.got(listed(), reason=reason, last_checked_on="2026-12-10"),
                             (None, "county_check_read_past_the_deed"), reason)
        self.assertEqual(self.got(listed(), reason="no_deed_yet", last_checked_on="2026-12-09")[0]["outcome"], "sold_third_party")
        # A check that never matched a parcel read no deed at all.
        for reason in closer.HOLDS:
            self.assertEqual(self.got(listed(), reason=reason, last_checked_on="2026-12-20")[0]["outcome"], "sold_third_party", reason)

    def test_a_county_with_no_deed_list_or_a_deed_with_no_number(self):
        self.assertEqual(self.got(listed(county="knox")), (None, None))
        self.assertEqual(self.got(listed(instrument=None)), (None, None))

    def test_a_kept_buyer_kind_never_makes_ownership_changed(self):
        deed = {"trustee_deed": False, "buyer": None, "buyer_kind": "lender", "price": 150000, "deed_date": "2026-12-04",
                "recorded_on": None, "source": "County", "ref": None}
        self.assertIsNone(decide(deed, SALE, OWNER))


class Copied(unittest.TestCase):
    def got(self, *others, owner=OWNER, **over):
        return closer.from_same_house(row(**over), list(others), owner)

    def test_the_result_is_copied_as_it_stands(self):
        result, why = self.got(decided())
        self.assertIsNone(why)
        self.assertEqual(result, {"outcome": "sold_lender", "buyer": "EXAMPLE BANK NA", "price": None, "deed_date": "2026-12-04",
                                  "recorded_on": "2026-12-10", "evidence_source": "Shelby County Register of Deeds",
                                  "evidence_ref": "instrument 26000001", "reason": "same_house_result"})

    def test_a_change_of_owner_stays_a_change_of_owner(self):
        changed = decided(outcome="ownership_changed")
        self.assertEqual(self.got(changed)[0]["outcome"], "ownership_changed")
        self.assertEqual(self.got(decided(outcome="ownership_changed", buyer=None)), (None, None))
        self.assertEqual(self.got(decided(outcome="ownership_changed", buyer="EXAMPLE PAT")), (None, None))
        self.assertEqual(self.got(changed, owner=None)[0]["outcome"], "ownership_changed")

    def test_what_is_not_a_result_is_not_copied(self):
        for outcome in ("unknown", "pending", "moved"):
            self.assertEqual(self.got(decided(outcome=outcome)), (None, None), outcome)
        self.assertEqual(self.got(), (None, None))

    def test_the_other_records_deed_must_fall_in_this_rows_window(self):
        self.assertEqual(self.got(decided(), sale_date="2026-12-05"), (None, "same_house_result_outside_window"))
        self.assertEqual(self.got(decided(), sale_date="2026-05-01"), (None, "same_house_result_outside_window"))
        self.assertEqual(self.got(decided(deed_date=None, recorded_on=None)), (None, "same_house_result_outside_window"))
        # An earlier advertised date of the same sale is inside it.
        self.assertEqual(self.got(decided(), sale_date="2026-11-05")[0]["outcome"], "sold_lender")

    def test_a_result_this_rows_own_check_read_past_is_not_copied(self):
        self.assertEqual(self.got(decided(), reason="no_deed_yet", last_checked_on="2026-12-13"),
                         (None, "county_check_read_past_the_deed"))
        self.assertEqual(self.got(decided(), reason="no_deed_yet", last_checked_on="2026-12-09")[0]["outcome"], "sold_lender")
        self.assertEqual(self.got(decided(), reason="several_parcels", last_checked_on="2026-12-13")[0]["outcome"], "sold_lender")
        # A copy needs no wait: the other record's county check already read the deed.
        self.assertEqual(closer.from_same_house(row(next_check_on="2026-12-27"), [decided()], OWNER)[0]["outcome"], "sold_lender")

    def test_a_sale_outranks_a_later_change_and_two_sales_must_agree(self):
        resale = decided(outcome="ownership_changed", buyer="SAMPLE HOMES LLC", deed_date="2026-12-20", evidence_ref="book 1")
        self.assertEqual(self.got(resale, decided())[0]["outcome"], "sold_lender")
        self.assertEqual(self.got(decided(), decided(outcome="sold_third_party")), (None, "same_house_results_disagree"))


class Cause(unittest.TestCase):
    def test_one_label_per_row(self):
        event = {"kind": "cancelled", "old_date": SALE, "new_date": None}
        self.assertEqual(closer.cause(row(), []), "source_not_read")
        self.assertEqual(closer.cause(row(reason=None), []), "not_checked")
        self.assertEqual(closer.cause(row(), [event]), "cancelled_notice_seen")
        self.assertEqual(closer.cause(row(), [{**event, "old_date": None}]), "cancelled_notice_seen")
        self.assertEqual(closer.cause(row(), [{**event, "old_date": "2026-10-01"}]), "source_not_read")    # an earlier date's notice
        self.assertEqual(closer.cause(row(), [{**event, "kind": "postponed"}]), "postponed_notice_seen")
        self.assertEqual(closer.cause(row(), [{**event, "kind": "not_listed"}]), "left_the_sale_list")
        self.assertEqual(closer.cause(row(), [event], "listed_deed_not_conclusive"), "listed_deed_not_conclusive")
        # Only a short plain label can reach a count key.
        self.assertEqual(closer.cause(row(reason="100 Example St"), []), "other")

    def test_a_cancel_notice_is_never_an_outcome(self):
        self.assertEqual(closer.closed(row(), {"outcome": "sold_lender", "reason": "x"})["open"], False)
        self.assertNotIn("cancelled", closer.CODES + ("sold_lender", "sold_third_party", "sold_buyer_unclear", "ownership_changed"))


class NoParcelKey(Store):
    """The staging table before the parcel key migration."""

    def table(self, name):
        query = super().table(name)
        if name == "homeowner_requests_staging":
            real = query.select

            def select(columns="*", **kw):
                if "parcel_key" in columns:
                    raise RuntimeError("{'code': '42703', 'message': 'column homeowner_requests_staging.parcel_key does not exist'}")
                return real(columns, **kw)
            query.select = select
        return query


class Look(unittest.TestCase):
    def look(self, client, day=TODAY):
        bot = module.ForeclosureResultsBot()
        self.rows = bot._open(client)
        del client.reads[:]
        return bot.close_unknown(client, self.rows, day)

    def client(self, leads, results, deeds=(), kind=Store):
        client = kind(leads)
        client.tables["foreclosure_results"] = [dict(r) for r in results]
        client.tables["trustee_deeds"] = [dict(d) for d in deeds]
        return client

    def result(self, client, sid="a"):
        return next(r for r in client.tables["foreclosure_results"] if r["staging_id"] == sid)

    def test_a_deed_the_weekly_list_tied_to_this_lead(self):
        client = self.client([lead()], [row()], [listed()])
        notes = self.look(client)
        got = self.result(client)
        self.assertEqual((got["outcome"], got["reason"], got["open"], got["next_check_on"], got["buyer"]),
                         ("sold_third_party", "listed_trustee_deed", False, None, None))
        self.assertEqual((got["evidence_ref"], got["recorded_on"], got["checks"]), ("instrument 26000001", "2026-12-10", 0))
        self.assertEqual(notes, {"closer_looked": 1, "closer_closed": 1, "closer_closed_listed_trustee_deed": 1})
        self.assertFalse(self.rows["a"]["open"])        # the run's own copy follows

    def test_a_deed_tied_to_another_record_at_the_same_street_and_zip(self):
        leads = [lead(), lead("b", bot_source="shelby_substitute_trustee")]
        client = self.client(leads, [row()], [listed(staging_id="b")])
        notes = self.look(client)
        self.assertEqual((self.result(client)["outcome"], self.result(client)["reason"]),
                         ("sold_third_party", "listed_trustee_deed_same_house"))
        self.assertEqual(notes["closer_closed_listed_trustee_deed_same_house"], 1)

    def test_a_deed_at_the_same_house_number_on_another_street_is_left(self):
        leads = [lead(), lead("b", "100 Example Station Rd, Memphis, TN 38100")]
        client = self.client(leads, [row()], [listed(staging_id="b", address="100 EXAMPLE STATION RD")])
        notes = self.look(client)
        self.assertEqual(self.result(client)["outcome"], "unknown")
        self.assertEqual(notes, {"closer_looked": 1, "closer_closed": 0, "closer_unknown_source_not_read": 1})

    def test_two_unknown_records_of_one_house_share_the_deed(self):
        client = self.client([lead(), lead("b")], [row(), row(staging_id="b")], [listed()])
        notes = self.look(client)
        self.assertEqual({r["staging_id"]: r["reason"] for r in client.tables["foreclosure_results"]},
                         {"a": "listed_trustee_deed", "b": "listed_trustee_deed_same_house"})
        self.assertEqual(notes["closer_closed"], 2)

    def test_the_result_of_another_record_on_the_same_parcel(self):
        key = "shelby|D0242NE00083"
        leads = [lead(address="Lot 4", parcel_key=key, raw_payload={"extracted": {"parcel": "D0242N E00083"}}),
                 lead("b", parcel_key=key, raw_payload={"parcel": "D0242N0E000830"})]
        client = self.client(leads, [row(reason="no_usable_address"), decided()])
        notes = self.look(client)
        got = self.result(client)
        self.assertEqual((got["outcome"], got["reason"], got["buyer"], got["evidence_ref"], got["open"]),
                         ("sold_lender", "same_house_result", "EXAMPLE BANK NA", "instrument 26000001", False))
        self.assertEqual(notes["closer_closed_same_house_result"], 1)
        self.assertEqual(self.result(client, "b"), decided())       # the source row is not touched

    def test_a_shared_parcel_key_on_two_streets_closes_nothing(self):
        key = "shelby|D0242NE00083"
        leads = [lead(parcel_key=key), lead("b", "900 Other Rd, Memphis, TN 38100", parcel_key=key)]
        client = self.client(leads, [row(), decided()])
        self.look(client)
        self.assertEqual(self.result(client), row())

    def test_another_countys_record_is_never_the_same_house(self):
        leads = [lead(), lead("b", county="Fayette")]
        client = self.client(leads, [row()], [listed(staging_id="b")])
        self.look(client)
        self.assertEqual(self.result(client)["outcome"], "unknown")

    def test_rows_whose_county_checks_ended_are_looked_at_again(self):
        ended = row(open=False, reason="no_deed_found", next_check_on=None, checks=7, last_checked_on="2026-12-20",
                    sale_date="2026-08-20", first_sale_date="2026-08-20")
        client = self.client([lead()], [ended], [listed(recorded_on="2027-01-15")])
        notes = self.look(client, date(2027, 1, 20))
        self.assertEqual((self.result(client)["outcome"], notes["closer_closed"]), ("sold_third_party", 1))
        old = self.client([lead()], [{**ended, "sale_date": "2025-11-01"}], [listed()])
        self.assertEqual(self.look(old, date(2027, 1, 20)), {})          # over a year old: not read at all

    def test_what_stays_unknown_is_counted_by_cause(self):
        leads = [lead(), lead("b", "200 Example St, Memphis, TN 38100"), lead("c", "300 Example St, Memphis, TN 38100")]
        results = [row(), row(staging_id="b", reason="no_deed_yet"), row(staging_id="c", reason="no_deed_yet"),
                   row(staging_id="gone", reason="lead_record_gone"), row(staging_id="ahead", outcome="pending", sale_date="2027-02-01")]
        client = self.client(leads, results, [listed(price=None)])
        client.tables["sale_date_events"] = [{"staging_id": "c", "kind": "cancelled", "old_date": SALE, "new_date": None}]
        notes = self.look(client)
        self.assertEqual(notes, {"closer_looked": 4, "closer_closed": 0, "closer_unknown_listed_deed_not_conclusive": 1,
                                 "closer_unknown_no_deed_yet": 1, "closer_unknown_cancelled_notice_seen": 1,
                                 "closer_unknown_lead_record_gone": 1})
        self.assertEqual({r["staging_id"]: r["outcome"] for r in client.tables["foreclosure_results"]},
                         {"a": "unknown", "b": "unknown", "c": "unknown", "gone": "unknown", "ahead": "pending"})
        self.assertNotIn("updated_at", self.result(client))     # nothing was written back

    def test_before_the_parcel_key_column_exists(self):
        client = self.client([lead()], [row()], [listed()], kind=NoParcelKey)
        notes = self.look(client)
        self.assertEqual(self.result(client)["outcome"], "sold_third_party")
        self.assertEqual(notes["closer_parcel_key"], "not available yet")

    def test_every_read_is_thin_and_by_key(self):
        key = "shelby|D0242NE00083"
        leads = [lead(parcel_key=key), lead("b", parcel_key=key), lead("far", "9 Unrelated Way, Memphis, TN 38100")]
        client = self.client(leads, [row(), decided(), row(staging_id="shut", open=False)],
                             [listed(staging_id="b"), listed(instrument="26000009", staging_id="far", address="9 UNRELATED WAY")])
        self.look(client)
        staging = client.staging_reads()
        self.assertTrue(staging)
        for read in staging:
            self.assertNotIn("*", read["select"])
            self.assertEqual([f[1] for f in read["filters"] if f[0] == "in"] or None, [read["filters"][0][1]])
            self.assertIn(read["filters"][0][1], ("id", "parcel_key"))
            self.assertLessEqual(len(read["filters"][0][2]), 100)
        self.assertEqual(client.heavy_ids("raw_payload") + client.heavy_ids("phone_metadata"), [])
        self.assertNotIn("far", {i for read in staging for i in read["ids"]})       # a deed at another house number is not followed
        for read in client.reads:
            if read["table"] == "trustee_deeds":
                self.assertEqual([f[:2] for f in read["filters"]][:3], [("eq", "county"), ("eq", "lead_check"), ("gte", "recorded_on")])
                self.assertNotIn("*", read["select"])
            if read["table"] == "sale_date_events":
                self.assertEqual(read["filters"][0][:2], ("in", "staging_id"))
            if read["table"] == "foreclosure_results":
                first = read["filters"][0]
                self.assertTrue(first[:2] == ("in", "staging_id") or first == ("eq", "open", False), read["filters"])
        self.assertLessEqual(len(client.reads), 9)
        self.assertEqual((client.updates, client.rpcs, client.inserts), ([], [], []))      # staging is never written
        self.assertEqual(self.result(client)["reason"], "listed_trustee_deed_same_house")

    def test_a_long_list_is_capped_and_covered_in_turns(self):
        many = [row(staging_id=f"{n:04d}") for n in range(module.CLOSER_ROWS + 50)]
        seen = set()
        for day in (TODAY, date(2026, 12, 24)):
            client = self.client([], many)
            self.assertEqual(self.look(client, day), {"closer_looked": module.CLOSER_ROWS, "closer_closed": 0,
                                                      "closer_unknown_source_not_read": module.CLOSER_ROWS})
            seen |= {i for read in client.staging_reads() for f in read["filters"] for i in f[2]}
        self.assertEqual(len(seen), len(many))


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
                patch.object(readers.ShelbyDeeds, "_get", side_effect=readers.Unread):
            if patches:
                with patch.multiple(module.ForeclosureResultsBot, **patches):
                    return module.run()
            return module.run()

    def client(self):
        client = Store([lead()])
        client.tables["foreclosure_results"] = [row()]
        client.tables["trustee_deeds"] = [listed()]
        return client

    def test_the_run_closes_it_and_the_health_row_counts_it(self):
        client = self.client()
        self.assertEqual(self.go(client)["status"], "ok")
        self.assertEqual(client.tables["foreclosure_results"][0]["outcome"], "sold_third_party")
        notes = self.health[0]["notes"]
        self.assertEqual((notes["shelby_not_read"], notes["closer_closed_listed_trustee_deed"], self.health[0]["parsed_count"]), (1, 1, 1))
        self.assertTrue(all(isinstance(v, (int, str)) for v in notes.values()))
        self.assertNotIn("Example", str(notes))

    def test_no_credentials(self):
        with patch.object(module.ForeclosureResultsBot, "close_unknown") as look:
            self.assertEqual(self.go(None)["status"], "no_supabase")
        look.assert_not_called()

    def test_before_the_results_tables_exist(self):
        class NoTables(Store):
            def table(self, name):
                if name in ("trustee_deeds", "foreclosure_results"):
                    raise RuntimeError("{'code': 'PGRST205', 'message': 'Could not find the table'}")
                return super().table(name)
        client = NoTables([lead()])
        self.assertEqual(self.go(client)["status"], "ok")
        self.assertEqual(self.health[0]["notes"], {"waiting_for": "migration 20261224000100"})
        self.assertEqual((client.reads, client.inserts, client.updates), ([], [], []))

    def test_a_failed_second_look_does_not_hide_the_checks(self):
        def broken(bot, client, rows, today):
            raise RuntimeError("100 Example St")
        client = self.client()
        self.assertEqual(self.go(client, close_unknown=broken)["status"], "ok")
        notes = self.health[0]["notes"]
        self.assertEqual((notes["closer_not_run"], notes["shelby_not_read"]), ("RuntimeError", 1))
        self.assertIsNone(self.health[0]["error_message"])
        self.assertEqual(client.tables["foreclosure_results"][0]["outcome"], "unknown")


if __name__ == "__main__":
    unittest.main()
