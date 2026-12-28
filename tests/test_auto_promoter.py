"""auto_promoter: what keeps a row that meets the promotion rule out of the
live table. Invented people and addresses."""
import os
import unittest
from unittest import mock

from src.bots import auto_promoter_bot as promoter
from tests._fake_supabase import FakeClient

STAGING, LIVE = "homeowner_requests_staging", "homeowner_requests"


def lead(n, **over):
    """A foreclosure that meets the promotion rule."""
    return {"id": f"{n:06d}", "staging_status": "pending", "bot_source": "tn_public_notice", "county": "Davidson",
            "distress_type": "PRE_FORECLOSURE", "property_address": f"{n} Testseed Lane, Nashville, TN 37000",
            "owner_name_records": f"ORLIN TESTBY{n}", "pipeline_lead_key": f"k{n}", "property_value": 300000,
            "mortgage_balance": 100000, "raw_payload": {},
            "phone_metadata": {"rod_lookup": {"original_principal": 175000, "document_date": "2014-05-02"}}, **over}


def card(route, **more):
    return {"pilot_review": {"version": "pilot-review-1", "lane": "pre_foreclosure", "route": route, **more}}


def promote(client):
    with mock.patch.object(promoter, "_supabase", lambda: client), \
            mock.patch.object(promoter, "land_gate", lambda row, client=None: True), \
            mock.patch.object(promoter, "record_field"), \
            mock.patch.object(promoter.AutoPromoterBot, "_report_health"), \
            mock.patch.dict(os.environ, {"FALCO_PAID_DATA_ENABLED": "0"}):
        return promoter.AutoPromoterBot().run()


def promoted_keys(client):
    return sorted(row["pipeline_lead_key"] for table, row in client.inserts if table == LIVE)


class ReviewCardTests(unittest.TestCase):
    def test_only_removed_and_research_hold_refuse(self):
        for route, refused in [("removed", "removed"), ("research_hold", "research_hold"), ("first_trace_review", None),
                               ("professional_relationship", None), ("REMOVED", None), ("", None), (None, None)]:
            self.assertEqual(promoter.review_refusal({"raw_payload": card(route)}), refused, route)
        for row in ({}, {"raw_payload": None}, {"raw_payload": "text"}, {"raw_payload": {}}, {"raw_payload": {"pilot_review": None}},
                    {"raw_payload": {"pilot_review": "removed"}}, {"raw_payload": {"probate_review": {"route": "removed"}}}):
            self.assertIsNone(promoter.review_refusal(row), row)

    def test_a_removed_or_held_card_is_not_promoted_and_the_others_are(self):
        client = FakeClient([lead(1, raw_payload=card("removed")), lead(2, raw_payload=card("research_hold")),
                             lead(3, raw_payload=card("first_trace_review")), lead(4, raw_payload=card("professional_relationship")),
                             lead(5), lead(6, raw_payload={"pilot_review": None})])
        result = promote(client)
        self.assertEqual(promoted_keys(client), ["k3", "k4", "k5", "k6"])
        self.assertEqual((result["held_review_removed"], result["held_review_research_hold"], result["promoted"]), (1, 1, 4))
        self.assertEqual(result["attempted"], 4, "a refused card is not an attempt")
        self.assertEqual(client.written_ids(), ["000003", "000004", "000005", "000006"])
        for held in ("000001", "000002"):
            self.assertEqual(client.row(held)["staging_status"], "pending")

    def test_a_row_whose_hold_lifts_is_promoted_by_the_next_run(self):
        client = FakeClient([lead(1, raw_payload=card("research_hold")), lead(2, raw_payload=card("removed"))])
        for _ in range(2):      # held run after run, and never written
            self.assertEqual(promote(client)["promoted"], 0)
        self.assertEqual((client.updates, client.inserts), ([], []))
        client.row("000001")["raw_payload"] = card("first_trace_review")
        result = promote(client)
        self.assertEqual(promoted_keys(client), ["k1"])
        self.assertEqual(client.row("000001")["staging_status"], "promoted")
        self.assertEqual((result["held_review_research_hold"], result["held_review_removed"]), (0, 1))

    def test_a_hand_verified_row_with_a_held_card_is_refused_too(self):
        client = FakeClient([lead(1, staging_status="verified", raw_payload=card("research_hold"))])
        self.assertEqual(promote(client)["promoted"], 0)
        self.assertEqual(client.row("000001")["staging_status"], "verified")


def live(n, **over):
    return {"id": f"live{n}", "pipeline_lead_key": f"livekey{n}", "property_address": f"{n} Testseed Lane, Nashville, TN 37000",
            "county": "Davidson", "owner_name_records": f"ORLIN TESTBY{n}", "full_name": None, **over}


def note(client, row_id):
    return (client.row(row_id)["phone_metadata"] or {}).get(promoter.NOTE_KEY)


class SameHouseTests(unittest.TestCase):
    def test_a_house_already_live_is_not_promoted_again_whatever_the_spelling(self):
        client = FakeClient(
            [lead(1, owner_name_records="TESTBY1 ORLIN"),                                   # owner printed surname first
             lead(2, property_address="2 TESTSEED LN", owner_name_records="O TESTBY"),      # street and owner both differ
             lead(3)],                                                                      # a house that is not live
            live=[live(1), live(2)])
        result = promote(client)
        self.assertEqual(promoted_keys(client), ["k3"])
        self.assertEqual((result["same_house_live"], result["promoted"], result["duplicates"]), (2, 1, 2))
        for n in (1, 2):
            row = client.row(f"{n:06d}")
            self.assertEqual(row["staging_status"], "pending")
            found = note(client, row["id"])
            self.assertEqual({k: v for k, v in found.items() if k != "noted_at"},
                             {"not_promoted": "house_already_live", "live_key": f"livekey{n}", "live_id": f"live{n}",
                              "matched_on": "address"})
            self.assertIn("rod_lookup", row["phone_metadata"], "the note replaced what the row held")

    def test_of_two_staged_records_of_one_house_the_first_by_id_is_promoted(self):
        client = FakeClient([lead(7, owner_name_records="ORLIN TESTBY"),
                             lead(8, property_address="7 Testseed Ln, Nashville", owner_name_records="TESTBY ORLIN")])
        result = promote(client)
        self.assertEqual(promoted_keys(client), ["k7"])
        self.assertEqual((result["promoted"], result["same_house_live"]), (1, 1))
        self.assertEqual(note(client, "000008")["live_key"], "k7")
        self.assertEqual(client.row("000008")["staging_status"], "pending")

    def test_different_houses_are_all_promoted(self):
        base = "9 Testseed Lane"
        client = FakeClient(
            [lead(1, property_address=base + " Apt 1"), lead(2, property_address=base + " Apt 2"),     # two units
             lead(3, property_address=base), lead(4, property_address="9 Testseed Drive"),              # no unit; other street type
             lead(5, property_address=base + " Apt 1", county="Shelby"),                                 # same words, other county
             lead(6, property_address="19 Testseed Lane"),
             lead(7, property_address="Testseed Lane", owner_name_records="ORLIN A"),                   # no house number:
             lead(8, property_address="Testseed Lane", owner_name_records="ORLIN B"),                   # never matched by house
             lead(9, property_address="0 Testseed Lane"), lead(10, property_address="0 Testseed Lane", owner_name_records="X Y")],
            live=[live(9, property_address="", county="Davidson"), live(10, property_address=None)])
        result = promote(client)
        self.assertEqual(len(promoted_keys(client)), 10)
        self.assertEqual(result["same_house_live"], 0)

    def test_a_live_lead_with_no_county_or_another_county_is_not_the_same_house(self):
        client = FakeClient([lead(1), lead(2)], live=[live(1, county=None, owner_name_records="SOMEONE ELSE"),
                                                      live(2, county="Shelby", owner_name_records="SOMEONE ELSE")])
        self.assertEqual(promote(client)["promoted"], 2)

    def test_the_exact_pair_and_key_checks_still_come_first(self):
        client = FakeClient([lead(1, pipeline_lead_key="livekey1"), lead(2)], live=[live(1), live(2, owner_name_records="orlin testby2")])
        result = promote(client)
        self.assertEqual((result["already_in_live"], result["dup_addr_owner"], result["same_house_live"], result["promoted"]), (1, 1, 0, 0))
        self.assertEqual(client.updates, [], "the older checks never wrote to a row and still do not")

    def test_a_noted_row_is_not_read_or_written_again_while_that_lead_is_live(self):
        client = FakeClient([lead(1, owner_name_records="TESTBY1 ORLIN")], live=[live(1)])
        promote(client)
        first = note(client, "000001")
        writes, reads = len(client.updates), len(client.reads)
        result = promote(client)
        self.assertEqual((result["same_house_live"], result["attempted"], result["promoted"]), (1, 0, 0))
        self.assertEqual(len(client.updates), writes, "the second run wrote")
        self.assertEqual(len(client.reads) - reads, 2, "the second run read more than the live index and the staging page")
        self.assertEqual(note(client, "000001"), first)

    def test_a_noted_row_is_promoted_once_that_live_lead_is_gone(self):
        client = FakeClient([lead(1, owner_name_records="TESTBY1 ORLIN")], live=[live(1)])
        promote(client)
        client.tables[LIVE].clear()
        self.assertEqual(promote(client)["promoted"], 1)
        row = client.row("000001")
        self.assertEqual(row["staging_status"], "promoted")
        self.assertNotIn(promoter.NOTE_KEY, row["phone_metadata"])
        self.assertNotIn(promoter.NOTE_KEY, client.inserts[-1][1]["phone_metadata"], "the stale note went to the live lead")

    def test_do_not_call_and_phones_stay_on_the_skipped_record(self):
        # The site's house opt-out check reads these from the staged record by address and parcel.
        flags = {"dnc": True, "dnc_status": "dnc", "batchdata_skip_trace": {"all_phones": ["6155550101"], "primary_dnc": True}}
        before = lead(1, owner_name_records="TESTBY1 ORLIN", phone="6155550101", alternate_phones=["6155550102"],
                      phone_metadata={**lead(1)["phone_metadata"], **flags})
        client = FakeClient([before], live=[live(1)])
        promote(client)
        after = client.row("000001")
        self.assertEqual({k: v for k, v in after.items() if k != "phone_metadata"}, {k: v for k, v in before.items() if k != "phone_metadata"})
        self.assertEqual({k: v for k, v in after["phone_metadata"].items() if k != promoter.NOTE_KEY}, before["phone_metadata"])

    def test_a_dry_run_writes_no_note(self):
        client = FakeClient([lead(1, owner_name_records="TESTBY1 ORLIN")], live=[live(1)])
        with mock.patch.dict(os.environ, {"FALCO_AUTO_PROMOTE_SAMPLE": "1"}):
            result = promote(client)
        self.assertEqual((result["same_house_live"], client.updates, client.inserts), (1, [], []))


class SameParcelTests(unittest.TestCase):
    """parcel_key is set by the database; a fixture sets it by hand."""
    PARCEL = "davidson|TESTPARCEL0001"

    def old(self, n=50, **over):
        """A staged record promoted earlier, and its live lead."""
        staged = lead(n, staging_status="promoted", parcel_key=self.PARCEL, **over)
        return staged, live(n, pipeline_lead_key=staged["pipeline_lead_key"], property_address=staged["property_address"])

    def test_one_parcel_and_one_house_number_is_the_same_house_however_the_street_is_written(self):
        staged, copy_of = self.old()
        # "50 Testseed" has no street type: the address rule alone keeps it apart from "50 Testseed Lane".
        client = FakeClient([staged, lead(1, property_address="50 Testseed, Nashville, TN 37000", parcel_key=self.PARCEL)], live=[copy_of])
        result = promote(client)
        self.assertEqual((result["promoted"], result["same_house_live"]), (0, 1))
        self.assertEqual({k: v for k, v in note(client, "000001").items() if k != "noted_at"},
                         {"not_promoted": "house_already_live", "live_key": "k50", "live_id": "live50", "matched_on": "parcel"})

    def test_two_homes_on_one_parcel_and_one_address_on_two_parcels_are_promoted(self):
        staged, copy_of = self.old(property_address="50 Testseed Lane Unit A")
        client = FakeClient([staged,
                             lead(1, property_address="50 Testseed Unit B", parcel_key=self.PARCEL),      # the other home on the lot
                             lead(2, property_address="52 Testseed", parcel_key=self.PARCEL),             # another house number
                             lead(3, property_address="50 Testseed", parcel_key=self.PARCEL),             # no unit named
                             lead(4, property_address="Testseed Lane", parcel_key=self.PARCEL),           # no usable address
                             lead(5, property_address="50 Testseed Unit A", parcel_key="davidson|TESTPARCEL0002")], live=[copy_of])
        result = promote(client)
        self.assertEqual((result["promoted"], result["same_house_live"]), (5, 0))

    def test_a_promoted_record_whose_lead_is_no_longer_live_blocks_nothing(self):
        staged, _ = self.old()
        client = FakeClient([staged, lead(1, property_address="50 Testseed", parcel_key=self.PARCEL)])
        self.assertEqual(promote(client)["promoted"], 1)

    def test_two_staged_records_on_one_parcel_in_one_run(self):
        client = FakeClient([lead(1, property_address="60 Testseed Lane", parcel_key=self.PARCEL),
                             lead(2, property_address="60 Testseed", parcel_key=self.PARCEL)])
        result = promote(client)
        self.assertEqual((promoted_keys(client), result["same_house_live"]), (["k1"], 1))
        self.assertEqual((note(client, "000002")["live_key"], note(client, "000002")["matched_on"]), ("k1", "parcel"))

    def test_the_parcel_read_is_by_key_in_chunks_and_only_when_a_row_has_one(self):
        client = FakeClient([lead(n) for n in range(1, 4)])
        promote(client)
        self.assertEqual(len(client.staging_reads()), 1, "rows without a parcel key cost no extra read")
        client = FakeClient([lead(n, parcel_key=f"davidson|TESTPARCEL{n:04d}") for n in range(1, 201)]
                            + [lead(900, parcel_key="davidson|TESTPARCEL0900", raw_payload=card("removed"))])
        promote(client)
        lookups = [r for r in client.staging_reads() if any(f[1] == "parcel_key" for f in r["filters"])]
        self.assertEqual(len(lookups), 3, "200 keys in chunks of 80")
        asked = [k for r in lookups for f in r["filters"] if f[1] == "parcel_key" for k in f[2]]
        self.assertEqual(len(asked), 200)
        self.assertNotIn("davidson|TESTPARCEL0900", asked, "a row that is not about to be promoted was looked up")
        for r in lookups:
            self.assertNotIn("raw_payload", r["select"])
            self.assertIn(("eq", "staging_status", "promoted"), [tuple(f) for f in r["filters"]])

    def test_an_unread_parcel_lookup_promotes_nothing_and_fails_the_run(self):
        client = FakeClient([lead(1, parcel_key=self.PARCEL)])
        with mock.patch.object(promoter.AutoPromoterBot, "_live_on_parcels", side_effect=OSError("down")):
            result = promote(client)
        self.assertEqual((result["status"], result["error"], result["promoted"]), ("failed", "parcel_index_unread: OSError", 0))
        self.assertEqual((client.inserts, client.updates), ([], []))


if __name__ == "__main__":
    unittest.main()
