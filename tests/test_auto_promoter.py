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


if __name__ == "__main__":
    unittest.main()
