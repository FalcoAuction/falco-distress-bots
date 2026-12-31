"""Davidson appointment review cards. Made-up people; no network, no database."""
import copy
import unittest
from datetime import date
from unittest.mock import MagicMock

from src.bots._davidson_review import davidson_card, review_davidson, roll_for_link

TODAY = date(2026, 12, 31)
NONE = {"status": "none"}


def staged(**over):
    raw = {"instrument": "202612150099001", "recorded": "2026-12-15", "lenders": ["EXAMPLE BANK NA"],
           "borrowers": ["DOE JOHN", "DOE JANE"], "substitute_trustees": ["SAMPLE TRUSTEE LLC"],
           "deed_of_trust": {"instrument": "201905010012345", "code": "DOT"},
           "parcel_match": {"basis": "deed_instrument", "address": "123 MADE UP LN, NASHVILLE, TN 37211",
                            "apn": "14700012300", "owner": "DOE, JOHN & JANE", "legal": "LOT 5 SAMPLE HILLS",
                            "land_use": "SINGLE FAMILY", "total_appraisal": 410000, "owner_is_borrower": True},
           "loan": {"original_amount": 180000.0, "loan_date": "2019-05-01"}, "dot_checked_at": "2026-12-30"}
    raw.update(over)
    return {"id": "row-1", "property_address": (raw.get("parcel_match") or {}).get("address"),
            "source_url": "https://www.davidsonportal.com", "raw": raw}


def link(sale="2027-02-10"):
    return {"status": "linked", "basis": "The notice names the borrower and the street", "notice_id": "N-1",
            "staging_id": "notice-1", "first_advertised": "2027-01-05", "appointment_recorded": "2026-12-15",
            "days_gained": 21, "sale_date": sale}


class CardTests(unittest.TestCase):
    def test_verified_early_filing_holds_with_the_numbers_on_the_card(self):
        card = davidson_card(staged(), NONE, TODAY, ranked=True)
        self.assertEqual(card["route"], "research_hold")
        self.assertTrue(card["route_reason"].startswith("Early filing"))
        self.assertIn("$410,000", card["route_reason"])
        self.assertIn("$180,000", card["route_reason"])
        eco = card["economics"]
        self.assertEqual((eco["value"], eco["value_is_estimate"], eco["deadline"]), (410000.0, False, None))
        self.assertEqual((eco["known_debt"][0]["kind"], eco["known_debt"][0]["amount"], eco["known_debt"][0]["loan_date"]),
                         ("mortgage_original", 180000.0, "2019-05-01"))
        self.assertEqual((card["decider"]["name"], card["decider"]["verified"]), ("DOE, JOHN & JANE", True))
        self.assertEqual((card["asset"]["parcel"], card["county"]), ("14700012300", "davidson"))
        self.assertIn("201905010012345", card["asset"]["tie"])

    def test_advertised_sale_makes_it_a_first_trace_card(self):
        card = davidson_card(staged(), link(), TODAY, ranked=True)
        self.assertEqual((card["route"], card["economics"]["deadline"]), ("first_trace_review", "2027-02-10"))
        self.assertEqual(davidson_card(staged(), link(), TODAY, ranked=False)["route"], "research_hold")

    def test_notice_card_or_passed_sale_removes_the_appointment(self):
        self.assertEqual(davidson_card(staged(), link(), TODAY, notice_carded=True)["route"], "removed")
        self.assertEqual(davidson_card(staged(), link(sale="2026-12-20"), TODAY)["route"], "removed")

    def test_owner_who_is_not_the_borrower_is_a_conflict(self):
        parcel = {**staged()["raw"]["parcel_match"], "owner": "ROE, RICHARD", "owner_is_borrower": False}
        card = davidson_card(staged(parcel_match=parcel), link(), TODAY, ranked=True)
        self.assertEqual(card["route"], "research_hold")
        self.assertIn("ROE, RICHARD", card["availability"]["conflicts"][0])
        self.assertEqual((card["decider"]["name"], card["decider"]["verified"]), ("DOE JOHN, DOE JANE", False))
        self.assertEqual(roll_for_link(staged(parcel_match=parcel)["raw"]), {})

    def test_no_parcel_match_holds_as_not_identified(self):
        card = davidson_card(staged(parcel_match=None), NONE, TODAY)
        self.assertEqual(card["route"], "research_hold")
        self.assertIn("not identified", card["route_reason"])
        self.assertIsNone(card["economics"]["value"])
        self.assertEqual(card["economics"]["known_debt"][0]["amount"], 180000.0)

    def test_company_owner_holds(self):
        parcel = {**staged()["raw"]["parcel_match"], "owner": "SAMPLE HOMES LLC"}
        card = davidson_card(staged(borrowers=["SAMPLE HOMES LLC"], parcel_match=parcel), link(), TODAY, ranked=True)
        self.assertEqual(card["route"], "research_hold")
        self.assertIn("company", card["route_reason"])


class PassTests(unittest.TestCase):
    def go(self, rows, notices=()):
        bot = MagicMock()
        bot.appointment_lookback_days = 200
        pages = [copy.deepcopy(rows)] + [list(notices)] + [[] for _ in range(10)]
        bot._page.side_effect = lambda build: pages.pop(0)
        bot._ranked.return_value = {r["id"] for r in rows}
        from src.bots.preforeclosure_review_bot import PreforeclosureReviewBot
        bot._plan_card = PreforeclosureReviewBot._plan_card
        patches, plan, counts = {}, [], {"cards_written": 0, "unchanged": 0, "kept_existing": 0}
        review_davidson(bot, MagicMock(), TODAY, None, {}, {}, patches, plan, counts)
        return patches, plan, counts

    def row(self, **over):
        s = staged(**over)
        return {"id": s["id"], "pipeline_lead_key": "k", "property_address": s["property_address"],
                "source_url": s["source_url"], "staging_status": "pending", "staged_at": "2026-12-31T00:00:00+00:00",
                "raw_payload": s["raw"]}

    def test_a_staged_filing_gets_an_early_filing_card(self):
        patches, plan, counts = self.go([self.row()])
        self.assertEqual(patches["row-1"]["pilot_review"]["route"], "research_hold")
        self.assertEqual((counts["davidson_appointments"], counts["davidson_owner_confirmed"], counts["davidson_early"],
                          counts["cards_written"]), (1, 1, 1, 1))
        self.assertEqual(plan[0]["kind"], "davidson_appointment")

    def test_a_notice_for_the_same_borrower_and_street_links_and_sets_the_deadline(self):
        notice = {"id": "notice-1", "bot_source": "tn_public_notice", "county": "Davidson",
                  "property_address": "123 Made Up Ln, Nashville, TN 37211", "full_name": "John Doe",
                  "trustee_sale_date": "2027-02-10", "source_url": "https://example.test/n1",
                  "staged_at": "2027-01-05T00:00:00+00:00", "staging_status": "pending", "borrowers": ["John Doe"],
                  "publication_date": "2026-12-28"}
        patches, _, counts = self.go([self.row()], [notice])
        card = patches["row-1"]["pilot_review"]
        self.assertEqual((counts["davidson_linked"], card["route"], card["economics"]["deadline"]),
                         (1, "first_trace_review", "2027-02-10"))
        self.assertEqual(patches["row-1"]["sale_notice_link"]["staging_id"], "notice-1")

    def test_a_failure_changes_nothing(self):
        bot = MagicMock()
        bot.appointment_lookback_days = 200
        bot._page.side_effect = RuntimeError("db")
        patches, counts = {}, {"cards_written": 0}
        review_davidson(bot, MagicMock(), TODAY, None, {}, {}, patches, [], counts)
        self.assertEqual((patches, counts), ({}, {"cards_written": 0, "davidson_failed": 1}))


if __name__ == "__main__":
    unittest.main()
