import os
import hashlib
import unittest
from datetime import date
from types import SimpleNamespace
from unittest.mock import Mock, patch

from src.bots._co_access import ColoradoReportReader
from src.bots._co_review import make_lead
from src.bots._pilot_review import property_key
from src.bots.co_public_foreclosure_bot import ColoradoNEDBot, SPECS, choose_cases, registrations

TODAY = date(2026, 12, 2)


def case():
    return {"case_key": "CO:JEFFERSON:J2600417", "county": "Jefferson", "state": "CO",
            "foreclosure_number": "J2600417", "address": "12191 W 64th Ave, Arvada, CO 80004",
            "ned_date": "2026-11-19", "report_date": "2026-11-25", "original_sale_date": "2027-03-25",
            "current_owner": "EXAMPLE LLC", "borrowers": ["EXAMPLE LLC"],
            "original_note_amount": 2000000, "reported_current_amount": 1891190,
            "amount_as_of": "2026-11-11", "source_url": SPECS[1]["pdf_prefix"] + "NED%2011-25-2026.pdf"}


class ReviewTests(unittest.TestCase):
    def test_report_observation_never_claims_current_title_payoff_or_sale(self):
        lead = make_lead(SPECS[1], case(), TODAY)
        self.assertIsNone(lead.mortgage_balance)
        self.assertIsNone(lead.property_value)
        self.assertIsNone(lead.trustee_sale_date)
        self.assertIsNone(lead.owner_name_records)
        review = lead.raw_payload["pilot_review"]
        self.assertEqual(review["state"], "CO")
        self.assertEqual(review["route"], "research_hold")
        self.assertEqual(review["event"]["status"], "unknown")
        self.assertEqual(review["event"]["checked_on"], "2026-11-25")
        self.assertIsNone(review["economics"]["deadline"])
        self.assertEqual(len(review["economics"]["known_debt"]), 1)
        self.assertEqual(review["economics"]["known_debt"][0]["as_of"], "2026-11-11")

    def test_exact_assessor_evidence_has_value_without_promoting(self):
        evidence = {"status": "matched", "checked_on": "2026-12-02", "source_url": "https://county.example/parcel",
                    "match": {"parcel_id": "123", "assessor_actual_value": 600000, "tax_assessed_value": 35000}}
        lead = make_lead(SPECS[1], case(), TODAY, evidence)
        self.assertEqual(lead.raw_payload["pilot_review"]["economics"]["value"], 600000)
        self.assertEqual(lead.raw_payload["pilot_review"]["asset"]["parcel"], "123")
        self.assertEqual(lead.raw_payload["pilot_review"]["route"], "research_hold")

    def test_county_identity_does_not_collide_with_tennessee(self):
        co = property_key("Jefferson", "59-223-16-023", state="CO")
        self.assertTrue(co)
        self.assertNotEqual(co, property_key("Jefferson", "59-223-16-023", state="TN"))

    def test_republication_sale_date_does_not_create_new_identity(self):
        first = case()
        changed = {**first, "original_sale_date": "2027-04-01", "report_date": "2026-12-01"}
        self.assertEqual(make_lead(SPECS[1], first, TODAY).pipeline_lead_key,
                         make_lead(SPECS[1], changed, TODAY).pipeline_lead_key)
        self.assertEqual(len(choose_cases([first, changed])), 1)
        self.assertEqual(choose_cases([first, changed])[0]["report_date"], "2026-12-01")

    def test_conflicting_republication_stays_visible_as_hold(self):
        first = case()
        changed = {**first, "address": "99 Other St", "report_date": "2026-12-01"}
        record = choose_cases([first, changed])[0]
        self.assertIn("republished_case_address_conflict", record["parse_warnings"])
        self.assertTrue(record["research_hold"])


class AccessTests(unittest.TestCase):
    def test_default_off_is_no_network_or_database(self):
        with patch.dict(os.environ, {}, clear=True), patch.object(ColoradoNEDBot, "collect") as collect:
            for _, run in registrations():
                self.assertEqual(run()["status"], "skipped_disabled")
            self.assertEqual(ColoradoNEDBot(SPECS[0]).scrape(), [])
            collect.assert_not_called()

    def test_search_foreign_host_and_path_traversal_rejected(self):
        bot = ColoradoNEDBot(SPECS[0])
        bot.fetch = Mock(side_effect=AssertionError("must not fetch"))
        reader = ColoradoReportReader(bot, SPECS[0])
        for url in ["https://foreclosuresearch.arapahoegov.com/Foreclosure/",
                    SPECS[0]["pdf_prefix"] + "../search.pdf", "https://example.com/a.pdf",
                    SPECS[0]["pdf_prefix"] + "a.pdf?AcceptTerms=true"]:
            with self.assertRaises(RuntimeError):
                reader.get(url)
        bot.fetch.assert_not_called()

    def test_only_reviewed_robots_redirect_is_followed(self):
        bot = ColoradoNEDBot(SPECS[0])
        bad = Mock(status_code=302, headers={"Location": "/Foreclosure/"})
        bot.fetch = Mock(return_value=bad)
        with self.assertRaisesRegex(RuntimeError, "Unreviewed robots redirect"):
            ColoradoReportReader(bot, SPECS[0]).get(SPECS[0]["index_url"])
        self.assertEqual(bot.fetch.call_count, 1)

    def test_review_expiration_stops_before_fetch(self):
        reader = ColoradoReportReader(ColoradoNEDBot(SPECS[0]), SPECS[0])
        reader.get = Mock(side_effect=AssertionError("must not fetch"))
        with self.assertRaisesRegex(RuntimeError, "expired"):
            reader.check_terms(date(2027, 3, 1))

    def test_policy_navigation_changes_allowed_but_terms_changes_stop(self):
        url = SPECS[0]["policy_urls"][1]
        body = "Policy begins. Public information is available. Policy ends."
        spec = {**SPECS[0], "policy_urls": [url], "policy_sections": {url: ["Policy begins.", "Policy ends."]},
                "policy_sha256": {url: hashlib.sha256(body.encode()).hexdigest()}}
        reader = ColoradoReportReader(ColoradoNEDBot(spec), spec)
        reader.get = Mock(return_value=("<nav>New navigation</nav><main>" + body + "</main>").encode())
        reader.check_terms(TODAY)
        reader.get.return_value = ("<main>" + body.replace("available", "restricted") + "</main>").encode()
        with self.assertRaisesRegex(RuntimeError, "terms changed"):
            reader.check_terms(TODAY)
        reader.get.return_value = ("<p>Automated access is prohibited</p>" + body).encode()
        with self.assertRaises(RuntimeError):
            reader.check_terms(TODAY)

    def test_repeat_staging_does_not_refresh_live_or_manual_evidence(self):
        lead = make_lead(SPECS[1], case(), TODAY)
        query = Mock()
        for method in ("select", "eq", "in_", "limit"):
            getattr(query, method).return_value = query
        query.execute.return_value = SimpleNamespace(data=[{"id": "existing", "pipeline_lead_key": lead.pipeline_lead_key}])
        client = Mock()
        client.table.return_value = query
        with patch("src.bots._base._supabase", return_value=client):
            self.assertEqual(ColoradoNEDBot(SPECS[1])._write_staging([lead]), (0, 1))
        query.update.assert_not_called()
        query.insert.assert_not_called()


if __name__ == "__main__":
    unittest.main()
