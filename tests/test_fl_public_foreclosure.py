import hashlib
import sqlite3
import unittest
from datetime import date
from unittest.mock import Mock, patch

from src.bots._fl_public_access import PublicReportReader, policy_guard, policy_text, robots_policy
from src.bots._fl_public_review import eligible, make_lead
from src.bots._fl_roll import FlRoll, SCHEMA, street_key
from src.bots.fl_public_foreclosure_bot import FlPublicForeclosureBot, run_source

TODAY = date(2026, 12, 2)
SPEC = {"name": "fl_hardee_foreclosure", "county": "Hardee", "reviewed_on": "2026-12-02",
        "access_basis": "Published report", "hosts": ["example.gov"]}


def case(**changes):
    return {"case_number": "2026-CA-42", "kind": "foreclosure_sale", "owners": ["John Smith"],
            "sale_date": "2026-12-10", "status": "scheduled", "source_url": "https://example.gov/list", **changes}


class ReviewTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.db.executescript(SCHEMA)
        self.roll = FlRoll(self.db)

    def tearDown(self):
        self.db.close()

    def parcel(self, pid="12-34", situs="123 MAIN ST UNIT 1", value=125000):
        self.db.execute("INSERT INTO parcel (co_no,parcel_id,situs,addr_key,own_name,dor_uc,jv) VALUES (?,?,?,?,?,?,?)",
                        (35, pid, situs, street_key(situs, None), "SMITH JOHN", "001", value))

    def test_unit_mismatch_never_fills_owner_or_value(self):
        self.parcel()
        lead = make_lead(SPEC, case(property_address="123 MAIN ST UNIT 2"), TODAY, self.roll)
        self.assertIsNone(lead.property_value)
        self.assertIsNone(lead.owner_name_records)
        self.assertTrue(lead.raw_payload["court_subject_unverified"])

    def test_exact_punctuated_parcel_and_research_hold(self):
        self.parcel()
        lead = make_lead(SPEC, case(parcel_id="12-34", judgment_amount=50000), TODAY, self.roll)
        self.assertEqual(lead.property_value, 125000)
        self.assertEqual(lead.owner_name_records, "SMITH JOHN")
        self.assertIsNone(lead.mortgage_balance)
        card = lead.raw_payload["pilot_review"]
        self.assertEqual(card["route"], "research_hold")
        self.assertEqual(card["state"], "FL")
        self.assertFalse(card["decider"]["verified"])
        self.assertEqual(card["economics"]["known_debt"][0]["kind"], "judgment")

    def test_ambiguous_normalized_parcel_not_selected(self):
        self.parcel("1-234")
        self.parcel("12-34")
        lead = make_lead(SPEC, case(parcel_id="1234"), TODAY, self.roll)
        self.assertIsNone(lead.property_value)

    def test_defendant_does_not_become_record_owner(self):
        lead = make_lead(SPEC, case(), TODAY)
        self.assertIsNone(lead.owner_name_records)
        self.assertEqual(lead.full_name, "John Smith")
        self.assertIsNone(lead.property_address)

    def test_county_mismatch_does_not_match(self):
        self.parcel()
        lead = make_lead({**SPEC, "county": "Taylor"}, case(parcel_id="12-34"), TODAY, self.roll)
        self.assertIsNone(lead.property_value)

    def test_dates_and_closed_case_fail_closed(self):
        self.assertTrue(eligible(case(), TODAY))
        for c in [case(status="cancelled"), case(sale_date=TODAY.isoformat()), case(sale_date="bad"),
                  case(sale_date="2028-01-01"), case(case_status="CLOSED"),
                  case(kind="mortgage", sale_date=None, filed="2026-01-01")]:
            self.assertFalse(eligible(c, TODAY))
        self.assertTrue(eligible(case(kind="mortgage", sale_date=None, filed="2026-10-01"), TODAY))

    def test_foreclosure_flag_does_not_enable_tax_collection(self):
        from src.bots.fl_miami_tax_bot import enabled as tax_enabled
        with patch.dict("os.environ", {"FALCO_FL_EXPANSION_ENABLED": "1", "FALCO_FL_TAX_ENABLED": "0"}):
            self.assertFalse(tax_enabled())

    def test_disabled_run_has_no_network_or_database(self):
        with patch.dict("os.environ", {"FALCO_FL_EXPANSION_ENABLED": "0"}), patch.object(FlPublicForeclosureBot, "run") as run:
            self.assertEqual(run_source(SPEC)["status"], "skipped_disabled")
            run.assert_not_called()


class AccessTests(unittest.TestCase):
    def test_restrictive_terms_fail(self):
        for text in ["Use of bots is forbidden", "You may not use automated tools to collect data", "For personal use only"]:
            with self.assertRaises(RuntimeError):
                policy_guard(text)

    def test_robots_denial_and_wildcards_fail(self):
        for robots in ["User-agent: *\nDisallow: /", "User-agent: *\nDisallow: /*.pdf$", "<html>Error</html>"]:
            with self.assertRaises(RuntimeError):
                robots_policy(robots, "https://example.gov/list", "FALCO")
        self.assertEqual(robots_policy("User-agent: *\nCrawl-delay: 10\nDisallow: /admin/", "https://example.gov/list", "FALCO"), 10)

    def test_unreviewed_host_not_requested(self):
        bot = Mock()
        with self.assertRaises(RuntimeError):
            PublicReportReader(bot, SPEC).get("https://other.gov/list")
        bot.fetch.assert_not_called()

    def test_policy_hash_and_expiry(self):
        text = "This public report policy has enough informational text to confirm the policy page loaded and it has not changed since review."
        spec = {**SPEC, "policy_urls": ["https://example.gov/policy"],
                "policy_sha256": {"https://example.gov/policy": hashlib.sha256(policy_text(text).encode()).hexdigest()}}
        reader = PublicReportReader(Mock(), spec)
        reader.get = Mock(return_value=text.encode())
        reader.check_terms(TODAY)
        reader.get.return_value = (text + " Changed rule.").encode()
        with self.assertRaises(RuntimeError): reader.check_terms(TODAY)
        with self.assertRaises(RuntimeError): reader.check_terms(date(2027, 3, 1))


if __name__ == "__main__":
    unittest.main()
