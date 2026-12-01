"""Observed public export layout with synthetic names, no network or PII."""
import csv
import io
import os
import zipfile
import unittest
from unittest.mock import patch


from src.bots._fl_citrus import case_type, parse_cases, read_export
from src.bots._base import LeadPayload
from src.bots.fl_citrus_clerk_bot import FlCitrusClerkBot, run
from src.bots.fl_roll_enricher_bot import FlRollEnricherBot


def record(kind="HOMESTEAD FC >250,000", status="OPEN", cn="092026CA123"):
    return {"UniformCaseNumber": cn, "CaseType": kind, "FileDate": " 2026-11-30 00:00:00", "CaseStatus": status}


def party(role="Defendant", cn="092026CA123"):
    return {"UniformCaseNumber": cn, "Description": role, "FirstName": "Ada", "MiddleName": "Q",
            "LastName": "Sample", "ActiveAddress": "100 MAIL ST, TAMPA FL 33602", "DOB": "private", "DLNo": "private"}


def archive(cases, parties):
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as z:
        for name, rows in (("export_Case.csv", cases), ("export_Party.csv", parties)):
            text = io.StringIO()
            writer = csv.DictWriter(text, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
            z.writestr(name, text.getvalue())
    return out.getvalue()


class CitrusTests(unittest.TestCase):
    def test_mortgage_classes(self):
        for kind, occupancy in [("COMML MTG FORECL >250,000", "commercial"),
                                ("NON-HOMESTEAD FC >50 <249", "nonhomestead"),
                                ("HOMESTEAD FC>50 <249", "homestead")]:
            with self.subTest(kind=kind):
                parsed = read_export(archive([record(kind)], [party()]))[0]
                self.assertEqual(parsed["occupancy"], occupancy)
                self.assertEqual(parsed["filed"], "2026-11-30")
                self.assertNotIn("DOB", str(parsed))
                self.assertNotIn("private", str(parsed))

    def test_probate_and_personal_rep(self):
        for kind in ["FORMAL", "ANCILLARY", "SUMMARY 1,000.01 OR MORE"]:
            with self.subTest(kind=kind):
                parsed = parse_cases([record(kind)], [party("Decedent"), party("Personal Rep")])[0]
                self.assertEqual(parsed["kind"], "probate")
                self.assertEqual(parsed["petitioner"], "Ada Q Sample")

    def test_unrelated_categories_excluded(self):
        for kind in ["REAL PROPERTY <50000", "REAL PROPERTY >250000", "EVICTION RESIDENTIAL",
                     "TRUSTS", "SUMMARY LESS THAN $1,000.00", "DISPOSITION W/O ADMINISTRATION",
                     "CONTRACT AND INDEBTEDNESS"]:
            with self.subTest(kind=kind):
                self.assertIsNone(case_type(kind))
                self.assertEqual(parse_cases([record(kind)], [party()]), [])

    def test_closed_missing_decedent_and_unrelated_parties_excluded(self):
        for label, cases, parties in [
            ("closed", [record(status="CLOSED")], [party()]),
            ("missing_decedent", [record("FORMAL")], [party("Petitioner")]),
            ("unrelated_party", [record()], [party(cn="other-case")]),
        ]:
            with self.subTest(reason=label):
                self.assertEqual(parse_cases(cases, parties), [])

    def test_duplicates_dates_and_schema(self):
        self.assertEqual(len(parse_cases([record(), record()], [party()])), 1)
        row = record()
        row["FileDate"] = "not a date"
        with self.assertRaises(ValueError):
            parse_cases([row], [party()])
        with self.assertRaisesRegex(ValueError, "schema"):
            read_export(archive([{"BadColumn": "changed"}], [party()]))
        output = io.BytesIO()
        with zipfile.ZipFile(output, "w") as z:
            z.writestr("../export_Case.csv", "bad")
        with self.assertRaisesRegex(ValueError, "exactly"):
            read_export(output.getvalue())

    def test_default_off_does_not_construct_client_or_fetch(self):
        with patch.dict(os.environ, {"FALCO_FL_EXPANSION_ENABLED": "0"}), patch.object(FlCitrusClerkBot, "__init__", side_effect=AssertionError):
            self.assertEqual(run()["status"], "skipped_disabled")

    def test_robot_denial_stops_before_export(self):
        from types import SimpleNamespace
        bot = FlCitrusClerkBot()
        with patch.dict(os.environ, {"FALCO_FL_EXPANSION_ENABLED": "1"}), patch.object(bot, "fetch", return_value=SimpleNamespace(status_code=200, text="User-agent: *\nDisallow: /")) as fetch:
            with self.assertRaisesRegex(RuntimeError, "disallows"):
                bot.scrape()
            self.assertEqual(fetch.call_count, 1)

    def test_unsupported_robots_patterns_fail_closed(self):
        from types import SimpleNamespace
        for rule in ["Disallow: /BulkDataExport/*", "Disallow: /BulkDataExport/$"]:
            with self.subTest(rule=rule):
                bot = FlCitrusClerkBot()
                with patch.dict(os.environ, {"FALCO_FL_EXPANSION_ENABLED": "1"}), patch.object(bot, "fetch", return_value=SimpleNamespace(status_code=200, text="User-agent: *\n" + rule)) as fetch:
                    with self.assertRaisesRegex(RuntimeError, "manual access review"):
                        bot.scrape()
                    self.assertEqual(fetch.call_count, 1)

    def test_review_never_promotes_party_address_and_preserves_case_identity(self):
        from src.bots._pilot_review import rekey
        case = parse_cases([record()], [party()])[0]
        case["citrus_case_type"] = "HOMESTEAD FC >250,000"
        bot = FlCitrusClerkBot()
        lead = bot._lead(case)
        self.assertIsNone(lead.property_address)
        self.assertIsNone(lead.property_value)
        self.assertEqual(lead.raw_payload["pilot_review"]["route"], "research_hold")
        self.assertTrue(rekey(lead.raw_payload["pilot_review"])["owner_group_key"].startswith("fl|"))
        self.assertTrue(lead.raw_payload["pilot_review"]["availability"]["verify_next"])
        self.assertEqual(lead.pipeline_lead_key, bot._lead(case).pipeline_lead_key)
        self.assertEqual(FlRollEnricherBot()._enrich(None, {"_court_subject_unverified": True}), {})

    def test_existing_counties_use_review_only_when_enabled(self):
        from src.bots.fl_hillsborough_clerk_bot import FlHillsboroughClerkBot
        from src.bots.fl_pinellas_clerk_bot import FlPinellasClerkBot
        case = parse_cases([record()], [party()])[0]
        for cls in (FlHillsboroughClerkBot, FlPinellasClerkBot):
            with self.subTest(county=cls.name):
                with patch.dict(os.environ, {"FALCO_FL_EXPANSION_ENABLED": "0"}):
                    before = cls()._lead(case, "https://example.org/filings.csv")
                    self.assertTrue(before.property_address)
                with patch.dict(os.environ, {"FALCO_FL_EXPANSION_ENABLED": "1"}), patch(cls.__module__ + ".cached_roll", return_value=None):
                    after = cls()._lead(case, "https://example.org/filings.csv")
                    self.assertEqual(after.pipeline_lead_key, before.pipeline_lead_key)
                    self.assertIsNone(after.property_address)
                    self.assertEqual(after.raw_payload["pilot_review"]["route"], "research_hold")

    def test_staging_identity_cap_fails_closed_without_inserts(self):
        from unittest.mock import MagicMock
        from src.bots import _base
        table = MagicMock()
        query = table.select.return_value
        query.eq.return_value = query.in_.return_value = query.limit.return_value = query
        query.execute.return_value.data = [{"id": "duplicate"}] * 5000
        client = MagicMock()
        client.table.return_value = table
        lead = LeadPayload(bot_source="fl_citrus_clerk", pipeline_lead_key="case-key")
        with patch.object(_base, "_supabase", return_value=client):
            self.assertEqual(FlCitrusClerkBot()._write_staging([lead]), (0, 0))
        table.insert.assert_not_called()
        query.limit.assert_called_with(5000)


if __name__ == "__main__":
    unittest.main()
