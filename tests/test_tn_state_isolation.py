import copy
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from src.bots._tn_scope import is_tennessee, property_state
from src.bots import (tpad_enricher_bot as tpad, hmda_enricher_bot as hmda,
                      comptroller_parcels_bot as comptroller, mortgage_estimator_bot as estimator,
                      auto_promoter_bot as promoter, xref_avm_enricher_bot as xref)
from src.bots._pretrace_check import county_records


CO = {"id": "co", "county": "Jefferson", "property_address": "6554 S Garland Way, Littleton, CO 80123",
      "raw_payload": {"state": "CO"}, "bot_source": "co_jefferson_ned", "full_name": "Example Owner"}


class Query:
    def __init__(self, client, table):
        self.client, self.name = client, table
        self.not_ = self

    def __getattr__(self, name):
        def method(*args, **kwargs):
            self.client.calls.append((self.name, name, args))
            if name in ("insert", "update", "upsert", "delete"):
                raise AssertionError("Unexpected database mutation")
            return self
        return method

    def execute(self):
        return SimpleNamespace(data=copy.deepcopy(self.client.rows.get(self.name, [])))


class Client:
    def __init__(self, rows):
        self.rows, self.calls = rows, []

    def table(self, name):
        return Query(self, name)


def bot(cls):
    instance = object.__new__(cls)
    instance.logger = Mock()
    instance._report_health = Mock()
    return instance


class TennesseeIsolationTests(unittest.TestCase):
    def test_explicit_foreign_signals_override_legacy_tn_default(self):
        self.assertTrue(is_tennessee({"county": "Jefferson"}))
        self.assertTrue(is_tennessee({"raw_payload": {"state": "Tennessee"}}))
        for row in (CO, {"state": "FL"}, {"bot_source": "co_jefferson_ned"},
                    {"pipeline_lead_key": "co_arapahoe_ned:abc"},
                    {"raw_payload": {"co_public_report": True}},
                    {"raw_payload": {"pilot_review": {"property_key": "co|jefferson|p:123456"}}},
                    {"property_address": "1 Main St, Denver, CO 80201"},
                    {"state": "TN", "raw_payload": {"state": "CO"}}):
            with self.subTest(row=row):
                self.assertFalse(is_tennessee(row))
        self.assertIsNone(property_state({"state": "TN", "raw_payload": {"state": "CO"}}))
        self.assertTrue(is_tennessee({"mailing_address": "1 Main St, Denver, CO 80201"}))

    def test_tpad_refuses_lookup_and_write(self):
        session, client = Mock(), Mock()
        self.assertEqual(tpad.enrich_lead(session, CO), (False, {"error": "outside_tennessee"}))
        self.assertFalse(tpad.update_lead(client, "homeowner_requests_staging", "co", {"owner": "Wrong TN Owner"}, CO))
        session.assert_not_called()
        self.assertFalse(session.mock_calls)
        self.assertFalse(client.mock_calls)

    def test_hmda_candidates_and_direct_write_reject_co(self):
        tn = {"id": "tn", "county": "Jefferson", "property_address": "1 Main St, TN 37760"}
        client = Client({"homeowner_requests_staging": [CO, tn]})
        instance = bot(hmda.HmdaEnricherBot)
        self.assertEqual([r["id"] for r in instance._candidates(client, 10)], ["tn"])
        blocked_client = Mock()
        instance._write(blocked_client, CO, {})
        self.assertFalse(blocked_client.mock_calls)

    def test_comptroller_never_queries_tn_index_for_co(self):
        instance = bot(comptroller.ComptrollerParcelsBot)
        instance.refresh, instance.write = True, False
        index = Mock()
        with patch.object(comptroller, "_rows", return_value=[CO]):
            result = instance.match_all(Mock(), index)
        self.assertEqual(result["stats"]["outside_tennessee"], 1)
        self.assertFalse(result["updates"])
        self.assertFalse(index.mock_calls)
        client = Client({"homeowner_requests_staging": [CO]})
        self.assertEqual(instance.apply(client, [{"id": "co", "hit": {"method": "address"}}]), 0)

    def test_tn_mortgage_estimator_candidates_exclude_co(self):
        instance = bot(estimator.MortgageEstimatorBot)
        instance.max_leads_per_run = 10
        rows = [dict(CO, state="CO"), {"id": "tn", "state": "TN"}]
        client = Client({"homeowner_requests_staging": rows})
        self.assertEqual([r["id"] for r in instance._candidates(client, "homeowner_requests_staging")], ["tn"])

    def test_auto_promoter_rejects_co_before_contact_or_promotion_checks(self):
        instance = bot(promoter.AutoPromoterBot)
        instance.max_leads_per_run = 10
        client = Client({"homeowner_requests_staging": [CO]})
        with patch.object(promoter, "_supabase", return_value=client), \
             patch.object(promoter, "paid_data_enabled", return_value=False), \
             patch.object(promoter, "inventory_or_complaint_hold", side_effect=AssertionError("Foreign row reached TN gates")):
            result = instance.run()
        self.assertEqual(result["attempted"], 0)
        self.assertEqual(result["promoted"], 0)

    def test_xref_same_county_and_parcel_cannot_cross_states(self):
        recipient = dict(CO, raw_payload={"state": "CO", "parcel_id": "123456"})
        donor = {"id": "tn", "county": "Jefferson", "property_value": 500000, "raw_payload": {"state": "TN"}}
        with patch.object(xref, "own_parcel_value", return_value=None), \
             patch.object(xref, "row_parcels", return_value={"123456"}), \
             patch.object(xref, "copy_decision") as decision:
            result = xref.plan_fill("homeowner_requests_staging", recipient, [("homeowner_requests", donor)], {("jefferson", "123456"): [0]})
        self.assertIsNone(result)
        decision.assert_not_called()

    def test_xref_florida_same_state_still_reaches_existing_proof_checks(self):
        recipient = {"id": "fl1", "county": "Jefferson", "raw_payload": {"state": "FL"}}
        donor = {"id": "fl2", "county": "Jefferson", "property_value": 500000, "raw_payload": {"state": "FL"}}
        with patch.object(xref, "own_parcel_value", return_value=None), \
             patch.object(xref, "row_parcels", return_value={"123456"}), \
             patch.object(xref, "copy_decision", return_value={"ok": False, "reason": "needs_exact_proof"}) as decision:
            result = xref.plan_fill("homeowner_requests_staging", recipient, [("homeowner_requests", donor)], {("jefferson", "123456"): [0]})
        decision.assert_called_once()
        self.assertEqual(result["refused"], "needs_exact_proof")

    def test_ned_owner_caption_is_not_county_owner_evidence(self):
        row = copy.deepcopy(CO)
        row["raw_payload"]["co_ned"] = {"owner": "Report Caption", "parcel_id": "123456", "observed_on": "2026-12-02"}
        self.assertEqual(county_records(row), [])

    def test_verified_co_assessor_enters_existing_owner_checks_only(self):
        row = copy.deepcopy(CO)
        evidence = {"status": "matched", "state": "CO", "county": "Jefferson", "match_count": 1,
                    "match_method": "exact_street_unit_city_zip", "checked_on": "2026-12-02",
                    "source_url": "https://gisportal.jeffco.us/server2/rest/services/Parcel/MapServer/20/query",
                    "match": {"state": "CO", "parcel_id": "59-000-00-001", "owner_of_record": ["EXAMPLE OWNER", "SECOND OWNER"]}}
        row["raw_payload"]["co_assessor"] = evidence
        result = county_records(row)
        self.assertEqual(result[0]["owner"], "EXAMPLE OWNER & SECOND OWNER")
        self.assertEqual(result[0]["date"], "2026-12-02")
        for changes in ({"status": "unmatched"}, {"state": "TN"}, {"match_count": 2},
                        {"source_url": "https://unreviewed.example"}, {"checked_on": None},
                        {"match_method": "owner_name"}):
            with self.subTest(changes=changes):
                row["raw_payload"]["co_assessor"] = {**evidence, **changes}
                self.assertEqual(county_records(row), [])


if __name__ == "__main__":
    unittest.main()
