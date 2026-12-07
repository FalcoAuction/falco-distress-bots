from datetime import date
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

from src.enrichment.datatree_benchmark import (
    CORE, DOCUMENTS, FIELDS, BenchmarkClient, build_cohort, follow_up_requests, ledger_lookup,
    run, scorecard, write_scorecard,
)
from src.enrichment.datatree_uat import PRODUCT, PilotBlocked, report_request

FIPS = {"davidson": "47037", "shelby": "47157", "hamilton": "47065"}
CLIENT_ID = "00000000-0000-0000-0000-000000000001"
SECRET = "s" * 24


def staged(n, lane="tax", county="hamilton", route="research_hold", state="tn", debt="delinquent_tax"):
    return {"id": f"00000000-0000-0000-0000-{n:012d}", "phone": None, "raw_payload": {
        "property_lane": {"mailing": "1 Main St"},
        "pilot_review": {
            "lane": lane, "route": route, "county": county,
            "property_key": f"{state}|{county}|p:{n}", "owner_names": ["Example Owner"],
            "asset": {"parcel": f"127M-A-{n:03d}", "address": f"{n} Main St"},
            "decider": {"name": "Example Owner"},
            "economics": {"value": 100000.0, "known_debt": [{"kind": debt}]}}}}


def detail(row, property_id=555):
    return {"Reports": [{"ReportName": PRODUCT, "ReportStatus": "Ready", "Data": {
        "SubjectProperty": {"PropertyId": property_id, "SitusAddress": {"APN": row["apn"]},
                            "ParsedStreetAddress": {}},
        "LocationInformation": {"APN": row["apn"], "CountyFips": int(row["county_fips"])},
        "OwnerInformation": {"OwnerNames": "Example Owner",
                             "MailingAddress": {"StreetAddress": "1 Main St"}},
        "TaxInformation": {"MarketValue": 100000},
        "LastMarketSaleInformation": {"SaleDate": "2020-01-01", "SalePrice": 90000}}}]}


def core():
    ready = lambda name, data=None: {"ReportName": name, "ReportStatus": "Ready", "Data": data or {}}
    return {"Reports": [
        ready("TotalViewReport", {
            "Transactions": [{"TypeDescription": "FINANCE", "LoanAmount": 50000}],
            "LegalAndVestingData": {"VestingName": "Example Owner", "VestingDescription": "SINGLE"},
            "TaxStatusData": {"Taxes": {"DelinquentBills": [{"DelinquentBaseAmt": 10}]}}}),
        ready("SalesComparables", {"ComparableCount": 0}),
        {"ReportName": "ForeclosureReport", "ReportStatus": "NotAvailable"},
        {"ReportName": "ProcisionPremier", "ReportStatus": "NotAvailable"}]}


def documents():
    return {"Reports": [{"ReportName": "LastTransferDocument", "ReportStatus": "Ready"},
                        {"ReportName": "LastFinanceDocument", "ReportStatus": "NotAvailable"}]}


def response(body, status=200):
    res = Mock(status_code=status)
    res.json.return_value = body
    return res


class CohortTests(unittest.TestCase):
    def rows(self):
        rows, n = [], 0
        for lane in ("pre_foreclosure", "cre", "probate", "tax", "land"):
            for county in FIPS:
                for route in ("first_trace_review", "research_hold"):
                    for _ in range(6):
                        n += 1
                        rows.append(staged(n, lane, county, route))
        return rows

    def test_sample_is_deterministic_and_spread(self):
        first = build_cohort(self.rows(), 75, FIPS)
        self.assertEqual(first, build_cohort(list(reversed(self.rows())), 75, FIPS))
        self.assertEqual(len(first), 75)
        self.assertEqual(len({r["id"] for r in first}), 75)
        self.assertEqual({r["lane"] for r in first}, {"pre_foreclosure", "cre", "probate", "tax", "land"})
        counties = [r["county"] for r in first]
        # Earlier priority counties take the odd seats, but no county is shut out.
        self.assertGreaterEqual(min(map(counties.count, FIPS)), 10)

    def test_excludes_other_states_removed_duplicates_and_missing_identity(self):
        rows = [staged(1), staged(1), staged(2, state="fl"), staged(3, route="removed"),
                staged(4, county="osceola")]
        rows.append(staged(5))
        rows[-1]["raw_payload"]["pilot_review"]["asset"]["parcel"] = ""
        cohort = build_cohort(rows, 10, FIPS)
        self.assertEqual([r["id"] for r in cohort], [staged(1)["id"]])
        self.assertTrue(cohort[0]["ours"]["tax_delinquency"])
        self.assertFalse(cohort[0]["ours"]["recorded_mortgage"])

    def test_size_is_capped(self):
        with self.assertRaises(PilotBlocked):
            build_cohort([], 101, FIPS)


class RunTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.cohort = build_cohort([staged(1), staged(2), staged(3)], 3, FIPS)
        self.session = Mock()
        self.client = BenchmarkClient(self.temp.name, self.cohort, CLIENT_ID, SECRET,
                                      session=self.session, today=date(2026, 12, 7))
        self.client.PAUSE_SECONDS = 0
        self.client.token = "a.b.c"
        self.addCleanup(self.client.close)

    def test_full_lead_orders_then_replays_without_network(self):
        row = self.cohort[0]
        self.session.post.side_effect = [response(detail(row)), response(core()), response(documents())]
        self.assertEqual(run(self.client, 1), {row["id"]: "complete"})
        bodies = [call.kwargs["json"] for call in self.session.post.call_args_list]
        self.assertEqual(bodies[0], report_request(row))
        self.assertEqual(bodies[1]["ProductNames"], CORE + ["ProcisionPremier"])
        self.assertEqual((bodies[1]["SearchType"], bodies[1]["PropertyId"]), ("Property", 555))
        self.assertEqual(bodies[2]["ProductNames"], DOCUMENTS)
        self.assertEqual(run(self.client, 1), {row["id"]: "complete"})
        self.assertEqual(self.session.post.call_count, 3)

    def test_unconfirmed_parcel_gets_no_follow_up_orders(self):
        row = self.cohort[0]
        wrong = detail(dict(row, apn="999Z-Z-999"))
        self.session.post.side_effect = [response(wrong)]
        self.assertEqual(run(self.client, 1), {row["id"]: "no_confirmed_parcel"})
        self.assertEqual(self.session.post.call_count, 1)

    def test_transport_failure_stops_run_and_is_never_retried(self):
        first, second = self.cohort[0], self.cohort[1]
        self.session.post.side_effect = [response({}, 500)]
        outcomes = run(self.client)
        self.assertEqual(list(outcomes), [first["id"]])
        self.assertTrue(outcomes[first["id"]].startswith("blocked: UAT HTTP 500"))
        self.session.post.side_effect = [response(detail(second)), response(core()), response(documents())]
        outcomes = run(self.client, 2)
        self.assertTrue(outcomes[first["id"]].startswith("blocked: Prior request unresolved"))
        self.assertEqual(outcomes[second["id"]], "complete")
        self.assertEqual(self.session.post.call_count, 4)

    def test_outside_cohort_is_refused(self):
        with self.assertRaises(PilotBlocked):
            self.client.run_lead(dict(self.cohort[0], apn="1"))
        self.session.post.assert_not_called()

    def test_scorecard_counts_fill_against_ours(self):
        row = self.cohort[0]
        self.session.post.side_effect = [response(detail(row)), response(core()), response(documents())]
        run(self.client, 1)
        card = write_scorecard(self.cohort, self.temp.name)
        self.assertEqual((card["cohort"], card["scored"]), (3, 1))
        fields = card["overall"]["fields"]
        self.assertEqual(set(fields), set(FIELDS))
        for name in ("parcel_match", "owner", "mailing_address", "assessor_value", "last_sale",
                     "recorded_mortgage", "tax_delinquency", "vesting", "deed_image"):
            self.assertEqual(fields[name]["datatree"], 1, name)
        for name in ("avm", "comparable_sales", "foreclosure_record", "listing", "finance_image",
                     "phone", "current_payoff"):
            self.assertEqual(fields[name]["datatree"], 0, name)
        self.assertEqual(fields["recorded_mortgage"]["datatree_only"], 1)
        self.assertEqual(fields["tax_delinquency"]["datatree_only"], 0)
        self.assertEqual(card["by_county"]["hamilton"]["leads"], 1)
        self.assertFalse(card["production_writes"])
        self.assertTrue((Path(self.temp.name) / "benchmark-leads.csv").is_file())

    def test_scorecard_skips_leads_never_requested(self):
        self.assertEqual(scorecard(self.cohort, lambda body: None)["scored"], 0)

    def test_score_without_ledger_is_blocked(self):
        with tempfile.TemporaryDirectory() as empty, self.assertRaises(PilotBlocked):
            ledger_lookup(empty)


if __name__ == "__main__":
    unittest.main()
