from datetime import date
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

from src.enrichment.datatree_benchmark import (
    CORE, DOCUMENTS, EXPORT_PATH, FIELDS, NO_MATCH, BenchmarkClient, address_request,
    build_cohort, format_variant, ledger_lookup, read_credentials, run, scorecard,
    write_scorecard,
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
            "asset": {"parcel": f"127M-A-{n:03d}", "address": f"{n} Main St, Chattanooga, TN"},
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
            "Transactions": [{"TypeDescription": "FINANCE", "LoanAmount": 50000, "TxDate": "2021-05-01"},
                             {"TypeDescription": "FINANCE", "LoanAmount": 70000, "TxDate": "2014-07-31"}],
            "LegalAndVestingData": {"VestingName": "Example Owner", "VestingDescription": "SINGLE"},
            "TaxStatusData": {"Taxes": {"DelinquentBills": [{"DelinquentBaseAmt": 10}]}}}),
        ready("SalesComparables", {"ComparableCount": 0}),
        {"ReportName": "ForeclosureReport", "ReportStatus": "NotAvailable"},
        {"ReportName": "ProcisionPremier", "ReportStatus": "NotAvailable"}]}


def documents():
    return {"Reports": [{"ReportName": "LastTransferDocument", "ReportStatus": "Ready"},
                        {"ReportName": "LastFinanceDocument", "ReportStatus": "NotAvailable"}]}


def export(property_id=555):
    return {"Reports": [{"ReportName": "PropertyDetailExport", "ReportStatus": "Ready", "Data": {
        "PropertyData": [{"PropertyId": property_id, "FirstOpenLienMortgageAmount": 50000,
                          "FirstEstimatedOpenLienBalance": 41000}]}}]}


def no_match():
    return response({"StatusCode": 0, "Message": NO_MATCH}, 400)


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

    def full(self, row):
        return [response(detail(row)), response(core()), response(export()), response(documents())]

    def test_full_lead_uses_console_verified_shapes_then_replays_without_network(self):
        row = self.cohort[0]
        self.session.post.side_effect = self.full(row)
        self.assertEqual(run(self.client, 1), {row["id"]: "exact_parcel"})
        calls = self.session.post.call_args_list
        bodies = [call.kwargs["json"] for call in calls]
        self.assertEqual(bodies[0], report_request(row))
        self.assertEqual(bodies[1], {"ReferenceId": "bench-" + row["id"] + "-core", "SearchType": "Property",
                                     "PropertyId": 555, "ProductNames": CORE + ["ProcisionPremier"]})
        self.assertEqual(bodies[3]["ProductNames"], DOCUMENTS)
        self.assertTrue(calls[2].args[0].endswith(EXPORT_PATH))
        self.assertEqual(bodies[2], {
            "ReferenceId": "bench-" + row["id"] + "-mtg", "ProductNames": "PropertyDetailExport",
            "AddOnProductNames": ["OpenMortgageExport"], "CountOnly": "false", "MaxReturn": 1,
            "Filters": [{"FilterName": "PropertyId", "FilterOperator": "is", "FilterValues": ["555"]}]})
        self.assertEqual(run(self.client, 0), {row["id"]: "exact_parcel"})
        self.assertEqual(self.session.post.call_count, 4)

    def test_batch_limits_new_leads_and_later_runs_resume(self):
        first, second, third = self.cohort
        self.session.post.side_effect = self.full(first)
        self.assertEqual(list(run(self.client, 1)), [first["id"]])
        self.session.post.side_effect = self.full(second)
        self.assertEqual(list(run(self.client, 1)), [first["id"], second["id"]])
        self.assertEqual(self.session.post.call_count, 8)
        self.assertEqual(self.client.usage(), {"complete": 8})

    def test_vendor_no_match_is_a_result_and_the_run_continues(self):
        first, second = self.cohort[0], self.cohort[1]
        self.session.post.side_effect = [no_match(), no_match(), *self.full(second)]
        outcomes = run(self.client, 2)
        self.assertEqual(outcomes, {first["id"]: "no_match", second["id"]: "exact_parcel"})
        self.assertEqual(self.session.post.call_args_list[1].kwargs["json"], address_request(first))
        self.assertEqual(run(self.client, 0), outcomes)
        self.assertEqual(self.session.post.call_count, 6)

    def test_format_variant_found_by_address_gets_follow_ups(self):
        row = self.cohort[0]
        variant = detail(dict(row, apn=row["apn"][:-1]))
        self.session.post.side_effect = [no_match(), response(variant), response(core()),
                                         response(export()), response(documents())]
        self.assertEqual(run(self.client, 1), {row["id"]: "parcel_format_variant"})
        self.assertEqual(self.session.post.call_count, 5)

    def test_format_variant_from_the_parcel_search_needs_no_address_lookup(self):
        row = self.cohort[0]
        padded = detail(dict(row, apn=row["apn"][:-1]))
        self.session.post.side_effect = [response(padded), response(core()), response(export()),
                                         response(documents())]
        self.assertEqual(run(self.client, 1), {row["id"]: "parcel_format_variant"})
        self.assertEqual(self.session.post.call_count, 4)

    def test_server_errors_cost_one_request_each_and_stop_the_run_on_the_third(self):
        rows = [staged(n) for n in range(1, 6)]
        cohort = build_cohort(rows, 5, FIPS)
        self.client.close()
        with tempfile.TemporaryDirectory() as temp:
            client = BenchmarkClient(temp, cohort, CLIENT_ID, SECRET, session=self.session,
                                     today=date(2026, 12, 7))
            client.PAUSE_SECONDS, client.token = 0, "a.b.c"
            first = cohort[0]
            self.session.post.side_effect = [
                response(detail(first)), response(core()), response(export()), response({}, 500),
                response({}, 500), response({}, 502), response(detail(cohort[4]))]
            outcomes = run(client, 5)
            client.close()
        self.assertTrue(outcomes[first["id"]].startswith("blocked: UAT HTTP 500"))
        self.assertEqual(len(outcomes), 3)
        self.assertEqual(self.session.post.call_count, 6)

    def test_address_hit_on_a_different_parcel_owner_or_county_is_refused(self):
        row = dict(self.cohort[0], apn="081101  00011")
        ok = detail(dict(row, apn="081101  0001"))
        self.assertEqual(format_variant(row, ok), 555)
        self.assertIsNone(format_variant(row, detail(dict(row, apn="D0-242N-E0-0083"))))
        self.assertIsNone(format_variant(dict(row, apn="043009"), detail(dict(row, apn="04-3009-0-0085"))))
        other_owner = detail(dict(row, apn="081101  0001"))
        other_owner["Reports"][0]["Data"]["OwnerInformation"]["OwnerNames"] = "SOMEONE ELSE LLC"
        self.assertIsNone(format_variant(row, other_owner))
        self.assertEqual(format_variant(row, other_owner, need_owner=False), 555)
        self.assertIsNone(format_variant(row, detail(dict(row, apn="081101  0001", county_fips="47157"))))
        self.assertIsNone(format_variant(row, {"LitePropertyList": [{}], "Reports": None}))

    def test_county_padding_and_alternate_parcel_numbers_are_the_same_parcel(self):
        wilson = dict(self.cohort[0], apn="095 099L D 02300 000 2027")
        self.assertEqual(format_variant(wilson, detail(dict(wilson, apn="099L-D-023.00"))), 555)
        rutherford = dict(self.cohort[0], apn="071H-D-015.18-000")
        hit = detail(dict(rutherford, apn="R0123831"))
        self.assertIsNone(format_variant(rutherford, hit))
        hit["Reports"][0]["Data"]["LocationInformation"]["AlternateAPN"] = "071H-D-015.18-000"
        self.assertEqual(format_variant(rutherford, hit), 555)

    def test_order_allotment_is_not_a_miss_and_stops_new_requests(self):
        first, second = self.cohort[0], self.cohort[1]
        refused = {"Reports": [{"ReportName": PRODUCT, "ReportStatus": "Disallowed",
                                "Message": "You have reached your maximum allotment"}]}
        self.session.post.side_effect = [response(refused)]
        outcomes = run(self.client, 3)
        self.assertEqual(list(outcomes), [first["id"]])
        self.assertTrue(outcomes[first["id"]].startswith("order_cap (order allotment reached"))
        self.assertEqual(self.session.post.call_count, 1)
        self.session.post.side_effect = self.full(second)
        self.assertEqual(run(self.client, 1), {first["id"]: "order_cap", second["id"]: "exact_parcel"})
        card = write_scorecard(self.cohort, self.temp.name)["overall"]
        self.assertEqual((card["leads"], card["tested"], card["matched"]), (2, 1, 1))

    def test_refused_detail_that_names_the_property_is_confirmed_from_the_export(self):
        first, second = self.cohort[0], self.cohort[1]
        refused = {"Reports": [{"ReportName": PRODUCT, "ReportStatus": "Disallowed", "PropertyId": 555,
                                "Message": "You have reached your maximum allotment"}]}

        def exported(row, **change):
            prop = {"PropertyId": 555, "APNFormatted": row["apn"], "Fipscode": row["county_fips"],
                    "OwnersAll": row["expected_owner"], "MailingFullAddress": "1 MAIN ST", "MarketValue": 200000,
                    "LMSSaleDate": "20190110", "LMSSalePrice": "150000.00",
                    "FirstOpenLienMortgageAmount": 100000, "FirstEstimatedOpenLienBalance": 90000, **change}
            return {"Reports": [{"ReportName": "PropertyDetailExport", "ReportStatus": "Ready",
                                 "Data": {"PropertyData": [prop]}}]}
        self.session.post.side_effect = [response(refused), response(exported(first)), response(core()),
                                         response(documents()),
                                         response(refused), response(exported(second, APNFormatted="999-99-999"))]
        outcomes = run(self.client, 3)
        self.assertEqual(outcomes[first["id"]], "exact_parcel")
        # A property the export does not tie to our parcel stays untested, and the run stops.
        self.assertTrue(outcomes[second["id"]].startswith("order_cap"))
        self.assertEqual(self.session.post.call_count, 6)
        card = write_scorecard(self.cohort, self.temp.name)
        lead = next(l for l in card["leads"] if l["id"] == first["id"])
        self.assertTrue(all(lead["filled"][k] for k in ("owner", "mailing_address", "assessor_value", "last_sale",
                                                        "open_mortgage", "estimated_balance")))
        self.assertEqual((card["overall"]["tested"], card["overall"]["matched"]), (1, 1))

    def test_export_and_value_only_orders_two_products_and_scores_the_value(self):
        row = self.cohort[0]
        self.client.SKIP = ("core", "documents")
        value = {"Reports": [{"ReportName": "ProcisionPremier", "ReportStatus": "Ready", "Data": {}}]}
        self.session.post.side_effect = [response(detail(row)), response(value), response(export())]
        self.assertEqual(run(self.client, 1), {row["id"]: "exact_parcel"})
        bodies = [call.kwargs["json"] for call in self.session.post.call_args_list]
        self.assertEqual(bodies[1]["ProductNames"], ["ProcisionPremier"])
        self.assertEqual(bodies[1]["ReferenceId"], "bench-" + row["id"] + "-avm")
        lead = write_scorecard(self.cohort, self.temp.name)["leads"][0]
        self.assertTrue(lead["filled"]["avm"] and lead["filled"]["estimated_balance"])
        self.assertFalse(lead["filled"]["vesting"])

    def test_reduced_mode_never_reorders_a_lead_whose_core_reports_are_in_the_ledger(self):
        row = self.cohort[0]
        self.session.post.side_effect = self.full(row)
        run(self.client, 1)
        self.client.SKIP = ("core", "documents")
        self.assertEqual(run(self.client, 0), {row["id"]: "exact_parcel"})
        self.assertEqual(self.session.post.call_count, 4)

    def test_address_lookup_needs_a_full_tennessee_street_address(self):
        row = self.cohort[0]
        self.assertIsNone(address_request(dict(row, address="3911 WINDYKE, Shelby County")))
        self.assertIsNone(address_request(dict(row, address="Main St, Nashville, TN")))
        self.assertEqual(address_request(dict(row, address="100 Henry Dr, Burns, TN 37029"))["FullAddress"],
                         "100 Henry Dr, Burns, TN 37029")

    def test_other_failures_stop_the_run_and_are_never_retried(self):
        first, second = self.cohort[0], self.cohort[1]
        self.session.post.side_effect = [response({"Message": "quota"}, 429)]
        outcomes = run(self.client)
        self.assertEqual(list(outcomes), [first["id"]])
        self.assertTrue(outcomes[first["id"]].startswith("blocked: UAT HTTP 429"))
        self.session.post.side_effect = self.full(second)
        outcomes = run(self.client, 2)
        self.assertTrue(outcomes[first["id"]].startswith("blocked: Prior request unresolved"))
        self.assertEqual(outcomes[second["id"]], "exact_parcel")
        self.assertEqual(self.session.post.call_count, 5)

    def test_other_http_400_is_still_a_failure(self):
        self.session.post.side_effect = [response({"Message": "Request doesnot contain ClientCallBackUrl"}, 400)]
        outcome = run(self.client, 1)[self.cohort[0]["id"]]
        self.assertTrue(outcome.startswith("blocked: UAT HTTP 400"))

    def test_documents_can_be_left_for_a_later_pass(self):
        row = self.cohort[0]
        self.client.SKIP = ("avm", "documents")
        self.session.post.side_effect = [response(detail(row)), response(core()), response(export())]
        run(self.client, 1)
        card = write_scorecard(self.cohort, self.temp.name)
        self.assertEqual(card["overall"]["documents_checked"], 0)
        self.client.SKIP = ("avm",)
        self.session.post.side_effect = [response(documents())]
        run(self.client, 0)
        card = write_scorecard(self.cohort, self.temp.name)
        self.assertEqual(card["overall"]["documents_checked"], 1)
        self.assertEqual(card["overall"]["fields"]["deed_image"]["datatree"], 1)
        self.assertEqual(self.session.post.call_count, 4)

    def test_outside_cohort_is_refused(self):
        with self.assertRaises(PilotBlocked):
            self.client.run_lead(dict(self.cohort[0], apn="1"))
        self.session.post.assert_not_called()

    def test_scorecard_counts_fill_against_ours(self):
        first, second = self.cohort[0], self.cohort[1]
        self.session.post.side_effect = [*self.full(first), no_match(), no_match()]
        run(self.client, 2)
        card = write_scorecard(self.cohort, self.temp.name)
        self.assertEqual((card["cohort"], card["scored"]), (3, 2))
        self.assertEqual(card["overall"]["identity"], {"exact_parcel": 1, "no_match": 1})
        fields = card["overall"]["fields"]
        self.assertEqual(set(fields), set(FIELDS))
        for name in ("parcel_match", "owner", "mailing_address", "assessor_value", "last_sale",
                     "recorded_mortgage", "open_mortgage", "estimated_balance", "tax_delinquency",
                     "vesting", "deed_image"):
            self.assertEqual(fields[name]["datatree"], 1, name)
        for name in ("avm", "comparable_sales", "foreclosure_record", "listing", "finance_image",
                     "estimated_equity", "phone", "current_payoff"):
            self.assertEqual(fields[name]["datatree"], 0, name)
        self.assertEqual(fields["recorded_mortgage"]["datatree_only"], 1)
        self.assertEqual(fields["tax_delinquency"]["ours_only"], 1)
        self.assertEqual(card["by_county"]["hamilton"]["leads"], 2)
        self.assertFalse(card["production_writes"])
        self.assertTrue((Path(self.temp.name) / "benchmark-leads.csv").is_file())

    def test_prior_owner_loan_is_not_counted_as_a_recorded_mortgage(self):
        row = self.cohort[0]
        old = core()
        old["Reports"][0]["Data"]["Transactions"].pop(0)
        self.session.post.side_effect = [response(detail(row)), response(old),
                                         response(export()), response(documents())]
        run(self.client, 1)
        fields = write_scorecard(self.cohort, self.temp.name)["overall"]["fields"]
        self.assertEqual(fields["recorded_mortgage"]["datatree"], 0)

    def test_scorecard_skips_leads_never_requested(self):
        self.assertEqual(scorecard(self.cohort, lambda path, body: None)["scored"], 0)

    def test_score_without_ledger_is_blocked(self):
        with tempfile.TemporaryDirectory() as empty, self.assertRaises(PilotBlocked):
            ledger_lookup(empty)

    def test_credentials_file_is_parsed_without_echo(self):
        path = Path(self.temp.name) / "creds.env"
        path.write_text("# note\nDATATREE_UAT_CLIENT_ID = " + CLIENT_ID +
                        "\nDATATREE_UAT_CLIENT_SECRET=\"" + SECRET + "\"\n", encoding="utf-8")
        self.assertEqual(read_credentials(path), (CLIENT_ID, SECRET))
        path.write_text("DATATREE_UAT_CLIENT_ID=\n", encoding="utf-8")
        self.assertEqual(read_credentials(path), ("", ""))


if __name__ == "__main__":
    unittest.main()
