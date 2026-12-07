from datetime import date
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

import requests

from src.enrichment.datatree_uat import (
    ACCESS_END, PRODUCT, PilotBlocked, UatClient, assess, report_request, validate_cohort,
)


def cohort():
    return [{"id": f"00000000-0000-0000-0000-{n:012d}", "apn": f"127M-A-00{n}",
             "county_fips": "47065", "expected_owner": "Example Owner LLC",
             "purpose": "internal control"} for n in range(1, 6)]


def ready(row):
    return {"Reports": [{"ReportName": PRODUCT, "ReportStatus": "Ready", "Data": {
        "SubjectProperty": {"SitusAddress": {"APN": row["apn"]}, "ParsedStreetAddress": {}},
        "LocationInformation": {"APN": row["apn"], "CountyFips": 47065},
        "OwnerInformation": {"OwnerNames": row["expected_owner"]}}}]}


def response(body, status=200):
    res = Mock(status_code=status)
    res.json.return_value = body
    return res


class PilotTests(unittest.TestCase):
    def test_request_uses_verified_uat_schema(self):
        row = cohort()[0]
        self.assertEqual(report_request(row), {
            "ProductNames": ["PropertyDetailReport"], "SearchType": "APN",
            "APNDetail": {"Apn": row["apn"], "StateFips": 47, "CountyFips": 47065}})

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.rows = cohort()
        self.session = Mock()
        self.clients = []

    def tearDown(self):
        for client in self.clients:
            client.close()
        self.temp.cleanup()

    def client(self, **kwargs):
        client = UatClient(Path(self.temp.name), self.rows,
                           "00000000-0000-0000-0000-000000000001", "test-secret-not-real-123",
                           session=self.session, **kwargs)
        self.clients.append(client)
        return client

    def test_five_distinct_tennessee_properties_required(self):
        for bad in (self.rows[:4], self.rows + self.rows[:1], self.rows[:4] + self.rows[:1]):
            with self.assertRaises(PilotBlocked):
                validate_cohort(bad)
        self.rows[0]["county_fips"] = "12001"
        with self.assertRaises(PilotBlocked):
            validate_cohort(self.rows)

    def test_missing_identity_rejected(self):
        for key in ("id", "apn", "county_fips", "expected_owner", "purpose"):
            rows = cohort()
            rows[0][key] = ""
            with self.assertRaises(PilotBlocked):
                validate_cohort(rows)

    def test_email_delivery_note_is_not_a_secret(self):
        with self.assertRaises(PilotBlocked):
            UatClient(self.temp.name, self.rows, self.rows[0]["id"],
                      "This will arrive in a separate automated email.", session=self.session)
        self.session.post.assert_not_called()

    def test_expired_pilot_rejected(self):
        with self.assertRaises(PilotBlocked):
            self.client(today=ACCESS_END)
        self.session.post.assert_not_called()

    def test_auth_uses_only_uat_and_disables_redirects(self):
        self.session.post.return_value = response("header.payload.signature")
        client = self.client()
        client.authenticate()
        args, kw = self.session.post.call_args
        self.assertEqual(args[0], "https://dtapiuat.datatree.com/api/Login/AuthenticateClient")
        self.assertEqual(kw["params"], {"Ver": "1.0"})
        self.assertFalse(kw["allow_redirects"])
        self.assertFalse(self.session.trust_env)
        self.assertNotIn("Authorization", kw["headers"])
        self.assertEqual(client.token, "header.payload.signature")

    def test_invalid_token_rejected(self):
        self.session.post.return_value = response({"error": "no token"})
        with self.assertRaises(PilotBlocked):
            self.client().authenticate()

    def test_http_error_never_leaks_body_or_secret(self):
        self.session.post.return_value = response({"secret": "test-secret-not-real-123"}, 401)
        with self.assertRaises(PilotBlocked) as error:
            self.client().authenticate()
        self.assertEqual(str(error.exception), "UAT HTTP 401; no automatic retry")
        self.assertEqual(self.session.post.call_count, 1)

    def test_redirect_not_followed_or_treated_as_success(self):
        self.session.post.return_value = response({}, 302)
        with self.assertRaises(PilotBlocked):
            self.client().authenticate()

    def test_no_token_no_request(self):
        with self.assertRaises(PilotBlocked):
            self.client().coverage()
        self.session.post.assert_not_called()

    def test_county_coverage_is_bounded_and_cached(self):
        client = self.client()
        client.token = "test.token.value"
        self.session.post.return_value = response({"coverage": "example"})
        self.assertEqual(client.coverage(), client.coverage())
        self.assertEqual(self.session.post.call_count, 1)
        self.assertEqual(self.session.post.call_args.kwargs["json"], {"StateFips": "47"})

    def test_repeat_and_second_client_reuse_saved_response(self):
        client = self.client()
        client.token = "test.token.value"
        self.session.post.return_value = response(ready(self.rows[0]))
        first = client.property_detail(self.rows[0])
        self.assertEqual(client.property_detail(self.rows[0]), first)
        second = self.client()
        self.assertEqual(second.property_detail(self.rows[0]), first)
        self.assertEqual(self.session.post.call_count, 1)
        self.assertEqual(self.session.post.call_args.kwargs["headers"]["Authorization"],
                         "Bearer test.token.value")

    def test_timeout_reserved_and_never_retried(self):
        client = self.client()
        client.token = "test.token.value"
        self.session.post.side_effect = requests.Timeout("sensitive provider detail")
        with self.assertRaisesRegex(PilotBlocked, "transport failure"):
            client.property_detail(self.rows[0])
        with self.assertRaisesRegex(PilotBlocked, "manual reconciliation"):
            client.property_detail(self.rows[0])
        self.assertEqual(self.session.post.call_count, 1)

    def test_unresolved_reservation_blocks_another_client(self):
        client = self.client()
        import hashlib
        from src.enrichment.datatree_uat import canonical
        fp = hashlib.sha256(canonical(["/api/Report/GetReport", report_request(self.rows[0])]).encode()).hexdigest()
        with client.db:
            client.db.execute("INSERT INTO requests VALUES (?,?, 'reserved',NULL,'today')", (fp, PRODUCT))
        with self.assertRaisesRegex(PilotBlocked, "manual reconciliation"):
            self.client().property_detail(self.rows[0])
        self.session.post.assert_not_called()

    def test_outside_cohort_rejected(self):
        client = self.client()
        other = dict(self.rows[0], apn="DIFFERENT")
        with self.assertRaises(PilotBlocked):
            client.property_detail(other)
        self.session.post.assert_not_called()

    def test_same_ledger_cannot_change_cohort(self):
        self.client()
        self.rows[0]["apn"] = "another"
        with self.assertRaisesRegex(PilotBlocked, "different cohort"):
            self.client()

    def test_cap_counts_failures_and_reservations(self):
        client = self.client()
        with client.db:
            for i in range(5):
                client.db.execute("INSERT INTO requests VALUES (?,?, 'failed',NULL,'today')", (str(i), PRODUCT))
        with self.assertRaisesRegex(PilotBlocked, "cap reached"):
            client.property_detail(self.rows[0])
        self.session.post.assert_not_called()

    def test_credentials_never_stored_in_ledger(self):
        client = self.client()
        dump = "\n".join(client.db.iterdump())
        self.assertNotIn("test-secret", dump)

    def test_matched_parcel_does_not_qualify_outreach(self):
        result = assess(self.rows[0], ready(self.rows[0]))
        self.assertEqual(result["status"], "parcel_confirmed")
        self.assertFalse(result["production_write"])
        self.assertEqual(result["qualification"], "unchanged_internal_evaluation_only")

    def test_khanlarian_wrong_parcel_value_never_accepted(self):
        row = dict(self.rows[0], apn="081101 00011")
        body = ready(row)
        data = body["Reports"][0]["Data"]
        data["SubjectProperty"]["SitusAddress"]["APN"] = "D0242N E00083"
        data["TaxInformation"] = {"MarketValue": 295700}
        self.assertEqual(assess(row, body)["status"], "parcel_or_county_conflict")
        self.assertNotIn("value", assess(row, body))

    def test_wrong_county_rejected(self):
        body = ready(self.rows[0])
        body["Reports"][0]["Data"]["LocationInformation"]["CountyFips"] = 47157
        self.assertEqual(assess(self.rows[0], body)["status"], "parcel_or_county_conflict")

    def test_unit_mismatch_rejected(self):
        self.rows[0]["unit"] = "2"
        self.assertEqual(assess(self.rows[0], ready(self.rows[0]))["status"], "unit_conflict")

    def test_owner_change_stays_in_review(self):
        body = ready(self.rows[0])
        body["Reports"][0]["Data"]["OwnerInformation"]["OwnerNames"] = "NEW OWNER"
        self.assertEqual(assess(self.rows[0], body)["status"], "owner_needs_review")

    def test_200_unavailable_pending_or_multiple_not_success(self):
        for body in ({}, {"Reports": []}, {"LitePropertyList": [{}]},
                     {"Reports": [ready(self.rows[0])["Reports"][0]] * 2}):
            self.assertEqual(assess(self.rows[0], body)["status"], "ambiguous_or_missing_report")
        for state in ("Pending", "Unavailable", "", None):
            body = ready(self.rows[0])
            body["Reports"][0]["ReportStatus"] = state
            self.assertEqual(assess(self.rows[0], body)["status"], "report_not_ready")

    def test_wrong_product_not_accepted(self):
        body = ready(self.rows[0])
        body["Reports"][0]["ReportName"] = "TaxSource"
        self.assertEqual(assess(self.rows[0], body)["status"], "unexpected_product")

    def test_malformed_nested_response_does_not_clear_property(self):
        body = ready(self.rows[0])
        body["Reports"][0]["Data"]["SubjectProperty"] = ["unexpected"]
        body["Reports"][0]["Data"]["LocationInformation"] = "unexpected"
        self.assertEqual(assess(self.rows[0], body)["status"], "parcel_or_county_conflict")

    def test_git_checkout_cannot_hold_evaluation_data(self):
        output = Path(self.temp.name) / "other-repo"
        output.mkdir()
        (output / ".git").write_text("gitdir: elsewhere")
        with self.assertRaisesRegex(PilotBlocked, "outside the Git"):
            UatClient(output / "reports", self.rows, self.rows[0]["id"], "test-secret-not-real-123")

    def test_invalid_json_no_retry_and_no_response_dump(self):
        self.session.post.return_value = response(None)
        self.session.post.return_value.json.side_effect = ValueError("sensitive payload")
        with self.assertRaisesRegex(PilotBlocked, "invalid JSON") as error:
            self.client().authenticate()
        self.assertNotIn("sensitive", str(error.exception))
        self.assertEqual(self.session.post.call_count, 1)


if __name__ == "__main__":
    unittest.main()
