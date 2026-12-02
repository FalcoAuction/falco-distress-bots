import copy
import json
import unittest
from unittest.mock import patch

from src.bots import _co_assessor as assessor


LICENSE_TEXT = ('Jefferson County offers this service for informational purposes only and assumes no liability whatsoever associated with the use or misuse of this data. '
                'This data is provided "as is". Jefferson County disclaims all representations and warranties expressed or implied, including without limitation all representations and warranties as to the completeness, accuracy, correctness, merchantability and fitness for a particular purpose of any data and any and all warranties of title related thereto. '
                'This work is licensed under a Creative Commons Attribution 4.0 International License .')


class Response:
    def __init__(self, payload, status=200):
        self.status_code = status
        self.data = payload if isinstance(payload, bytes) else json.dumps(payload).encode()

    def iter_content(self, size):
        yield self.data

    def close(self):
        pass


class Session:
    headers = {"User-Agent": "python-requests/test"}

    def __init__(self, rows=None, truncated=False, robots=None, license_text=LICENSE_TEXT):
        self.rows = rows or []
        self.truncated = truncated
        self.robots = robots
        self.license_text = license_text
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append((url, kwargs))
        if url.endswith("robots.txt"):
            return Response(self.robots or b"", 200 if self.robots is not None else 404)
        if url == assessor.LICENSE_URL:
            return Response({"licenseInfo": self.license_text, "access": "public",
                             "url": assessor.QUERY_URL.rsplit("/20/query", 1)[0]})
        return Response({"features": [{"attributes": row} for row in self.rows],
                         "exceededTransferLimit": self.truncated})


def row(**changes):
    attributes = {"PIN": "59-000-00-001", "PARCELID": "59-000-00-001", "SCH": "000001",
                  "OWNNAM": "EXAMPLE OWNER", "OWNNAM2": None, "OWNNAM3": None,
                  "PRPSTRNUM": "06554", "PRPSTRDIR": "S", "PRPSTRNAM": "GARLAND",
                  "PRPSTRTYP": "WAY", "PRPSTRSFX": None, "PRPSTRUNT": None,
                  "PRPADDRESS": "6554 S GARLAND WAY", "PRPCTYNAM": "LITTLETON",
                  "PRPSTENAM": "CO", "PRPZIP5": "80123", "TOTACTVAL": 500000,
                  "ASMASDTOT": 30000, "ASMDT": None, "MAILSTRNBR": "100",
                  "MAILSTRNAM": "EXAMPLE", "MAILSTRTYP": "ST", "MAILSTRUNT": "2",
                  "MAILCTYNAM": "DENVER", "MAILSTENAM": "CO", "MAILZIP5": "80201"}
    attributes.update(changes)
    return attributes


class AssessorTests(unittest.TestCase):
    def setUp(self):
        sleeper = patch.object(assessor.time, "sleep")
        self.sleep = sleeper.start()
        self.addCleanup(sleeper.stop)
        self.case = {"county": "Jefferson", "state": "CO", "address": "6554 S Garland Way, Littleton, CO 80123",
                     "research_hold": True}

    def test_exact_unique_match_preserves_case_and_value_types(self):
        original = copy.deepcopy(self.case)
        session = Session([row()])
        result = assessor.enrich_case(self.case, session)
        self.assertEqual(result["status"], "matched")
        self.assertEqual(result["match"]["assessor_actual_value"], 500000)
        self.assertEqual(result["match"]["tax_assessed_value"], 30000)
        self.assertEqual(result["match"]["value_vintage"], "unknown")
        self.assertEqual(result["match"]["mailing_address"]["street"], "100 EXAMPLE ST UNIT 2")
        self.assertFalse(result["current_title_verified"])
        self.assertFalse(result["auction_ready"])
        self.assertEqual(self.case, original)
        params = session.calls[-1][1]["params"]
        self.assertEqual(params["where"], "PRPSTRNUM = '06554' AND PRPZIP5 = '80123'")
        self.assertEqual(params["resultRecordCount"], 20)
        self.assertEqual(params["returnGeometry"], "false")
        self.assertNotEqual(params["outFields"], "*")

    def test_units_directions_zip_and_city_must_match(self):
        for differences in ({"PRPSTRUNT": "2"}, {"PRPSTRDIR": "N"}, {"PRPZIP5": "80127"},
                            {"PRPCTYNAM": "GOLDEN"}, {"PRPSTENAM": "TN"}, {"PRPSTRNUM": "06555"}):
            with self.subTest(differences=differences):
                result = assessor.enrich_case(self.case, Session([row(**differences)]))
                self.assertEqual(result["status"], "unmatched")
                self.assertIsNone(result["match"])

    def test_unit_and_street_abbreviations(self):
        for address in ("6554 South Garland Way Unit 2, Littleton, CO 80123",
                        "6554 S. Garland Way #2, Littleton, CO 80123",
                        "6554 S Garland Way, UNIT 2, Littleton, CO 80123"):
            with self.subTest(address=address):
                result = assessor.enrich_case(dict(self.case, address=address), Session([row(PRPSTRUNT="2")]))
                self.assertEqual(result["status"], "matched")

    def test_multiple_matches_and_truncation_never_promote(self):
        for session in (Session([row(), row(PIN="other", PARCELID="other")]),
                        Session([row()], truncated=True), Session([row()] * 21)):
            with self.subTest(session=session):
                result = assessor.enrich_case(self.case, session)
                self.assertEqual(result["status"], "ambiguous")
                self.assertIsNone(result["match"])

    def test_explicit_unit_narrows_query_without_raising_bound(self):
        session = Session([row(PRPSTRUNT="UNIT 2")])
        result = assessor.enrich_case(dict(self.case, address="6554 S Garland Way Apt 2, Littleton, CO 80123"), session)
        self.assertEqual(result["status"], "matched")
        params = session.calls[-1][1]["params"]
        self.assertIn("PRPSTRUNT = '2'", params["where"])
        self.assertIn("PRPSTRUNT = 'UNIT 2'", params["where"])
        self.assertEqual(params["resultRecordCount"], 20)

    def test_arapahoe_and_other_states_make_no_requests(self):
        for case in ({"county": "Arapahoe", "state": "CO"}, {"county": "Jefferson", "state": "TN"}):
            with self.subTest(case=case):
                session = Session()
                result = assessor.enrich_case(case, session)
                self.assertEqual(result["status"], "blocked")
                self.assertFalse(session.calls)

    def test_ambiguous_and_injection_addresses_make_no_requests(self):
        for address in ("6554 Garland", "6554 S Garland Way Littleton CO 80123", "1 & 2 Main St, Golden, CO 80401",
                        "1/2 Main St, Golden, CO 80401", "1 Main St, Golden, TN 80401"):
            with self.subTest(address=address):
                session = Session()
                result = assessor.enrich_case(dict(self.case, address=address), session)
                self.assertEqual(result["status"], "unmatched")
                self.assertFalse(session.calls)

    def test_changed_license_and_robots_block_before_data(self):
        for session in (Session([row()], license_text=LICENSE_TEXT + " Automated access prohibited."),
                        Session([row()], robots=b"User-agent: *\nDisallow: /server2/")):
            with self.subTest(session=session):
                result = assessor.enrich_case(self.case, session)
                self.assertEqual(result["status"], "blocked")
                self.assertFalse(any(url == assessor.QUERY_URL for url, _ in session.calls))

    def test_policy_is_checked_once_per_session_day(self):
        session = Session([row()])
        assessor.enrich_case(self.case, session)
        assessor.enrich_case(self.case, session)
        self.assertEqual(sum(url == assessor.LICENSE_URL for url, _ in session.calls), 1)
        self.assertEqual(sum(url == assessor.QUERY_URL for url, _ in session.calls), 2)

    def test_minimum_request_spacing_even_without_robots_delay(self):
        session = Session()
        with patch.object(assessor.time, "monotonic", side_effect=[10, 10.2, 11]):
            assessor._read(session, assessor.ROOT + "/robots.txt", missing_ok=True)
            assessor._read(session, assessor.LICENSE_URL)
        self.assertAlmostEqual(self.sleep.call_args.args[0], 0.8)

    def test_changed_schema_missing_identifier_and_invalid_values(self):
        missing_field = row()
        missing_field.pop("PRPSTRUNT")
        self.assertEqual(assessor.enrich_case(self.case, Session([missing_field]))["status"], "blocked")
        self.assertEqual(assessor.enrich_case(self.case, Session([row(PIN=None, PARCELID=None)]))["status"], "unmatched")
        result = assessor.enrich_case(self.case, Session([row(TOTACTVAL=-1, ASMASDTOT=True)]))
        self.assertIsNone(result["match"]["assessor_actual_value"])
        self.assertIsNone(result["match"]["tax_assessed_value"])

    def test_http_redirect_and_large_responses_fail_closed(self):
        for response in (Response({}, status=302), Response(b"x" * (2 * 1024 * 1024 + 1))):
            with self.subTest(status=response.status_code):
                session = Session()
                with patch.object(session, "get", return_value=response):
                    self.assertEqual(assessor.enrich_case(self.case, session)["status"], "blocked")

    def test_malformed_json_structures_fail_closed(self):
        for payload in ([], {"features": [None]}, {"features": "changed"}, {"error": {"code": 500}}):
            with self.subTest(payload=payload):
                session = Session()
                original_get = session.get
                def get(url, **kwargs):
                    return Response(payload) if url == assessor.QUERY_URL else original_get(url, **kwargs)
                with patch.object(session, "get", side_effect=get):
                    self.assertEqual(assessor.enrich_case(self.case, session)["status"], "blocked")


if __name__ == "__main__":
    unittest.main()
