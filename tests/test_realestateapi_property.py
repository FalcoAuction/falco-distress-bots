import os
import unittest
from unittest import mock

from src.bots import mortgage_amortizer_bot as am
from src.bots import realestateapi_property_bot as rp
from src.bots._paid import PAID_BOTS, PaidLookupBlocked
from src.bots.auto_promoter_bot import _is_defensible

ADDRESS = "217 Oleander Ln, Nashville TN 37211"


def record(**over):
    data = {
        "id": 190787647, "freeClear": False, "estimatedMortgageBalance": "241300", "openMortgageBalance": 250000,
        "estimatedValue": 410000, "estimatedEquity": 168700, "lastUpdateDate": "2026-12-01",
        "propertyInfo": {"address": {"house": "217", "street": "Oleander", "zip": "37211", "label": "217 Oleander Ln"}},
        "ownerInfo": {"owner1FullName": "Jane Doe", "mailAddress": {"label": "PO Box 1, Nashville TN"}},
        "currentMortgages": [
            {"amount": 250000, "recordingDate": "2021-06-30T00:00:00.000Z", "documentNumber": "202106300012345",
             "lenderName": "Example Bank", "position": "First", "loanType": "Conventional", "interestRate": 3,
             "term": "360", "termType": "Month"},
            {"amount": 40000, "recordingDate": "2023-02-01", "book": "12", "page": "34", "position": "Second"},
            {"amount": 9000, "position": "Third"}],
        "foreclosureInfo": [
            {"active": True, "documentType": "Notice of Trustee Sale", "recordingDate": "2026-11-20",
             "auctionDate": "2027-01-14", "defaultAmount": 18250, "originalLoanAmount": 250000,
             "trusteeFullName": "Example Trustee LLC"},
            {"active": False, "documentType": "Notice of Default", "recordingDate": "2019-01-02"}],
    }
    return {"data": {**data, **over}}


def row(rid="a", sale="2027-01-20", **over):
    base = {"id": rid, "pipeline_lead_key": "slug-" + rid, "property_address": "217 Oleander Ln, Nashville, TN 37211",
            "trustee_sale_date": sale, "phone_metadata": None, "lane": "pre_foreclosure", "known_debt": None}
    return {**base, **over}


class _Query:
    def __init__(self, db):
        self.db, self.change, self.rid = db, None, None

    def select(self, *_a, **_k): return self
    def in_(self, *_a): return self
    def order(self, *_a, **_k): return self
    def range(self, *_a): return self

    def eq(self, key, value):
        if key == "id":
            self.rid = value
        return self

    def update(self, change):
        self.change = change
        return self

    def execute(self):
        if self.change is not None:
            if self.db.get("fail_writes"):
                raise RuntimeError("write refused")
            self.db.setdefault("writes", []).append((self.rid, self.change))
            return mock.Mock(data=[])
        return mock.Mock(data=list(self.db["rows"]))


class _Client:
    def __init__(self, db): self.db = db
    def table(self, _name): return _Query(self.db)


class _Vendor:
    def __init__(self, answer=None, error=None):
        self.answer, self.error, self.asked = answer, error, []

    def property_detail(self, query):
        self.asked.append(query)
        if self.error:
            raise rp.LookupBlocked(self.error)
        return self.answer if self.answer is not None else {}


class ReadRecordTests(unittest.TestCase):
    def test_request_is_one_formatted_address_and_needs_a_zip(self):
        self.assertEqual(rp.lookup_input(row()), ({"address": ADDRESS}, None))
        self.assertEqual(rp.lookup_input(row(property_address="217 Oleander Ln, Nashville, TN")), (None, "zip_missing"))
        self.assertEqual(rp.lookup_input(row(property_address="Davidson County")), (None, "address_not_parsed"))

    def test_keeps_dated_loans_active_filings_and_estimates_but_no_owner_data(self):
        got = rp.read_record({"address": ADDRESS}, record())
        self.assertEqual(got["outcome"], "hit")
        self.assertEqual([(m["amount"], m["recorded"], m["instrument"]) for m in got["loans"]],
                         [(250000.0, "2021-06-30", "instrument 202106300012345"), (40000.0, "2023-02-01", "book 12 page 34")])
        self.assertEqual([(f["document_type"], f["auction_date"], f["default_amount"]) for f in got["foreclosures"]],
                         [("Notice of Trustee Sale", "2027-01-14", 18250.0)])
        self.assertEqual((got["vendor_estimated_balance"], got["vendor_estimated_value"]), (241300.0, 410000.0))
        self.assertNotIn("Jane", repr(got))
        self.assertNotIn("PO Box", repr(got))

    def test_another_property_or_an_empty_answer_yields_no_figures(self):
        other = record(propertyInfo={"address": {"house": "219", "zip": "37211"}})
        self.assertEqual(rp.read_record({"address": ADDRESS}, other), {"outcome": "address_mismatch"})
        wrong_zip = record(propertyInfo={"address": {"house": "217", "zip": "37013"}})
        self.assertEqual(rp.read_record({"address": ADDRESS}, wrong_zip), {"outcome": "address_mismatch"})
        for empty in ({}, None, {"data": None}, "text"):
            self.assertEqual(rp.read_record({"address": ADDRESS}, empty), {"outcome": "no_match"})


class ClientTests(unittest.TestCase):
    def test_errors_never_carry_the_key_and_are_not_retried(self):
        session = mock.Mock()
        session.post.return_value = mock.Mock(status_code=402, text="key tok-secret out of credits")
        with self.assertRaises(rp.LookupBlocked) as caught:
            rp.RealEstateAPI("tok-secret", session=session).property_detail({"address": ADDRESS})
        self.assertEqual(str(caught.exception), "RealEstateAPI HTTP 402; no automatic retry")
        self.assertEqual(session.post.call_count, 1)
        self.assertEqual(session.post.call_args.kwargs["headers"]["x-api-key"], "tok-secret")
        self.assertTrue(session.post.call_args.args[0].endswith("/v2/PropertyDetail"))
        session.post.return_value = mock.Mock(status_code=404)
        self.assertEqual(rp.RealEstateAPI("tok", session=session).property_detail({"address": ADDRESS}), {})
        with self.assertRaises(rp.LookupBlocked):
            rp.RealEstateAPI("bad key")


class RunTests(unittest.TestCase):
    def go(self, rows, vendor, gate=None, env=None, **db):
        store = {"rows": rows, **db}
        bot = rp.RealEstateAPIPropertyBot()
        bot._report_health = mock.Mock()
        bot._client = lambda key: vendor
        settings = {"FALCO_PAID_DATA_ENABLED": "1", "FALCO_REALESTATEAPI_KEY": "tok", **(env or {})}
        with mock.patch.dict(os.environ, settings), mock.patch.object(rp, "_supabase", return_value=_Client(store)), \
                mock.patch.object(rp, "require_paid_data", side_effect=gate) as asked:
            result = bot.run()
        return result, store.get("writes", []), asked

    def test_parked_unless_the_spend_switch_is_on(self):
        self.assertIn("realestateapi_property", PAID_BOTS)
        vendor = _Vendor(record())
        result, writes, asked = self.go([row()], vendor, env={"FALCO_PAID_DATA_ENABLED": "0"})
        self.assertEqual((result["status"], writes, vendor.asked, asked.call_count), ("parked_paid_data", [], [], 0))

    def test_the_database_switch_is_read_before_every_request(self):
        vendor = _Vendor(record())
        result, writes, asked = self.go([row("a"), row("b")], vendor)
        self.assertEqual((asked.call_count, len(vendor.asked), len(writes)), (2, 2, 2))
        vendor = _Vendor(record())
        result, writes, _ = self.go([row()], vendor, gate=PaidLookupBlocked("paid_data_disabled"))
        self.assertEqual((result["status"], writes, vendor.asked), ("parked_paid_data", [], []))

    def test_a_hit_is_stored_once_and_costed(self):
        vendor = _Vendor(record())
        result, writes, _ = self.go([row()], vendor)
        self.assertEqual((result["status"], result["with_loan"], result["estimated_cost_usd"]), ("ok", 1, 0.1))
        (rid, change), = writes
        kept = change["phone_metadata"]["realestateapi_property"]
        self.assertEqual((rid, kept["outcome"], len(kept["loans"])), ("a", "hit", 2))
        self.assertEqual(list(change), ["phone_metadata"], "no lead column is overwritten by vendor data")

    def test_a_miss_or_mismatch_is_recorded_so_it_is_never_bought_twice(self):
        result, writes, _ = self.go([row()], _Vendor({}))
        self.assertEqual((result["no_match"], writes[0][1]["phone_metadata"]["realestateapi_property"]["outcome"]), (1, "no_match"))
        seen = row(phone_metadata={"realestateapi_property": {"outcome": "no_match"}})
        vendor = _Vendor(record())
        result, writes, _ = self.go([seen], vendor)
        self.assertEqual((result["status"], writes, vendor.asked), ("zero_yield", [], []))

    def test_leads_a_free_recorded_source_covers_are_not_bought(self):
        covered = row("a", known_debt=[{"kind": "mortgage_original", "amount": 1}])
        looked_up = row("b", phone_metadata={"rod_lookup": {"original_principal": 1}})
        vendor = _Vendor(record())
        result, writes, _ = self.go([covered, looked_up], vendor)
        self.assertEqual((result["status"], vendor.asked), ("zero_yield", []))

    def test_soonest_sale_first_within_the_cap(self):
        rows = [row("late", "2027-03-01"), row("soon", "2027-01-05", property_address="9 First St, Nashville, TN 37211"),
                row("none", None)]
        vendor = _Vendor({})
        result, writes, _ = self.go(rows, vendor, env={"FALCO_MAX_REALESTATEAPI_PER_RUN": "2"})
        self.assertEqual([w[0] for w in writes], ["soon", "late"])

    def test_a_vendor_error_or_a_failed_write_stops_the_run(self):
        vendor = _Vendor(error="RealEstateAPI HTTP 429; no automatic retry")
        result, writes, _ = self.go([row("a"), row("b")], vendor)
        self.assertEqual((result["status"], len(vendor.asked), writes), ("failed", 1, []))
        vendor = _Vendor(record())
        result, _, _ = self.go([row("a"), row("b")], vendor, fail_writes=True)
        self.assertEqual((result["status"], len(vendor.asked)), ("failed", 1))

    def test_no_key_fails_closed(self):
        vendor = _Vendor(record())
        result, writes, _ = self.go([row()], vendor, env={"FALCO_REALESTATEAPI_KEY": ""})
        self.assertEqual((result["status"], vendor.asked), ("failed", []))


class BalanceTests(unittest.TestCase):
    def meta(self, **over):
        return {"realestateapi_property": rp.read_record({"address": ADDRESS}, record(**over))}

    def test_the_first_position_recorded_loan_feeds_the_balance_with_its_citation(self):
        got = am._resolve_origination(self.meta(), None)
        self.assertEqual((got["source"], got["original_principal"], got["loan_date"], got["rate_pct"]),
                         ("recorded_deed_of_trust", 250000.0, "2021-06-30", 3.0))
        self.assertEqual(got["method"], "vendor_recorded_dot+recorded_rate")
        self.assertIn("RealEstateAPI property record: deed of trust instrument 202106300012345", got["source_label"])
        self.assertTrue(am._defensible_source(self.meta()))

    def test_a_loan_with_no_recording_reference_is_not_a_recorded_loan(self):
        bare = self.meta(currentMortgages=[{"amount": 250000, "recordingDate": "2021-06-30"}])
        self.assertIsNone(am.vendor_loan(bare))
        self.assertFalse(am._defensible_source(bare))
        for odd in (None, {}, {"realestateapi_property": {"outcome": "address_mismatch", "loans": [{}]}},
                    {"realestateapi_property": "text"}):
            self.assertIsNone(am.vendor_loan(odd))

    def test_other_open_loans_come_back_as_junior_liens(self):
        loan = am.vendor_loan(self.meta())
        self.assertEqual(loan["junior_liens"], [{"amount": 40000.0, "recorded": "2023-02-01", "instrument": "book 12 page 34"}])

    def test_a_first_loan_that_cannot_be_the_foreclosed_debt_is_refused(self):
        def first(amount, day, value=410000):
            return self.meta(estimatedValue=value, currentMortgages=[
                {"amount": amount, "recordingDate": day, "documentNumber": "1", "position": "First"}])
        self.assertIsNone(am.vendor_loan(first(6072, "2024-01-11")), "a small lien filed as first")
        self.assertIsNone(am.vendor_loan(first(44000, "1998-03-05")), "recorded over 25 years ago")
        self.assertIsNone(am.vendor_loan(first(15000, "2020-01-01")), "under 5% of the value estimate")
        self.assertIsNotNone(am.vendor_loan(first(15000, "2020-01-01", value=120000)))
        self.assertFalse(am._defensible_source(first(6072, "2024-01-11")))

    def test_a_free_recorded_source_outranks_the_vendor_record(self):
        card = {"pilot_review": {"economics": {"known_debt": [
            {"kind": "mortgage_original", "amount": 99000.0, "as_of": "2020-01-02", "loan_date": "2020-01-02",
             "source": {"label": "Register index"}}]}}}
        self.assertEqual(am._resolve_origination(self.meta(), card)["original_principal"], 99000.0)

    def test_the_promoter_accepts_the_cited_estimate(self):
        amortized = {"mortgage_balance_amortized": {"source": "recorded_deed_of_trust",
                                                    "source_label": am.vendor_loan(self.meta())["source_label"]}}
        self.assertEqual(_is_defensible(amortized), (True, "recorded_deed_of_trust"))


if __name__ == "__main__":
    unittest.main()
