import unittest

from src.bots import mortgage_amortizer_bot as am
from src.bots.auto_promoter_bot import _is_defensible


def debt(amount=264479.0, day="2024-08-15", kind="mortgage_original", label="Shelby County Register of Deeds index, deed of trust instrument 24073052"):
    return {"kind": kind, "amount": amount, "as_of": day,
            "source": {"label": label, "url": "https://search.register.shelby.tn.us/pdetail.php?instnum=24073052"}}


def raw(*debts):
    return {"pilot_review": {"economics": {"known_debt": list(debts)}}}


class RecordedLoanTests(unittest.TestCase):
    def test_reads_the_sourced_original_loan_from_the_card(self):
        loan = am.recorded_loan(raw(debt()))
        self.assertEqual((loan["original_principal"], loan["loan_date"], loan["recorded_loans_on_card"]), (264479.0, "2024-08-15", 1))
        self.assertIn("Register of Deeds", loan["source_label"])

    def test_the_latest_recorded_loan_wins_and_the_count_is_kept(self):
        loan = am.recorded_loan(raw(debt(90000.0, "2011-03-02"), debt(150000.0, "2021-06-30")))
        self.assertEqual((loan["original_principal"], loan["recorded_loans_on_card"]), (150000.0, 2))

    def test_unsourced_undated_or_other_debt_is_not_a_recorded_loan(self):
        for bad in (debt(label=""), debt(day="not dated"), debt(amount=0), debt(kind="tax_balance"), "x"):
            self.assertIsNone(am.recorded_loan(raw(bad)))
        for empty in (None, {}, {"pilot_review": None}, raw()):
            self.assertIsNone(am.recorded_loan(empty))

    def test_origination_uses_the_recorded_date_and_that_years_rate(self):
        got = am._resolve_origination({}, raw(debt()))
        self.assertEqual((got["source"], got["origination_year"], got["term_years"]), ("recorded_deed_of_trust", 2024, 30))
        self.assertEqual(got["rate_pct"], am.TN_AVG_30Y_RATES.get(2024, am.DEFAULT_RATE))
        self.assertIn("recorded_deed_of_trust", am.PROMOTE_SOURCES)

    def test_a_register_lookup_still_outranks_the_card_and_hmda_does_not(self):
        rod = {"rod_lookup": {"original_principal": "100000", "document_date": "2019-05-01"}}
        self.assertEqual(am._resolve_origination(rod, raw(debt()))["source"], "ustitlesearch_rod")
        hmda = {"mortgage_signal": {"source": "hmda_match", "amount": 120000, "match_year": 2020}}
        self.assertEqual(am._resolve_origination(hmda, raw(debt()))["source"], "recorded_deed_of_trust")

    def test_a_row_with_only_a_card_loan_is_now_in_scope(self):
        self.assertTrue(am._defensible_source({}, raw(debt())))
        self.assertFalse(am._defensible_source({}, raw()))
        self.assertFalse(am._defensible_source({}))


class PromoterTests(unittest.TestCase):
    def test_a_sourced_recorded_loan_estimate_is_defensible(self):
        pm = {"mortgage_balance_amortized": {"source": "recorded_deed_of_trust", "source_label": "Shelby County Register of Deeds index"}}
        self.assertEqual(_is_defensible(pm), (True, "recorded_deed_of_trust"))

    def test_an_unsourced_or_hmda_estimate_is_still_not(self):
        self.assertEqual(_is_defensible({"mortgage_balance_amortized": {"source": "recorded_deed_of_trust"}}), (False, ""))
        self.assertEqual(_is_defensible({"mortgage_balance_amortized": {"source": "hmda_match", "source_label": "x"}}), (False, ""))
        self.assertEqual(_is_defensible({"mortgage_signal": {"source": "hmda_match"}}), (False, ""))
        self.assertEqual(_is_defensible({"mortgage_signal": "bad"}), (False, ""))
        self.assertEqual(_is_defensible({"rod_lookup": {"x": 1}}), (True, "ustitlesearch_rod"))


if __name__ == "__main__":
    unittest.main()
