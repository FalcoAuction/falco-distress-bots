"""History lines for an unchanged fact are identical from one run to the
next, so the one-row-per-observation rule on lead_field_provenance sees the
repeat. Invented ids and amounts only. No network.

    python -m unittest tests.test_provenance_stable_metadata -v
"""
from __future__ import annotations

import copy
import os
import sys
import unittest
from datetime import date
from pathlib import Path
from unittest import mock

os.environ["NEXT_PUBLIC_SUPABASE_URL"] = ""
os.environ["SUPABASE_SERVICE_ROLE_KEY"] = ""
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from _fake_supabase import FakeClient  # noqa: E402
from src.bots import auto_promoter_bot, decision_engine_bot  # noqa: E402
from src.bots import mortgage_amortizer_bot as am  # noqa: E402

LIVE = "homeowner_requests"
LEAD = "00000001-0000-4000-8000-000000000000"
PER_RUN = ("years_elapsed", "computed_at", "validated_at", "checked_at", "decided_at", "reasoning", "run_id")


def on(day):
    """The amortizer's clock set to one day."""
    class Fixed(date):
        @classmethod
        def today(cls):
            return cls(day.year, day.month, day.day)
    return mock.patch.object(am, "date", Fixed)


def live_row(meta=None, raw=None):
    return {"id": LEAD, "county": "davidson", "mortgage_balance": None, "property_value": 500000,
            "owner_name_records": "Pat Example", "phone_metadata": copy.deepcopy(meta or {}), "raw_payload": copy.deepcopy(raw or {})}


ROD = {"rod_lookup": {"original_principal": "200000", "document_date": "2019-05-01"}}
CARD = {"pilot_review": {"economics": {"known_debt": [
    {"kind": "mortgage_original", "amount": 264000.0, "as_of": "2020-08-15", "loan_date": "2020-08-15",
     "source": {"label": "Shelby County Register of Deeds index, deed of trust instrument 20000001", "url": None}}]}}}


class AmortizerHistoryLines(unittest.TestCase):
    def lines(self, days, meta=None, raw=None):
        """One fresh run per day on a lead that holds no estimate yet, the
        way a row looked whenever the estimate had to be written again."""
        out = []
        for day in days:
            client = FakeClient(live=[live_row(meta, raw)])
            calls = []
            with on(day), mock.patch.object(am, "_supabase", lambda: client), \
                    mock.patch.object(am, "record_field", lambda *a, **k: calls.append((a[1:], k))):
                am.run()
            self.assertEqual(len(calls), 1, day)
            out.append(calls[0])
        return out

    def test_a_dated_loan_writes_the_same_line_on_two_days_of_one_month(self):
        # 2026-11-16 and 2026-11-28 are both 75 payments after 2020-08-15, so
        # the balance is one figure while the time elapsed differs every day.
        first, second = self.lines([date(2026, 11, 16), date(2026, 11, 28)], raw=CARD)
        self.assertEqual(first, second)
        args, kwargs = first
        self.assertEqual((args[1], args[3]), ("mortgage_balance", "amortized:recorded_deed_of_trust"))
        self.assertEqual(kwargs["metadata"], {"method": "recorded_dot+tn_avg_rate",
                                              "rate_pct": am.TN_AVG_30Y_RATES.get(2020, am.DEFAULT_RATE), "origination_year": 2020})

    def test_a_register_lookup_writes_the_same_line_all_year(self):
        first, second = self.lines([date(2026, 2, 3), date(2026, 12, 20)], meta=ROD)
        self.assertEqual(first, second)
        self.assertEqual(first[0][3], "amortized:ustitlesearch_rod")

    def test_a_balance_that_moved_is_a_new_value_with_the_same_metadata(self):
        first, later = self.lines([date(2026, 11, 16), date(2027, 6, 16)], raw=CARD)
        self.assertLess(later[0][2], first[0][2])
        self.assertEqual(first[1], later[1])

    def test_nothing_about_the_run_is_in_the_metadata(self):
        for meta, raw in ((ROD, None), (None, CARD)):
            line = self.lines([date(2026, 11, 16)], meta=meta, raw=raw)[0]
            self.assertFalse(set(line[1]["metadata"]) & set(PER_RUN))

    def test_metadata_holds_only_facts_of_the_loan(self):
        origination = {"method": "hmda", "rate_pct": 4.5, "origination_year": 2018, "loan_date": "2018-01-02", "confidence": 0.7}
        self.assertEqual(am.provenance_metadata(origination), {"method": "hmda", "rate_pct": 4.5, "origination_year": 2018})


class PromoterHistoryLines(unittest.TestCase):
    def test_a_line_type_looked_up_twice_is_one_line(self):
        first = auto_promoter_bot._line_type_metadata(
            {"line_type": "mobile", "carrier_name": "Invented Wireless", "valid": True, "checked_at": "2026-11-01T10:00:00+00:00"})
        second = auto_promoter_bot._line_type_metadata(
            {"line_type": "mobile", "carrier_name": "Invented Wireless", "valid": True, "checked_at": "2026-12-01T09:30:00+00:00"})
        self.assertEqual(first, second)
        self.assertEqual(first, {"carrier": "Invented Wireless", "promoted_via": "auto_promoter"})
        self.assertFalse(set(first) & set(PER_RUN))

    def test_the_other_promoter_lines_carry_no_per_run_value(self):
        # The balance and value lines are written inline with a fixed tag.
        text = Path(auto_promoter_bot.__file__).read_text(encoding="utf-8")
        self.assertEqual(text.count('metadata={"promoted_via": "auto_promoter"}'), 2)
        self.assertNotIn("validated_at", text.replace("twilio_validated_at_promote", ""))


class DecisionHistoryLines(unittest.TestCase):
    def decision(self, reasoning, score=40):
        return {"action": "PROMOTE_COLD", "priority_score": score, "reasoning": reasoning, "suggested_outreach": "none",
                "confidence": 0.9, "flags": []}

    def write(self, decision, source="rule_engine", fast=True):
        client = FakeClient(live=[live_row()])
        calls = []
        bot = decision_engine_bot.DecisionEngineBot()
        with mock.patch.object(decision_engine_bot, "record_field", lambda *a, **k: calls.append((a[1:], k))):
            if fast:
                bot._write_decision(client, LEAD, decision, source, table=LIVE, existing_meta={})
            else:
                bot._write_decision(client, LEAD, decision, source)
        self.assertEqual(len(calls), 1)
        # The reasoning is not lost: it stays on the lead.
        self.assertEqual(client.row(LEAD, LIVE)["phone_metadata"]["decision_engine"]["reasoning"], decision["reasoning"])
        return calls[0]

    def test_the_same_decision_reworded_is_the_same_line(self):
        for fast in (True, False):
            first = self.write(self.decision("trustee_sale_date 12d past"), fast=fast)
            second = self.write(self.decision("trustee_sale_date 13d past"), fast=fast)
            self.assertEqual(first, second)
            self.assertEqual(first[1]["metadata"], {"score": 40})
            self.assertEqual(first[0][1:], ("decision_engine_action", "PROMOTE_COLD", "rule_engine"))

    def test_a_model_decision_reworded_is_the_same_line(self):
        first = self.write(self.decision("Weak signal, no phone path."), source="llm_openai")
        second = self.write(self.decision("No phone path and a weak signal."), source="llm_openai")
        self.assertEqual(first, second)

    def test_a_changed_score_is_a_different_line(self):
        self.assertNotEqual(self.write(self.decision("x", 40))[1]["metadata"], self.write(self.decision("x", 45))[1]["metadata"])


class EveryCallSite(unittest.TestCase):
    """A new writer that puts a clock or a counter in metadata fails here."""

    def test_no_history_line_names_a_per_run_key(self):
        import re
        bots = Path(am.__file__).resolve().parent
        found = []
        for path in sorted(bots.glob("*.py")):
            text = path.read_text(encoding="utf-8")
            for call in re.finditer(r"record_fields?\(", text):
                block = text[call.start():call.start() + 900]
                block = block[:block.find("\n\n")] if "\n\n" in block else block
                meta = block[block.find("metadata="):] if "metadata=" in block else ""
                for key in PER_RUN + ("now(", "utcnow", "today("):
                    if key in meta:
                        found.append((path.name, key))
        self.assertEqual(found, [])


if __name__ == "__main__":
    unittest.main()
