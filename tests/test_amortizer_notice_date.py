"""A loan is aged from the date of the loan, never from the day a notice
quoting it was published; and the repair of balances built the old way.
Invented people, addresses, ids and amounts only. No network.

    python -m unittest tests.test_amortizer_notice_date -v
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
from src.bots import _source_access  # noqa: E402
from src.bots import amortizer_notice_date_repair as repair  # noqa: E402
from src.bots import mortgage_amortizer_bot as am  # noqa: E402
from src.bots._cre_review import review_row  # noqa: E402
from src.bots._pilot_review import debt, label_dates_the_loan, loan_date_of, source  # noqa: E402
from src.bots._preforeclosure_review import _loan_debt  # noqa: E402
from src.bots._pretrace_check import money_fields, money_text  # noqa: E402

STAGING, LIVE = "homeowner_requests_staging", "homeowner_requests"
TODAY = date(2026, 11, 22)
NOTICE_LABEL = "Trustee sale notice, invented_ledger"
REGISTER_LABEL = "Shelby County Register of Deeds index, deed of trust instrument 18000001"


def rid(n):
    return f"{n:08d}-0000-4000-8000-000000000000"


def old_entry(label, day, amount=400000.0):
    """An entry as it was stored before loan_date existed."""
    return {"kind": "mortgage_original", "amount": amount, "as_of": day, "source": {"label": label, "url": None, "date": day},
            "note": ""}


def card(*debts):
    return {"pilot_review": {"economics": {"known_debt": list(debts)}}}


def notice_row():
    """A commercial trustee sale whose notice prints the original principal."""
    return {
        "id": "row-notice", "bot_source": "invented_ledger", "distress_type": "PRE_FORECLOSURE", "county": "davidson",
        "property_address": "10 Example Ln, Nashville, TN 37027", "owner_name_records": "Jane Q Sample Revocable Trust",
        "full_name": "Jane Q Sample Revocable Trust", "property_value": 2045000,
        "property_value_source": "metro_nashville_parcels", "trustee_sale_date": "2026-12-01",
        "source_url": "https://example.test/notice/1",
        "phone_metadata": {"notice_tracking": {"last_seen_at": "2026-11-22T01:19:11+00:00"}},
        "raw_payload": {
            "property_lane": {"lane": "commercial", "grade": "B", "exclude_reason": None, "basis": "metro:MEDICAL OFFICE"},
            "publication_date": "2026-11-06",
            "extracted": {"original_principal": 400000},
            "body": ("NOTICE OF SUBSTITUTE TRUSTEES SALE\n\nOwner of Property: Jane Q. Sample Revocable Trust, "
                     "Jane Q. Sample, Trustee\n\nProperty ID: 170 00 0 006.00\n"),
            "structured": {"borrower": "Jane Q Sample Revocable Trust", "substitute_trustee": "Trustee Firm LLC",
                           "original_trustee": "John Doe"},
            "metro_parcel": {"parcel": "17000000600", "owner": "SAMPLE, JANE Q REVOCABLE TRUST, THE",
                             "owned_since": "2021-09-21", "total_appraisal": 2045000,
                             "land_use": "MEDICAL OFFICE (ONE OR TWO STORIES)"},
        },
    }


class WriterShapes(unittest.TestCase):
    """Every writer of a mortgage_original entry says what its date is."""

    def test_the_notice_writer_dates_the_entry_by_publication_and_gives_no_loan_date(self):
        with mock.patch.dict(_source_access.STOPPED, clear=True):
            reviewed, _ = review_row(notice_row(), today=TODAY)
        entry = reviewed["economics"]["known_debt"][0]
        self.assertEqual((entry["kind"], entry["amount"], entry["as_of"]), ("mortgage_original", 400000.0, "2026-11-06"))
        self.assertIn("loan_date", entry)
        self.assertIsNone(entry["loan_date"])
        self.assertIsNone(loan_date_of(entry))
        # So the amortizer has no recorded loan here and builds no balance.
        raw = {"pilot_review": reviewed}
        self.assertIsNone(am.recorded_loan(raw))
        self.assertFalse(am._defensible_source({}, raw))
        self.assertIsNone(am.build_estimate({}, raw, 2045000))

    def test_the_register_writer_gives_the_loan_date(self):
        entry = _loan_debt(280000, "2018-04-02", "18000001")[0]
        self.assertEqual((entry["as_of"], entry["loan_date"]), ("2018-04-02", "2018-04-02"))
        self.assertEqual(loan_date_of(entry), "2018-04-02")
        loan = am.recorded_loan(card(entry))
        self.assertEqual((loan["original_principal"], loan["loan_date"]), (280000.0, "2018-04-02"))

    def test_the_register_writer_without_a_date_is_not_aged(self):
        entry = _loan_debt(280000, None, "18000001")[0]
        self.assertIsNone(entry["loan_date"])
        self.assertIsNone(am.recorded_loan(card(entry)))

    def test_only_an_original_mortgage_carries_the_field(self):
        src = source("Invented County Trustee file", None, "2026-11-01")
        self.assertNotIn("loan_date", debt("delinquent_tax", 3000, "2026-11-01", src))
        self.assertEqual(debt("mortgage_original", 1, "2026-11-01", src, loan_date="2019-01-02")["loan_date"], "2019-01-02")

    def test_an_explicit_loan_date_wins_over_the_label_either_way(self):
        # A notice entry that does state the deed of trust date is usable...
        stated = {**old_entry(NOTICE_LABEL, "2026-11-06"), "loan_date": "2016-12-26"}
        self.assertEqual(loan_date_of(stated), "2016-12-26")
        # ...and a Register entry that says it has none is not read from as_of.
        self.assertIsNone(loan_date_of({**old_entry(REGISTER_LABEL, "2018-04-02"), "loan_date": None}))
        self.assertIsNone(loan_date_of({**old_entry(REGISTER_LABEL, "2018-04-02"), "loan_date": "soon"}))


class OldEntries(unittest.TestCase):
    """Entries stored before the field existed: only a Register label is trusted."""

    def test_register_labels_keep_their_date(self):
        for label in (REGISTER_LABEL, "Shelby County Register of Deeds index, deed of trust"):
            self.assertTrue(label_dates_the_loan(label))
            self.assertEqual(loan_date_of(old_entry(label, "2018-04-02")), "2018-04-02")

    def test_notice_and_unknown_labels_do_not(self):
        for label in (NOTICE_LABEL, "Notice of sale under deed of trust", "Reviewed card", "County file", "", None):
            self.assertFalse(label_dates_the_loan(label), label)
            self.assertIsNone(loan_date_of(old_entry(label, "2026-11-06")), label)

    def test_other_kinds_and_bad_shapes_have_no_loan_date(self):
        self.assertIsNone(loan_date_of({**old_entry(REGISTER_LABEL, "2018-04-02"), "kind": "lien"}))
        self.assertIsNone(loan_date_of(old_entry(REGISTER_LABEL, "not dated")))
        self.assertIsNone(loan_date_of({"kind": "mortgage_original", "as_of": "2018-04-02", "source": "text"}))
        self.assertIsNone(loan_date_of("x"))

    def test_the_amortizer_skips_a_notice_entry_and_still_reads_a_register_one(self):
        notice, register = old_entry(NOTICE_LABEL, "2026-11-06"), old_entry(REGISTER_LABEL, "2018-04-02", 300000.0)
        self.assertIsNone(am.recorded_loan(card(notice)))
        self.assertIsNone(am.build_estimate({}, card(notice), 900000))
        # The later notice date no longer outranks the real loan.
        loan = am.recorded_loan(card(notice, register))
        self.assertEqual((loan["original_principal"], loan["loan_date"], loan["recorded_loans_on_card"]), (300000.0, "2018-04-02", 1))
        origination, record, balance = am.build_estimate({}, card(register), 900000)
        self.assertEqual((origination["source"], record["loan_date"]), ("recorded_deed_of_trust", "2018-04-02"))
        self.assertLess(balance, 300000.0 * 0.95)

    def test_a_notice_with_its_own_trust_date_still_amortizes_from_that_year(self):
        pm = {"mortgage_signal": {"source": "nashville_ledger_extracted", "amount": 400000}}
        raw = {**card(old_entry(NOTICE_LABEL, "2026-11-06")), "structured": {"trust_date": "12/26/2016"}}
        origination, record, _ = am.build_estimate(pm, raw, None)
        self.assertEqual((origination["source"], record["origination_year"]), ("nashville_ledger_extracted", 2016))

    def test_the_pretrace_line_does_not_call_a_publication_date_recorded(self):
        def text(entry):
            fields = money_fields({"economics": {"known_debt": [entry]}}, {"raw_payload": {}}, {})
            return money_text(fields)["recorded_debt"]
        self.assertIn("recorded date unknown", text(old_entry(NOTICE_LABEL, "2026-11-06")))
        self.assertIn("recorded 2018-04-02", text(old_entry(REGISTER_LABEL, "2018-04-02")))


# ---- The repair -------------------------------------------------------------

def wrong_estimate(balance=399100.0, **over):
    """What the amortizer stored when it aged a loan from a notice date."""
    record = {"original_principal": 400000.0, "rate_pct": 6.5, "term_years": 30, "origination_year": 2026,
              "years_elapsed": 0.04, "current_balance": balance, "equity_estimate": 500000.0, "method": "recorded_dot+tn_avg_rate",
              "source": "recorded_deed_of_trust", "confidence": 0.8, "computed_at": "2026-11-20T10:00:00+00:00",
              "loan_date": "2026-11-06", "source_label": NOTICE_LABEL, "source_url": None, "recorded_loans_on_card": 1,
              "is_estimate": True}
    record.update(over)
    return record


def lead(n, estimate=None, balance=None, meta=None, raw=None, value=900000):
    pm = {"other_bot": {"keep": "me"}, **(meta or {})}
    if estimate is not None:
        pm["mortgage_balance_amortized"] = estimate
    return {"id": rid(n), "staging_status": "pending", "mortgage_balance": balance, "property_value": value,
            "phone_metadata": pm, "raw_payload": raw if raw is not None else card(old_entry(NOTICE_LABEL, "2026-11-06"))}


VENDOR = {"realestateapi_property": {"outcome": "hit", "vendor_estimated_value": 900000, "loans": [
    {"instrument": "19000002", "amount": 350000, "recorded": "2019-03-04", "position": "First"}]}}
HMDA = {"mortgage_signal": {"source": "hmda_match", "amount": 380000, "match_year": 2017, "year_anchored": True}}


def rows():
    """1 affected, no other loan. 2 affected, a vendor loan on file. 3 affected,
    only a statistical match. 4 affected, balance since replaced by another
    writer. 5 to 9 are other sources and must not move."""
    return [
        lead(1, wrong_estimate(), 399100),
        lead(2, wrong_estimate(), 399100, meta=VENDOR),
        lead(3, wrong_estimate(), 399100, meta=HMDA),
        lead(4, wrong_estimate(), 250000),
        lead(5, wrong_estimate(250000.0, loan_date="2018-04-02", source_label=REGISTER_LABEL), 250000,
             raw=card(old_entry(REGISTER_LABEL, "2018-04-02"))),
        lead(6, wrong_estimate(300000.0, method="vendor_recorded_dot+tn_avg_rate", loan_date="2019-03-04",
                               source_label="RealEstateAPI property record: deed of trust 19000002, recorded 2019-03-04"), 300000),
        lead(7, {"source": "ustitlesearch_rod", "method": "rod+tn_avg_rate", "current_balance": 200000.0,
                 "computed_at": "2026-11-20T10:00:00+00:00"}, 200000),
        lead(8, {"source": "hmda_match", "method": "hmda", "current_balance": 210000.0,
                 "computed_at": "2026-11-20T10:00:00+00:00"}, 210000),
        lead(9, None, 123456),
    ]


def snapshot(client, table=STAGING):
    return copy.deepcopy(client.tables[table])


class Identify(unittest.TestCase):
    def test_only_a_card_built_estimate_with_a_notice_label_is_affected(self):
        self.assertTrue(repair.aged_from_notice(wrong_estimate()))
        self.assertTrue(repair.aged_from_notice(wrong_estimate(source_label="Notice of sale under deed of trust")))
        self.assertFalse(repair.aged_from_notice(wrong_estimate(source_label=REGISTER_LABEL)))
        self.assertFalse(repair.aged_from_notice(wrong_estimate(method="vendor_recorded_dot+recorded_rate")))
        self.assertFalse(repair.aged_from_notice(wrong_estimate(source="ustitlesearch_rod")))
        self.assertFalse(repair.aged_from_notice(wrong_estimate(source="hmda_match")))
        for bad in (None, {}, "x", []):
            self.assertFalse(repair.aged_from_notice(bad))

    def test_plans(self):
        plans = {n: repair.plan_row(r, "now") for n, r in enumerate(rows(), 1)}
        self.assertEqual([n for n, p in plans.items() if p], [1, 2, 3, 4])
        self.assertEqual((plans[1]["action"], plans[1]["balance"], plans[1]["column_is_ours"]), ("clear", None, True))
        self.assertEqual((plans[2]["action"], plans[2]["estimate"]["method"]), ("recompute", "vendor_recorded_dot+tn_avg_rate"))
        self.assertLess(plans[2]["balance"], 350000)
        # A statistical match may hold the estimate but never the column.
        self.assertEqual((plans[3]["action"], plans[3]["estimate"]["source"], plans[3]["balance"]), ("recompute", "hmda_match", None))
        self.assertFalse(plans[4]["column_is_ours"])


class DryRun(unittest.TestCase):
    def test_counts_only_and_nothing_written(self):
        client = FakeClient(rows(), [lead(1, wrong_estimate(), 399100)])
        before = snapshot(client), snapshot(client, LIVE)
        result = repair.run(client=client)
        self.assertEqual((snapshot(client), snapshot(client, LIVE)), before)
        self.assertEqual((client.updates, client.rpcs, client.inserts), ([], [], []))
        staging = result["tables"][STAGING]
        self.assertEqual((staging["scanned"], staging["affected"], staging["clear"], staging["recompute"]), (9, 4, 2, 2))
        self.assertEqual((staging["column_changes"], staging["column_left"], staging["complete"]), (3, 1, True))
        self.assertEqual(result["tables"][LIVE]["affected"], 1)
        self.assertFalse(result["write"])
        # Counts only: no id, name, address or amount in what is printed.
        self.assertNotIn("0000-4000", repr(result))

    def test_reads_are_small_and_keyed(self):
        client = FakeClient(rows())
        repair.run(client=client, tables=(STAGING,))
        heavy = [r for r in client.reads if "raw_payload" in r["select"].split(",")]
        # The whole row is read only for estimates the probe flagged.
        self.assertEqual(sorted(i for r in heavy for i in r["ids"]), [rid(n) for n in (1, 2, 3, 4)])
        for r in client.reads:
            self.assertLessEqual(len(r["ids"]), 1000)
            for f in r["filters"]:
                self.assertIn(f[0], ("gt", "in"))
                self.assertEqual(f[1], "id")
                self.assertLessEqual(len(f[2]) if f[0] == "in" else 1, 100)


class Write(unittest.TestCase):
    def setUp(self):
        self.client = FakeClient(rows())
        self.before = {r["id"]: r for r in snapshot(self.client)}
        self.result = repair.run(write=True, client=self.client, tables=(STAGING,))

    def row(self, n):
        return self.client.row(rid(n))

    def test_counts(self):
        t = self.result["tables"][STAGING]
        self.assertEqual((t["affected"], t["written"], t.get("skipped_changed_since_read", 0)), (4, 4, 0))

    def test_no_dated_loan_clears_the_estimate_and_the_balance(self):
        row = self.row(1)
        self.assertNotIn("mortgage_balance_amortized", row["phone_metadata"])
        self.assertIsNone(row["mortgage_balance"])
        note = row["phone_metadata"]["mortgage_balance_amortized_repair"]
        self.assertEqual((note["action"], note["reason"], note["previous_balance"], note["previous_dated"]),
                         ("cleared", "aged_from_notice_publication_date", 399100.0, "2026-11-06"))
        # The original amount stays on the card, and other keys are untouched.
        self.assertEqual(row["raw_payload"], self.before[rid(1)]["raw_payload"])
        self.assertEqual(row["phone_metadata"]["other_bot"], {"keep": "me"})

    def test_another_dated_loan_replaces_it_through_the_amortizer(self):
        row = self.row(2)
        expected = am.build_estimate(self.before[rid(2)]["phone_metadata"], self.before[rid(2)]["raw_payload"], 900000)
        stored = row["phone_metadata"]["mortgage_balance_amortized"]
        self.assertEqual({k: v for k, v in stored.items() if k != "computed_at"},
                         {k: v for k, v in expected[1].items() if k != "computed_at"})
        self.assertEqual(row["mortgage_balance"], int(round(expected[2])))
        self.assertEqual(stored["loan_date"], "2019-03-04")

    def test_a_statistical_match_never_fills_the_balance(self):
        row = self.row(3)
        self.assertEqual(row["phone_metadata"]["mortgage_balance_amortized"]["source"], "hmda_match")
        self.assertIsNone(row["mortgage_balance"])

    def test_a_balance_from_another_writer_is_left(self):
        row = self.row(4)
        self.assertEqual(row["mortgage_balance"], 250000)
        self.assertNotIn("mortgage_balance_amortized", row["phone_metadata"])
        update = next(u for u in self.client.updates if u["ids"] == [rid(4)])
        self.assertNotIn("mortgage_balance", update["patch"])

    def test_other_sources_are_never_touched(self):
        for n in (5, 6, 7, 8, 9):
            self.assertEqual(self.row(n), self.before[rid(n)], n)
        self.assertEqual(self.client.written_ids(), [rid(n) for n in (1, 2, 3, 4)])

    def test_every_write_is_conditional(self):
        for u in self.client.updates:
            filters = {(f[0], f[1]): f[2] for f in u["filters"]}
            self.assertEqual(filters[("eq", "phone_metadata->mortgage_balance_amortized->>computed_at")], "2026-11-20T10:00:00+00:00")
            self.assertEqual(filters[("eq", "phone_metadata->mortgage_balance_amortized->>source")], "recorded_deed_of_trust")
            self.assertEqual(("eq", "mortgage_balance") in filters, "mortgage_balance" in u["patch"])

    def test_a_second_run_plans_nothing(self):
        self.client.updates.clear()
        again = repair.run(write=True, client=self.client, tables=(STAGING,))
        self.assertEqual(again["tables"][STAGING].get("affected", 0), 0)
        self.assertEqual(self.client.updates, [])


class _Racing(FakeClient):
    """Another job rewrites row 1 after the scan read it and before the write."""

    def __init__(self, *args, change):
        super().__init__(*args)
        self.change, self.full_reads = change, 0

    def table(self, name):
        query = super().table(name)
        execute = query.execute

        def racing_execute():
            if query.patch is None and query.select_text and "raw_payload" in query.select_text.split(","):
                result = execute()
                self.change(self.row(rid(1)))
                return result
            return execute()
        query.execute = racing_execute
        return query


class Guards(unittest.TestCase):
    def run_racing(self, change):
        client = _Racing([lead(1, wrong_estimate(), 399100)], change=change)
        result = repair.run(write=True, client=client, tables=(STAGING,))
        return client, result["tables"][STAGING]

    def test_a_newer_estimate_is_not_overwritten(self):
        newer = wrong_estimate(180000.0, loan_date="2018-04-02", source_label=REGISTER_LABEL, computed_at="2026-11-22T09:00:00+00:00")

        def change(row):
            row["phone_metadata"]["mortgage_balance_amortized"] = newer
            row["mortgage_balance"] = 180000
        client, counts = self.run_racing(change)
        self.assertEqual((counts.get("written", 0), counts["skipped_changed_since_read"]), (0, 1))
        self.assertEqual(client.row(rid(1))["mortgage_balance"], 180000)
        self.assertEqual(client.row(rid(1))["phone_metadata"]["mortgage_balance_amortized"], newer)

    def test_a_balance_changed_meanwhile_is_not_overwritten(self):
        client, counts = self.run_racing(lambda row: row.update(mortgage_balance=222222))
        self.assertEqual((counts.get("written", 0), counts["skipped_changed_since_read"]), (0, 1))
        self.assertEqual(client.row(rid(1))["mortgage_balance"], 222222)
        self.assertIn("mortgage_balance_amortized", client.row(rid(1))["phone_metadata"])

    def test_another_bots_key_written_meanwhile_is_carried(self):
        client, counts = self.run_racing(lambda row: row["phone_metadata"].update(late_bot={"new": 1}))
        self.assertEqual(counts["written"], 1)
        self.assertEqual(client.row(rid(1))["phone_metadata"]["late_bot"], {"new": 1})

    def test_the_database_refuses_the_write_when_the_filters_no_longer_match(self):
        # The last line of defence: the filters on the update itself.
        client = FakeClient([lead(1, wrong_estimate(), 399100)])
        plan = repair.plan_row(client.row(rid(1)), "now")
        real = repair.full_rows

        def stale_then_changed(c, table, columns, ids):
            out = real(c, table, columns, ids)
            c.row(rid(1))["mortgage_balance"] = 5
            return out
        with mock.patch.object(repair, "full_rows", stale_then_changed):
            self.assertFalse(repair.apply_plan(client, STAGING, plan))
        self.assertEqual(client.row(rid(1))["mortgage_balance"], 5)
        self.assertIn("mortgage_balance_amortized", client.row(rid(1))["phone_metadata"])


class Bounded(unittest.TestCase):
    def test_the_write_limit_stops_the_run_and_the_next_run_finishes(self):
        client = FakeClient(rows())
        first = repair.run(write=True, client=client, tables=(STAGING, LIVE), max_writes=2)["tables"]
        self.assertEqual((first[STAGING]["written"], first[STAGING]["not_written_limit_reached"]), (2, 2))
        self.assertFalse(first[STAGING]["complete"])
        self.assertEqual(first[STAGING]["next"], {"table": STAGING, "after": None})
        self.assertNotIn(LIVE, first)                      # one window at a time
        second = repair.run(write=True, client=client, tables=(STAGING,), after=first[STAGING]["next"]["after"])["tables"]
        self.assertEqual((second[STAGING]["written"], second[STAGING]["complete"]), (2, True))
        self.assertEqual(repair.run(client=client, tables=(STAGING,))["tables"][STAGING].get("affected", 0), 0)

    def test_the_scan_limit_gives_a_cursor_to_resume_from(self):
        many = [lead(n, wrong_estimate() if n % 50 == 0 else None, 399100 if n % 50 == 0 else None) for n in range(1, 251)]
        client = FakeClient(many)
        first = repair.run(client=client, tables=(STAGING,), max_scan=200)["tables"][STAGING]
        self.assertEqual((first["scanned"], first["affected"], first["complete"]), (200, 4, False))
        self.assertEqual(first["next"], {"table": STAGING, "after": rid(200)})
        rest = repair.run(client=client, tables=(STAGING,), after=rid(200))["tables"][STAGING]
        self.assertEqual((rest["scanned"], rest["affected"], rest["complete"], rest["next"]), (50, 1, True, None))

    def test_no_client_is_reported_not_raised(self):
        with mock.patch.object(repair, "_supabase", lambda: None):
            self.assertEqual(repair.run(), {"status": "no_supabase"})


class LiveHistory(unittest.TestCase):
    def test_the_live_table_gets_one_history_line_and_staging_none(self):
        calls = []
        client = FakeClient([lead(1, wrong_estimate(), 399100)],
                            [lead(1, wrong_estimate(), 399100), lead(2, wrong_estimate(), 399100, meta=VENDOR),
                             lead(4, wrong_estimate(), 250000)])
        with mock.patch.object(repair, "record_field", lambda *a, **k: calls.append((a[1:], k))):
            repair.run(write=True, client=client)
        by_lead = {a[0]: (a, k) for a, k in calls}
        # Row 4's balance was not ours, so nothing is said about it.
        self.assertEqual(sorted(by_lead), [rid(1), rid(2)])
        withdrawn, kept = by_lead[rid(1)], by_lead[rid(2)]
        self.assertEqual(withdrawn[0][1:], ("mortgage_balance", None, "amortized:recorded_deed_of_trust"))
        self.assertEqual(withdrawn[1]["metadata"], {"withdrawn": "aged_from_notice_publication_date"})
        self.assertEqual(kept[0][1:], ("mortgage_balance", client.row(rid(2), LIVE)["mortgage_balance"], "amortized:recorded_deed_of_trust"))
        self.assertEqual(sorted(kept[1]["metadata"]), ["method", "origination_year", "rate_pct"])


if __name__ == "__main__":
    unittest.main()
