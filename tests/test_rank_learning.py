"""Ranking that learns, in shadow: tiers, verdicts, the shadow list, the weekly step.

Every person, address, parcel and id in here is invented.
"""

import contextlib
import io
import json
import os
import unittest
from datetime import date, datetime, timedelta, timezone
from unittest.mock import patch

os.environ["NEXT_PUBLIC_SUPABASE_URL"] = ""
os.environ["SUPABASE_SERVICE_ROLE_KEY"] = ""

from src.bots import _rank_learning as rl, _run_new, rank_learning_bot as bot  # noqa: E402
from tests._fake_supabase import FakeClient, Query  # noqa: E402

TODAY = date(2027, 6, 14)                                   # a Monday
NOW = datetime(2027, 6, 14, 15, 0, tzinfo=timezone.utc)     # 10 am Central
OLD = TODAY - timedelta(days=150)                           # a sale whose window has closed
NEAR, FAR = "Foreclosure, sale within 14 days", "Foreclosure"
# Planted in every column the report must never repeat.
MARKERS = ("Zebulon Quarrystone", "4471 Marrowgate", "PARCEL-ZX-0099", "idmark-", "Thistlewick Lending", "GRANTEEMARK")


def lead(key, good, **over):
    """A finished, rated lead: sold to a third party (good) or back to the lender."""
    ranked_on = OLD - timedelta(days=30)
    row = {"key": key, "bot_source": "court_notices", "county": "Davidson", "first_ranked_on": ranked_on.isoformat(),
           "first_sale_date": OLD.isoformat(), "sale_date": OLD.isoformat(), "moved_count": 0,
           "result": "sold_third_party" if good else "sold_lender", "open": False, "buyer_kind": None,
           "has_reader": True, "events": [], "review": "pending", "rejection_reason": None, "contact": False,
           "ranked": {"property_value": 250000, "fit_label": FAR, "distress_type": "TRUSTEE_NOTICE", "sale_date": OLD.isoformat()},
           "now": {"has_recorded_loan": True, "value_source": "assessor"}}
    row.update(over)
    return row


def group(prefix, n, good, **over):
    return [lead(f"{prefix}{i}", i < good, **over) for i in range(n)]


def with_fit(label):
    return {"ranked": {"property_value": 250000, "fit_label": label, "distress_type": "TRUSTEE_NOTICE", "sale_date": OLD.isoformat()}}


class IntervalTests(unittest.TestCase):
    def test_wilson_known_values(self):
        low, high = rl.wilson(5, 10)
        self.assertAlmostEqual(low, 0.2366, places=3)
        self.assertAlmostEqual(high, 0.7634, places=3)
        self.assertEqual(rl.wilson(0, 0), (0.0, 1.0))
        self.assertEqual(rl.wilson(0, 20)[0], 0.0)
        self.assertLess(rl.wilson(20, 20)[0], 1.0)           # never certain on a small group

    def test_how_many_leads_a_real_gap_needs(self):
        # The figures quoted to the operator: a 40 point gap shows at 25 a
        # group, a 20 point gap needs about 100 a group.
        self.assertEqual(rl.verdict({"a": [5, 25], "b": [15, 25], "c": [5, 10]})["verdict"], rl.PREDICTS)
        self.assertEqual(rl.verdict({"a": [30, 100], "b": [50, 100]})["verdict"], rl.PREDICTS)
        self.assertEqual(rl.verdict({"a": [15, 50], "b": [25, 50]})["verdict"], rl.TOO_FEW)


class VerdictTests(unittest.TestCase):
    def _signal(self, leads, name="fit_label"):
        return rl.analyze(leads, TODAY)["signals"][name]

    def test_a_signal_that_truly_predicts(self):
        s = self._signal(group("a", 40, 32, **with_fit(FAR)) + group("b", 40, 6, **with_fit(NEAR)))
        self.assertEqual((s["verdict"], s["best"], s["worst"]), (rl.PREDICTS, FAR.lower(), NEAR.lower()))
        self.assertEqual(s["groups"][FAR.lower()][:2], [32, 40])

    def test_a_signal_that_truly_does_not(self):
        s = self._signal(group("a", 60, 30, **with_fit(FAR)) + group("b", 60, 31, **with_fit(NEAR)))
        self.assertEqual(s["verdict"], rl.FLAT)

    def test_tiny_samples_say_too_few_however_lopsided(self):
        s = self._signal(group("a", 6, 6, **with_fit(FAR)) + group("b", 6, 0, **with_fit(NEAR)))
        self.assertEqual(s["verdict"], rl.TOO_FEW)
        notes = rl.analyze(group("a", 6, 6, **with_fit(FAR)) + group("b", 6, 0, **with_fit(NEAR)), TODAY)
        self.assertFalse(notes["enough"])
        self.assertTrue(notes["headline"].startswith("Not enough data yet"))
        self.assertEqual(notes["suggest"], [])

    def test_one_big_group_and_one_small_is_too_few(self):
        s = self._signal(group("a", 80, 60, **with_fit(FAR)) + group("b", 19, 0, **with_fit(NEAR)))
        self.assertEqual(s["verdict"], rl.TOO_FEW)

    def test_an_overlap_on_modest_groups_is_not_called_flat(self):
        s = self._signal(group("a", 30, 15, **with_fit(FAR)) + group("b", 30, 18, **with_fit(NEAR)))
        self.assertEqual(s["verdict"], rl.TOO_FEW)

    def test_rank_and_score_are_not_signals(self):
        self.assertFalse({"rank", "best_rank", "score"} & set(rl.SIGNALS))
        s = rl.analyze(group("a", 40, 32, best_rank=1, score=9) + group("b", 40, 6, best_rank=900, score=1), TODAY)
        self.assertEqual(set(s["signals"]), set(rl.SIGNALS))

    def test_signals_read_after_ranking_are_marked_and_never_nudge(self):
        leads = (group("a", 40, 32, now={"has_recorded_loan": True, "value_source": "assessor"})
                 + group("b", 40, 6, now={"has_recorded_loan": False, "value_source": "assessor"}))
        notes = rl.analyze(leads, TODAY)
        loan = notes["signals"]["has_recorded_loan"]
        self.assertEqual(loan["verdict"], rl.PREDICTS)
        self.assertIn("leaks", loan["basis"])
        self.assertEqual(notes["suggest"], [])


class TierTests(unittest.TestCase):
    def test_each_tier(self):
        after = (OLD - timedelta(days=20)).isoformat()
        before = (OLD - timedelta(days=31)).isoformat()
        cases = {
            "good_sold": lead("a", True),
            "bad_lender": lead("b", False),
            "good_contact": lead("c", False, contact=True),
            "bad_rejected": lead("d", True, review="rejected", rejection_reason="not a real lead"),
            "bad_past_when_ranked": lead("e", True, first_sale_date=(OLD - timedelta(days=40)).isoformat()),
            "good_owner_acted": lead("f", True, result="unknown",
                                     events=[{"kind": "postponed", "old_date": None, "new_date": None, "seen_on": after}]),
        }
        for tier, row in cases.items():
            self.assertEqual(rl.classify(row, TODAY), tier, tier)
        for kind in ("cancelled", "postponed"):
            row = lead("g", True, result="unknown", events=[{"kind": kind, "seen_on": after}])
            self.assertEqual(rl.classify(row, TODAY), "good_owner_acted", kind)
        moved = lead("h", True, result="unknown", events=[{"kind": "moved", "old_date": "2026-12-01", "new_date": OLD.isoformat(), "seen_on": after}])
        self.assertEqual(rl.classify(moved, TODAY), "good_owner_acted")
        self.assertEqual(rl.classify(lead("i", True, result="unknown", moved_count=2), TODAY), "good_owner_acted")
        # A lender deed beats an earlier postponement: the house still went back.
        self.assertEqual(rl.classify(lead("j", False, moved_count=1), TODAY), "bad_lender")
        self.assertEqual(rl.classify(lead("k", True, result="ownership_changed", buyer_kind="third_party"), TODAY), "good_sold")
        self.assertEqual(rl.classify(lead("l", True, result="ownership_changed", buyer_kind="lender"), TODAY), "bad_lender")

    def test_ambiguous_endings_are_left_out_not_guessed(self):
        early = (OLD - timedelta(days=31)).isoformat()      # the day before the list: could be either side
        for row in (lead("a", True, result="unknown"),                                   # no deed found
                    lead("b", True, result="sold_buyer_unclear"),
                    lead("c", True, result="ownership_changed", buyer_kind="unclear"),
                    lead("d", True, result="unknown", events=[{"kind": "not_listed", "seen_on": OLD.isoformat()}]),
                    lead("e", True, result="unknown", events=[{"kind": "cancelled", "seen_on": early}]),
                    lead("f", True, result="unknown", events=[{"kind": "moved", "old_date": "2027-01-20", "new_date": "2027-01-10", "seen_on": OLD.isoformat()}]),
                    lead("g", True, result="unknown", review="promoted")):
            self.assertEqual(rl.classify(row, TODAY), "no_recorded_outcome", row["key"])
        for reason in ("republication_of:idmark-1", "Sale passed", "Listing no longer current"):
            row = lead("h", True, result="unknown", review="rejected", rejection_reason=reason)
            self.assertEqual(rl.classify(row, TODAY), "no_recorded_outcome", reason)
        notes = rl.analyze([lead("a", True, result="unknown")], TODAY)
        self.assertEqual((notes["cohort"]["rated"], notes["tiers"]), (0, {"no_recorded_outcome": 1}))

    def test_a_sale_still_ahead_has_no_outcome_yet(self):
        ahead = (TODAY + timedelta(days=9)).isoformat()
        rows = [
            lead("a", True, sale_date=ahead, first_sale_date=ahead, result="pending", open=True),
            lead("b", True, sale_date=TODAY.isoformat(), result="pending", open=True),      # today is not over
            # Postponed to a date still ahead: the old date passed long ago, the sale did not.
            lead("c", True, result="unknown", events=[{"kind": "postponed", "old_date": OLD.isoformat(), "new_date": ahead,
                                                        "seen_on": OLD.isoformat()}]),
            # Even a logged contact or a rejection waits for the sale.
            lead("d", True, sale_date=ahead, contact=True, open=True),
            lead("e", True, sale_date=ahead, review="rejected", open=True),
        ]
        for row in rows:
            self.assertEqual(rl.classify(row, TODAY), "sale_ahead", row["key"])
        notes = rl.analyze(rows, TODAY)
        self.assertEqual((notes["cohort"]["rated"], notes["tiers"]), (0, {"sale_ahead": 5}))

    def test_a_held_sale_is_not_rated_until_its_window_closes(self):
        recent = (TODAY - timedelta(days=40)).isoformat()
        edge = (TODAY - timedelta(days=rl.RESULT_DAYS)).isoformat()
        rows = [lead("a", False, sale_date=recent),                         # a deed already, still waits
                lead("b", True, sale_date=recent, result="unknown", open=True),
                lead("c", False, sale_date=edge),                           # day 120 itself
                lead("d", True, result="unknown", open=True)]               # old, but the tracker has a check left
        for row in rows:
            self.assertEqual(rl.classify(row, TODAY), "window_open", row["key"])
        notes = rl.analyze(rows, TODAY)
        self.assertEqual(notes["cohort"]["rated"], 0)
        self.assertEqual(notes["early_not_used"], {"sold_lender": 2, "still_being_checked": 2})
        self.assertEqual(rl.classify(lead("e", False, sale_date=(TODAY - timedelta(days=rl.RESULT_DAYS + 1)).isoformat()), TODAY), "bad_lender")

    def test_a_lead_counts_once(self):
        first = lead("same", True, first_ranked_on="2026-12-01", **with_fit(NEAR))
        again = [lead("same", True, first_ranked_on=f"2026-12-{d:02d}", **with_fit(FAR)) for d in range(2, 20)]
        notes = rl.analyze(again[:9] + [first] + again[9:], TODAY)
        self.assertEqual((notes["cohort"]["tracked"], notes["cohort"]["rated"], notes["cohort"]["repeats_dropped"]), (1, 1, 18))
        self.assertEqual(notes["tiers"], {"good_sold": 1})
        # The parts stored on the first ranked day are the ones used.
        self.assertEqual(list(notes["signals"]["fit_label"]["groups"]), [NEAR.lower()])

    def test_counties_that_cannot_record_a_lender_result_are_left_out_of_rates(self):
        notes = rl.analyze(group("a", 30, 30, has_reader=False) + group("b", 5, 2), TODAY)
        self.assertEqual(notes["cohort"]["rated"], 5)
        self.assertTrue(any(n.startswith("30 leads in counties with no county record reader") for n in notes["not_judged"]))

    def test_group_names_cannot_carry_free_text(self):
        row = lead("a", True, county="4471 Marrowgate Rd", bot_source="Zebulon Quarrystone!",
                   ranked={"fit_label": "PARCEL-ZX-0099 / x", "distress_type": "12 Main", "property_value": "junk", "sale_date": "soon"},
                   now={"value_source": "see 4471 Marrowgate", "has_recorded_loan": None})
        groups = rl.lead_buckets(row)
        self.assertEqual(groups, {"fit_label": "other", "property_value": None, "days_to_sale": None, "distress_type": "other",
                                  "source": "other", "county": "other", "has_recorded_loan": None, "value_source": "other"})
        self.assertEqual(rl.row_buckets({"county": "Davidson County"}, None)["county"], "davidson")


class ShadowTests(unittest.TestCase):
    def _list(self):
        # Ranks 1-20 are near sales with the higher scores; 21-40 are far ones just behind.
        rows = [{"rank": i, "score": 2000 - i, "fit_label": NEAR, "bot_source": "court_notices", "county": "davidson",
                 "distress_type": "TRUSTEE_NOTICE", "property_value": 250000, "sale_date": "2027-06-20"} for i in range(1, 21)]
        rows += [{"rank": i, "score": 2000 - i, "fit_label": FAR, "bot_source": "court_notices", "county": "davidson",
                  "distress_type": "TRUSTEE_NOTICE", "property_value": 250000, "sale_date": "2027-08-20"} for i in range(21, 41)]
        return rows

    def test_nothing_predicts_means_nothing_moves(self):
        out = rl.shadow(self._list(), [], "2027-06-14")
        self.assertEqual((out["changed"], out["largest_move"]), (0, 0))
        notes = rl.analyze(group("a", 5, 3), TODAY)
        self.assertIn("0 of the top 25 would change", rl.render({**notes, "shadow": rl.shadow([], [], None)}))

    def test_a_predicting_signal_moves_the_top_25_by_a_capped_step(self):
        notes = rl.analyze(group("a", 40, 32, **with_fit(FAR)) + group("b", 40, 6, **with_fit(NEAR)), TODAY)
        self.assertEqual(notes["suggest"], [
            {"signal": "fit_label", "group": FAR.lower(), "direction": "up", "step": rl.STEP},
            {"signal": "fit_label", "group": NEAR.lower(), "direction": "down", "step": rl.STEP}])
        rows = self._list()
        out = rl.shadow(rows, notes["suggest"], "2027-06-14")
        # Far sales (x1.1) now outscore near ones (x0.9): the two blocks swap.
        self.assertEqual((out["changed"], out["largest_move"], out["from_rank"], out["to_rank"]), (25, 20, 21, 1))
        self.assertEqual(out["list_size"], 40)
        for row in rows:
            self.assertLessEqual(abs(rl.multiplier(row, notes["suggest"], "2027-06-14") - 1), rl.STEP + 1e-9)
        text = rl.render({**notes, "shadow": out})
        self.assertTrue(text.startswith("Enough data for"))
        self.assertIn("25 of the top 25 positions would change; largest move is rank 21 to rank 1", text)
        self.assertIn("20261124000100_tenant_duplicate_notice_research.sql", text)
        self.assertIn("line 187", text)

    def test_days_to_sale_is_not_counted_on_top_of_fit(self):
        near = {"ranked": {"property_value": 250000, "fit_label": NEAR, "sale_date": (OLD - timedelta(days=25)).isoformat()},
                "sale_date": OLD.isoformat()}
        notes = rl.analyze(group("a", 40, 32, **with_fit(FAR)) + group("b", 40, 6, **near), TODAY)
        self.assertEqual(notes["signals"]["days_to_sale"]["verdict"], rl.PREDICTS)
        self.assertEqual({s["signal"] for s in notes["suggest"]}, {"fit_label"})

    def test_several_signals_together_stay_inside_the_swing(self):
        suggest = [{"signal": s, "group": g, "direction": "up", "step": rl.STEP}
                   for s, g in (("fit_label", FAR.lower()), ("source", "court_notices"), ("county", "davidson"),
                                ("distress_type", "trustee_notice"), ("property_value", "$150k to $300k"))]
        self.assertEqual(rl.multiplier(self._list()[-1], suggest, "2027-06-14"), 1 + rl.MAX_SWING)


class _WriteGuard(Query):
    """Any write outside the health table fails the test."""

    def _refuse(self, *a, **k):
        if self.table != "bot_run_health":
            raise AssertionError(f"wrote to {self.table}")

    def insert(self, rows, **k):
        self._refuse()
        return super().insert(rows, **k)

    def upsert(self, rows, **k):
        raise AssertionError(f"upsert to {self.table}")

    def update(self, patch_):
        raise AssertionError(f"update to {self.table}")

    def delete(self):
        raise AssertionError(f"delete from {self.table}")


class _Client(FakeClient):
    def table(self, name):
        return _WriteGuard(self, name)

    def rpc(self, name, args):
        raise AssertionError(f"rpc {name}")


class BotTests(unittest.TestCase):
    def _client(self):
        """80 finished Davidson leads: 40 ranked far from the sale (32 sold to a
        third party), 40 ranked close (34 back to the lender). Plus one sale
        still ahead, one Knox lead (no reader) and a latest list of 40."""
        results, staging, history = [], [], []
        ranked_on = (OLD - timedelta(days=30)).isoformat()
        for i in range(80):
            far = i < 40
            good = i < 32 if far else i >= 74
            sid = f"idmark-{i:03d}"
            sale = OLD if far else OLD - timedelta(days=20)
            results.append({"staging_id": sid, "bot_source": "court_notices", "county": "Davidson", "first_sale_date": sale.isoformat(),
                            "sale_date": sale.isoformat(), "moved_count": 0, "first_ranked_on": ranked_on, "last_ranked_on": ranked_on,
                            "best_rank": i + 1, "outcome": "sold_third_party" if good else "sold_lender", "open": False,
                            "buyer": "GRANTEEMARK Holdings" if good else "Thistlewick Lending Bank", "evidence_ref": "PARCEL-ZX-0099"})
            staging.append({"id": sid, "staging_status": "promoted", "rejection_reason": None, "mortgage_balance": 90000,
                            "property_value_source": "assessor", "full_name": "Zebulon Quarrystone",
                            "property_address": "4471 Marrowgate Rd", "raw_payload": {"parcel": "PARCEL-ZX-0099"}})
            history.append({"captured_on": ranked_on, "rank": i + 1, "staging_id": sid, "bot_source": "court_notices",
                            "distress_type": "TRUSTEE_NOTICE", "county": "davidson", "property_value": 250000,
                            "fit_label": FAR if far else NEAR, "score": 4000, "sale_date": sale.isoformat(),
                            "owner_name": "Zebulon Quarrystone", "property_address": "4471 Marrowgate Rd"})
        ahead = (TODAY + timedelta(days=12)).isoformat()
        results.append({"staging_id": "idmark-ahead", "bot_source": "court_notices", "county": "Davidson", "first_sale_date": ahead,
                        "sale_date": ahead, "moved_count": 0, "first_ranked_on": "2027-06-01", "outcome": "pending", "open": True, "buyer": None})
        results.append({"staging_id": "idmark-knox", "bot_source": "court_notices", "county": "Knox", "first_sale_date": OLD.isoformat(),
                        "sale_date": OLD.isoformat(), "moved_count": 1, "first_ranked_on": ranked_on, "outcome": "unknown", "open": False, "buyer": None})
        latest = "2027-06-14"
        for i in range(1, 41):
            history.append({"captured_on": latest, "rank": i, "staging_id": f"idmark-new-{i}", "bot_source": "court_notices",
                            "distress_type": "TRUSTEE_NOTICE", "county": "davidson", "property_value": 250000,
                            "fit_label": NEAR if i <= 20 else FAR, "score": 2000 - i, "sale_date": "2027-06-20" if i <= 20 else "2027-08-20",
                            "owner_name": "Zebulon Quarrystone", "property_address": "4471 Marrowgate Rd"})
        history.append({"captured_on": latest, "rank": 100001, "staging_id": "idmark-fl", "bot_source": "fl_pinellas_clerk",
                        "distress_type": "FORECLOSURE", "county": "pinellas", "property_value": 900000, "fit_label": FAR, "score": 99999,
                        "sale_date": "2027-08-20"})
        client = _Client(staging=staging)
        client.tables.update({"foreclosure_results": results, "lead_opportunities": history, "bot_run_health": [],
                              "sale_date_events": [{"staging_id": "idmark-knox", "kind": "postponed", "old_date": None, "new_date": None,
                                                    "seen_at": "2027-01-20T15:00:00+00:00"}],
                              "crm_calls": [{"id": "c1", "staging_id": "idmark-079", "ai_status": "applied",
                                             "ai_result": {"outcome": "connected", "reached": "owner", "summary": "Zebulon Quarrystone said"},
                                             "transcript": "Zebulon Quarrystone 4471 Marrowgate"},
                                            {"id": "c2", "staging_id": "idmark-078", "ai_status": "applied",
                                             "ai_result": {"outcome": "connected", "reached": "wrong_person"}}]})
        return client

    def _go(self, client, now=NOW, **kw):
        log = io.StringIO()
        with patch.object(bot, "_supabase", lambda: client), patch.object(bot, "PAUSE", 0), contextlib.redirect_stdout(log):
            out = bot.run(now=now, **kw)
        return out, log.getvalue()

    def test_no_credentials_does_nothing_and_says_why(self):
        log = io.StringIO()
        with patch.object(bot, "_supabase", lambda: None), contextlib.redirect_stdout(log):
            self.assertEqual(bot.run()["status"], "no_supabase")
            self.assertEqual(bot.main(["--report"]), 0)
        lines = log.getvalue().splitlines()
        self.assertIn("no Supabase credentials", lines[0])
        self.assertTrue(lines[1].startswith("Not enough data yet"))

    def test_the_weekly_row(self):
        client = self._client()
        out, log = self._go(client)
        self.assertEqual((out["status"], out["fetched"]), ("ok", 81))        # the sale still ahead is never read
        self.assertEqual([t for t, _ in client.inserts], ["bot_run_health"])
        row = client.inserts[0][1]
        self.assertEqual((row["bot_source"], row["status"], row["parsed_count"]), ("rank_learning", "ok", 80))
        notes = row["notes"]
        self.assertEqual(notes["tiers"], {"bad_lender": 42, "good_contact": 1, "good_owner_acted": 1, "good_sold": 37})
        self.assertEqual(notes["cohort"]["rated"], 80)                       # Knox counted in its tier, not in the rates
        self.assertEqual(notes["signals"]["fit_label"]["verdict"], rl.PREDICTS)
        self.assertEqual(notes["signals"]["fit_label"]["groups"][NEAR.lower()][:2], [6, 40])
        self.assertEqual(notes["signals"]["property_value"]["verdict"], rl.TOO_FEW)      # one group only
        self.assertEqual(notes["signals"]["county"]["verdict"], rl.TOO_FEW)
        self.assertEqual((notes["shadow"]["changed"], notes["shadow"]["list_size"]), (25, 40))   # Florida row left out
        self.assertTrue(any("property_value:" in n for n in notes["not_judged"]))
        self.assertLess(len(json.dumps(notes)), 9000)
        # No names, addresses, parcels, grantees or ids in the row or the log.
        for text in (json.dumps(row), log):
            for marker in MARKERS:
                self.assertNotIn(marker, text)
        self.assertIn("top25_changed=25", log)

    def test_reads_are_thin_keyed_and_bounded(self):
        client = self._client()
        self._go(client)
        for read in client.staging_reads():
            self.assertEqual(read["select"], "id,staging_status,rejection_reason,mortgage_balance,property_value_source")
            self.assertEqual(read["filters"][0][:2], ("in", "id"))
            self.assertLessEqual(len(read["filters"][0][2]), bot.ID_BATCH)
        for read in client.reads:
            self.assertNotEqual(read["select"].strip(), "*")
            self.assertNotIn("raw_payload", read["select"])
            self.assertNotIn("transcript", read["select"])
            self.assertLessEqual(read["rows"], 1000)
            if read["table"] == "lead_opportunities" and read["select"] != "captured_on":
                self.assertIn("captured_on", [f[1] for f in read["filters"]])       # one day at a time, never the history
                self.assertNotIn("owner_name", read["select"])
                self.assertNotIn("property_address", read["select"])
        latest = [r for r in client.reads if r["table"] == "lead_opportunities" and r["select"].startswith("rank,")]
        self.assertTrue(latest and all("staging_id" not in r["select"] for r in latest))

    def test_nothing_predicting_means_the_latest_list_is_not_even_read(self):
        client = self._client()
        for r in client.tables["foreclosure_results"]:
            r["outcome"] = "unknown"
        self._go(client)
        notes = client.inserts[0][1]["notes"]
        self.assertFalse(notes["enough"])
        self.assertEqual(notes["shadow"]["changed"], 0)
        self.assertEqual([r for r in client.reads if r["table"] == "lead_opportunities" and r["select"].startswith("rank,")], [])

    def test_report_prints_the_same_findings_and_writes_nothing(self):
        client = self._client()
        out, log = self._go(client, now=NOW + timedelta(days=2), report=True)      # any day of the week
        self.assertEqual(out["status"], "ok")
        self.assertEqual((client.inserts, client.updates), ([], []))
        self.assertTrue(log.startswith("Enough data for 2 of 8 signals: 80 leads"))
        self.assertIn("fit_label: predicts", log)
        self.assertIn("edit by hand at: falco-site, function public.refresh_lead_quality()", log)
        self.assertIn("Could not judge:", log)
        for marker in MARKERS:
            self.assertNotIn(marker, log)

    def test_only_on_monday_once_with_a_missed_week_made_up(self):
        client = self._client()
        out, log = self._go(client, now=NOW + timedelta(days=1))               # Tuesday, never run before
        self.assertEqual((out["status"], client.inserts), ("ok", []))
        self.assertIn("runs on Mondays", log)
        self.assertEqual({r["table"] for r in client.reads}, {"bot_run_health"})
        client.tables["bot_run_health"].append({"bot_source": "rank_learning", "status": "ok", "started_at": NOW.isoformat()})
        for later, expect in ((timedelta(hours=9), 0),                          # the afternoon run
                              (timedelta(days=3), 0), (timedelta(days=7), 1),   # next Monday
                              (timedelta(days=9), 1)):                          # Monday was missed
            client.inserts.clear()
            self._go(client, now=NOW + later)
            self.assertEqual(len(client.inserts), expect, later)
        # A week made up on a Wednesday does not push out the next Monday.
        client.tables["bot_run_health"][-1]["started_at"] = (NOW + timedelta(days=9)).isoformat()
        client.inserts.clear()
        self._go(client, now=NOW + timedelta(days=14))
        self.assertEqual(len(client.inserts), 1)

    def test_a_failed_report_does_not_count_as_this_weeks(self):
        client = self._client()
        client.tables["bot_run_health"].append({"bot_source": "rank_learning", "status": "failed", "started_at": NOW.isoformat()})
        self._go(client, now=NOW + timedelta(hours=9))
        self.assertEqual(len(client.inserts), 1)

    def test_before_the_results_tables_exist_it_does_nothing(self):
        client = self._client()

        def gone(reader, today):
            raise RuntimeError("PGRST205 could not find the table public.foreclosure_results")
        with patch.object(bot, "collect", gone):
            out, log = self._go(client)
        self.assertEqual((out["status"], client.inserts), ("ok", []))
        self.assertIn("waiting for migration 20261224000100", log)

    def test_a_part_that_cannot_be_read_is_named_never_assumed(self):
        client = self._client()
        real = client.table

        def table(name):
            if name == "sale_date_events":
                raise RuntimeError("42P01 relation does not exist")
            if name == "crm_calls":
                raise ConnectionError("Zebulon Quarrystone")
            return real(name)
        client.table = table
        out, log = self._go(client)
        notes = client.inserts[0][1]["notes"]
        unread = [n for n in notes["not_judged"] if n.startswith("not read this run")]
        self.assertEqual(len(unread), 2)
        self.assertIn("not available yet", unread[0])
        self.assertIn("ConnectionError", unread[1])
        self.assertNotIn("good_contact", notes["tiers"])
        self.assertNotIn("Zebulon", json.dumps(notes) + log)

    def test_a_crash_leaves_a_failed_row_with_the_error_type_only(self):
        client = self._client()
        with patch.object(bot, "collect", side_effect=ValueError("4471 Marrowgate Rd")):
            out, log = self._go(client)
        self.assertEqual(out["status"], "failed")
        row = client.inserts[0][1]
        self.assertEqual((row["status"], row["error_message"]), ("failed", "ValueError"))
        self.assertNotIn("Marrowgate", json.dumps(row) + log)

    def test_too_many_tracked_leads_refuses_a_partial_answer(self):
        client = self._client()
        with patch.object(bot, "MAX_PAGES", 1), patch.object(bot, "PAGE", 50):
            out, _ = self._go(client)
        self.assertEqual((out["status"], out["error"]), ("failed", "RuntimeError"))

    def test_registered_after_the_results_tracker_and_never_critical(self):
        names = [n for n, _ in _run_new.NEW_BOTS]
        self.assertEqual(names.index("rank_learning"), names.index("foreclosure_results") + 1)
        self.assertNotIn("rank_learning", _run_new.CRITICAL_BOTS | _run_new.QUICK_REVIEW_BOTS)


if __name__ == "__main__":
    unittest.main()
