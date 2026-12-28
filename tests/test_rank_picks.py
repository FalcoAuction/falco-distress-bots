"""The operator's verdicts on Today's five, as a separate section of the weekly
ranking report.

Every person, address, parcel, note and id in here is invented.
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

from src.bots import _rank_learning as rl, rank_learning_bot as bot  # noqa: E402
from tests._fake_supabase import FakeClient, Query  # noqa: E402

TODAY = date(2027, 6, 14)                                   # a Monday
NOW = datetime(2027, 6, 14, 15, 0, tzinfo=timezone.utc)     # 10 am Central
# Planted in every column the section must never repeat.
MARKERS = ("Zebulon Quarrystone", "4471 Marrowgate", "PARCEL-ZX-0099", "idmark-", "keymark-", "NOTEMARK", "rowmark-")
SEVERE, PLAIN = "Code case, severe", "Tax sale"


def card(lead, verdict="worked", day="2027-06-10", **over):
    row = {"id": f"rowmark-{lead}-{day}-{over.get('created_at', '')}", "recorded_by": "Zebulon Quarrystone",
           "created_at": f"{day}T15:00:00+00:00", "day": day, "lead_id": f"idmark-{lead}", "pipeline_lead_key": f"keymark-{lead}",
           "verdict": verdict, "reason": "not_an_opportunity" if verdict == "wrong" else None,
           "note": "NOTEMARK call Zebulon Quarrystone at 4471 Marrowgate Rd", "card_position": 1, "lead_rank": 3,
           "ranked_day": day, "days_to_sale": None, "sale_window": "none", "proof": "owner_and_address",
           "value_flag": "sound", "next_action": "call_owner"}
    row.update(over)
    return row


def cards(prefix, n, good, **over):
    return [card(f"{prefix}{i}", "worked" if i < good else "wrong", **over) for i in range(n)]


def signal(rows, name, ranked=None):
    return rl.analyze_picks(rows, ranked)["signals"][name]


class PickVerdictTests(unittest.TestCase):
    def test_a_signal_that_truly_separates_good_picks_from_wrong_ones(self):
        rows = cards("a", 20, 18, proof="owner_and_address") + cards("b", 20, 3, proof="neither")
        s = signal(rows, "proof")
        self.assertEqual((s["verdict"], s["best"], s["worst"]), (rl.PICK_SEPARATES, "owner_and_address", "neither"))
        self.assertEqual((s["groups"]["owner_and_address"][:2], s["groups"]["neither"][:2], s["n"]), ([18, 20], [3, 20], 40))
        notes = rl.analyze_picks(rows)
        self.assertTrue(notes["enough"])
        self.assertTrue(notes["headline"].startswith("Enough verdicts for 1 of 12 signals: 40 judged leads"))
        self.assertEqual(notes["counts"], {"verdict_rows": 40, "lead_days": 40, "judged": 40, "good": 21, "wrong": 19, "no_list_row": 40})

    def test_a_signal_that_truly_does_not(self):
        rows = cards("a", 45, 30, proof="owner_and_address") + cards("b", 45, 31, proof="neither")
        self.assertEqual(signal(rows, "proof")["verdict"], rl.PICK_FLAT)
        # The same cards all share one value flag: one group is never a comparison.
        self.assertEqual(signal(rows, "value_flag")["verdict"], rl.TOO_FEW)

    def test_tiny_samples_say_too_few_however_lopsided(self):
        rows = cards("a", 6, 6, proof="owner_and_address") + cards("b", 6, 0, proof="neither")
        notes = rl.analyze_picks(rows)
        self.assertEqual({s["verdict"] for s in notes["signals"].values()}, {rl.TOO_FEW})
        self.assertFalse(notes["enough"])
        self.assertEqual(notes["headline"], "Not enough verdicts yet: 12 judged leads in the last 120 days (6 good picks, 6 wrong), "
                                            "and a signal needs 40 with two groups of 12.")
        # Enough in total but one group short of its minimum.
        rows = cards("a", 40, 36, proof="owner_and_address") + cards("b", 11, 0, proof="neither")
        self.assertEqual(signal(rows, "proof")["verdict"], rl.TOO_FEW)
        # Two full groups but under the total.
        rows = cards("a", 19, 19, proof="owner_and_address") + cards("b", 19, 0, proof="neither")
        self.assertEqual(signal(rows, "proof")["verdict"], rl.TOO_FEW)

    def test_an_overlap_on_modest_groups_is_not_called_flat(self):
        rows = cards("a", 20, 12, proof="owner_and_address") + cards("b", 20, 9, proof="neither")
        self.assertEqual(signal(rows, "proof")["verdict"], rl.TOO_FEW)

    def test_the_rule_is_the_modules_own_with_its_own_named_minimums(self):
        self.assertEqual((rl.PICK_MIN_GROUP, rl.PICK_MIN_SIGNAL, rl.PICK_SOLID_GROUP, rl.PICK_WINDOW_DAYS), (12, 40, 40, 120))
        shapes = ({"a": [5, 25], "b": [15, 25], "c": [5, 10]}, {"a": [30, 100], "b": [50, 100]}, {"a": [15, 50], "b": [25, 50]},
                  {"a": [30, 60], "b": [31, 60]}, {"a": [6, 6], "b": [0, 6]})
        same = {rl.PREDICTS: rl.PICK_SEPARATES, rl.FLAT: rl.PICK_FLAT, rl.TOO_FEW: rl.TOO_FEW}
        with patch.object(rl, "PICK_MIN_GROUP", rl.MIN_BUCKET), patch.object(rl, "PICK_MIN_SIGNAL", rl.MIN_TOTAL), \
                patch.object(rl, "PICK_SOLID_GROUP", rl.SOLID_BUCKET):
            for shape in shapes:
                self.assertEqual(rl.pick_verdict(shape)["verdict"], same[rl.verdict(shape)["verdict"]], shape)

    def test_no_time_is_a_good_pick_and_reasons_are_counted(self):
        rows = [card("a", "worked"), card("b", "no_time"), card("c", "wrong", reason="bad_value"),
                card("d", "wrong", reason="bad_value"), card("e", "wrong", reason="owner_unreachable"),
                card("f", "wrong", reason="Zebulon Quarrystone said so"), card("g", "maybe")]
        notes = rl.analyze_picks(rows)
        self.assertEqual((notes["counts"]["judged"], notes["counts"]["good"], notes["counts"]["wrong"]), (6, 2, 4))
        self.assertEqual(notes["by_verdict"], {"no_time": 1, "unreadable": 1, "worked": 1, "wrong": 4})
        self.assertEqual(list(notes["wrong_reasons"].items()), [("bad_value", 2), ("other", 1), ("owner_unreachable", 1)])

    def test_the_latest_verdict_wins(self):
        rows = [
            # A changed mind on one day: the newest row is the day's verdict, whatever order they arrive in.
            card("a", "worked", created_at="2027-06-10T18:00:00+00:00"),
            card("a", "wrong", created_at="2027-06-10T15:00:00+00:00"),
            card("b", "worked", created_at="2027-06-10T15:00:00+00:00"),
            card("b", "wrong", created_at="2027-06-10T18:00:00+00:00", reason="wrong_record"),
            # Put off three days running, then worked: one lead, one good pick.
            card("c", "no_time", day="2027-06-07"), card("c", "worked", day="2027-06-10", proof="owner_only"),
            card("c", "no_time", day="2027-06-08"), card("c", "no_time", day="2027-06-09"),
            # Worked, then marked wrong on a later day: the later day counts.
            card("d", "wrong", day="2027-06-11", reason="already_handled"), card("d", "worked", day="2027-06-09"),
        ]
        notes = rl.analyze_picks(rows)
        self.assertEqual(notes["counts"], {"verdict_rows": 10, "lead_days": 8, "judged": 4, "good": 2, "wrong": 2, "no_list_row": 4})
        self.assertEqual(notes["wrong_reasons"], {"already_handled": 1, "wrong_record": 1})
        self.assertEqual(notes["signals"]["proof"]["groups"]["owner_only"][:2], [1, 1])       # the snapshot of the row that counts

    def test_groups_come_from_the_list_row_of_the_ranked_day_and_the_card(self):
        row = card("a", days_to_sale=20, card_position=4, lead_rank=30, sale_window="in_window", value_flag="flagged")
        ranked = {"fit_label": SEVERE, "distress_type": "CODE_VIOLATION", "property_value": 250000, "county": "Davidson County",
                  "bot_source": "nashville_codes"}
        self.assertEqual(rl.pick_buckets(row, ranked), {
            "fit_label": "code case, severe", "distress_type": "code_violation", "property_value": "$150k to $300k",
            "days_to_sale": "14 to 27 days", "county": "davidson", "source": "nashville_codes", "card_position": "card 4",
            "card_rank": "rank 26 and lower", "sale_window": "in_window", "proof": "owner_and_address", "value_flag": "flagged",
            "next_action": "call_owner"})
        bare = rl.pick_buckets(card("b", lead_rank=0), None)
        self.assertEqual((bare["fit_label"], bare["county"], bare["days_to_sale"], bare["card_rank"]), (None, None, None, "no rank"))

    def test_group_names_cannot_carry_free_text(self):
        row = card("a", sale_window="4471 Marrowgate Rd", proof="Zebulon Quarrystone", value_flag="PARCEL-ZX-0099",
                   next_action="NOTEMARK", card_position="idmark-1", lead_rank="keymark-1", days_to_sale="soon")
        ranked = {"fit_label": "PARCEL-ZX-0099 / x", "distress_type": "12 Main", "property_value": "junk",
                  "county": "4471 Marrowgate Rd", "bot_source": "Zebulon Quarrystone!"}
        groups = rl.pick_buckets(row, ranked)
        self.assertEqual(set(groups.values()), {"other", None})
        text = json.dumps(rl.analyze_picks([row], {"idmark-a": ranked})) + rl.render_picks(rl.analyze_picks([row], {"idmark-a": ranked}))
        for marker in MARKERS:
            self.assertNotIn(marker, text)

    def test_it_is_never_a_suggestion_or_a_nudge(self):
        rows = cards("a", 20, 18, proof="owner_and_address") + cards("b", 20, 3, proof="neither")
        picks = rl.analyze_picks(rows)
        self.assertNotIn("suggest", picks)
        self.assertFalse(set(rl.PICK_SIGNALS) - set(rl.SIGNALS) - {"card_position", "card_rank", *rl.PICK_SNAPSHOT})
        # The outcome report's own suggestions are made from outcome signals alone.
        notes = rl.analyze([], TODAY)
        self.assertEqual((notes["suggest"], rl.suggestions(picks["signals"])), ([], []))
        self.assertEqual(rl.multiplier({"proof": "neither", "fit_label": "x"}, notes["suggest"], "2027-06-14"), 1.0)

    def test_the_section_says_what_it_is_and_is_not(self):
        text = rl.render_picks(rl.analyze_picks(cards("a", 3, 2)))
        self.assertIn("the operator's judgment of the pick, not what happened to the house", text)
        self.assertIn("chosen by the ranking, so this says nothing about leads it never showed", text)
        self.assertIn("never changes the ranking or the shadow score", text)
        self.assertIn("Not enough verdicts yet: 3 judged leads in the last 120 days (2 good picks, 1 wrong), and a signal needs 40 "
                      "with two groups of 12.", text)
        self.assertIn("Wrong picks by reason: not_an_opportunity 1.", text)
        self.assertIn("a group needs 12 judged leads and a signal 40", text)
        gone = rl.render_picks(rl.picks_unavailable("the verdicts table is not in this database"))
        self.assertIn("Not available yet: the verdicts table is not in this database.", gone)
        self.assertIn("not what happened to the house", gone)
        self.assertIn("Not available yet: not read.", rl.render_picks(None))


class _WriteGuard(Query):
    """Any write outside the health table fails the test."""

    def insert(self, rows, **k):
        if self.table != "bot_run_health":
            raise AssertionError(f"wrote to {self.table}")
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
        """40 judged leads over four ranked days: 20 severe code cases (18 good
        picks) and 20 tax sale leads (3 good picks). Plus a changed mind, a
        verdict older than the window, and no foreclosure results at all."""
        feedback, ranked = [], []
        for i in range(40):
            severe = i < 20
            good = i < 18 if severe else i >= 37
            day = f"2027-06-{7 + i % 4:02d}"
            feedback.append(card(f"{i:03d}", "worked" if good else "wrong", day=day, card_position=1 + i % 5,
                                 proof="owner_and_address" if severe else "neither"))
            ranked.append({"captured_on": day, "rank": i + 1, "staging_id": f"idmark-{i:03d}",
                           "bot_source": "nashville_codes" if severe else "shelby_tax_sale",
                           "distress_type": "CODE_VIOLATION" if severe else "TAX_LIEN", "county": "Davidson County" if severe else "Shelby County",
                           "property_value": 250000, "fit_label": SEVERE if severe else PLAIN, "score": 4000 - i, "sale_date": None,
                           "owner_name": "Zebulon Quarrystone", "property_address": "4471 Marrowgate Rd"})
        # Lead 000 was first marked wrong, then worked later the same day.
        feedback.insert(0, card("000", "wrong", day="2027-06-07", created_at="2027-06-07T14:00:00+00:00"))
        feedback.append(card("old", "wrong", day=(TODAY - timedelta(days=121)).isoformat()))
        client = _Client()
        client.tables.update({"crm_today_feedback": feedback, "lead_opportunities": ranked, "bot_run_health": [],
                              "foreclosure_results": [], "lane_outcomes": [], "sale_date_events": [], "crm_calls": []})
        return client

    def _go(self, client, now=NOW, **kw):
        log = io.StringIO()
        with patch.object(bot, "_supabase", lambda: client), patch.object(bot, "PAUSE", 0), contextlib.redirect_stdout(log):
            out = bot.run(now=now, **kw)
        return out, log.getvalue()

    def test_the_weekly_row_carries_the_section(self):
        client = self._client()
        out, log = self._go(client)
        self.assertEqual(out["status"], "ok")
        self.assertEqual([t for t, _ in client.inserts], ["bot_run_health"])           # the guard refuses anything else
        row = client.inserts[0][1]
        notes = row["notes"]
        picks = notes["operator_picks"]
        self.assertEqual(picks["counts"], {"verdict_rows": 41, "lead_days": 40, "judged": 40, "good": 21, "wrong": 19, "no_list_row": 0})
        self.assertEqual(picks["wrong_reasons"], {"not_an_opportunity": 19})
        for name, best, worst in (("fit_label", SEVERE.lower(), PLAIN.lower()), ("proof", "owner_and_address", "neither"),
                                  ("distress_type", "code_violation", "tax_lien"), ("county", "davidson", "shelby")):
            s = picks["signals"][name]
            self.assertEqual((s["verdict"], s["best"], s["worst"]), (rl.PICK_SEPARATES, best, worst), name)
        self.assertEqual(picks["signals"]["fit_label"]["groups"][SEVERE.lower()][:2], [18, 20])
        self.assertEqual(picks["signals"]["card_position"]["verdict"], rl.TOO_FEW)     # five groups of eight
        self.assertEqual(picks["signals"]["value_flag"]["verdict"], rl.TOO_FEW)
        # The outcome report is as it would be with no verdicts: nothing rated, nothing suggested, nothing moved.
        self.assertEqual((notes["cohort"]["rated"], notes["suggest"], notes["shadow"]["changed"]), (0, [], 0))
        self.assertFalse(notes["enough"])
        self.assertLess(len(json.dumps(picks)), 5000)
        for text in (json.dumps(row), log):
            for marker in MARKERS:
                self.assertNotIn(marker, text)

    def test_reads_are_thin_bounded_and_never_the_note(self):
        client = self._client()
        self._go(client)
        reads = [r for r in client.reads if r["table"] == "crm_today_feedback"]
        self.assertEqual(len(reads), 1)
        self.assertEqual(reads[0]["select"], bot.PICK_COLUMNS)
        for column in ("note", "pipeline_lead_key", "recorded_by", "*"):
            self.assertNotIn(column, reads[0]["select"].split(","))
        self.assertEqual(reads[0]["filters"], [("gte", "day", (TODAY - timedelta(days=120)).isoformat())])
        self.assertEqual(reads[0]["rows"], 41)                                          # the verdict from 121 days ago is not read
        listed = [r for r in client.reads if r["table"] == "lead_opportunities"]
        self.assertEqual(len(listed), 4)                                                # one small request a ranked day
        for read in listed:
            self.assertEqual(read["select"], "staging_id,bot_source,county,property_value,fit_label,distress_type")
            self.assertEqual([f[:2] for f in read["filters"]], [("eq", "captured_on"), ("in", "staging_id")])
            self.assertLessEqual(len(read["filters"][1][2]), bot.ID_BATCH)
        self.assertEqual([r for r in client.reads if r["table"] == "homeowner_requests_staging"], [])

    def test_the_latest_ranked_list_is_never_read_for_it(self):
        client = self._client()
        self._go(client)
        self.assertEqual([r for r in client.reads if r["table"] == "lead_opportunities" and r["select"].startswith("rank,")], [])

    def _without_the_table(self, client):
        real = client.table

        def table(name):
            if name == "crm_today_feedback":
                raise RuntimeError("PGRST205 could not find the table public.crm_today_feedback")
            return real(name)
        client.table = table

    def test_before_the_table_exists_the_section_says_so_and_the_rest_is_unchanged(self):
        base = self._client()
        base.tables["crm_today_feedback"] = []
        self._go(base)
        client = self._client()
        self._without_the_table(client)
        out, _ = self._go(client)
        self.assertEqual(out["status"], "ok")
        notes, plain = client.inserts[0][1]["notes"], base.inserts[0][1]["notes"]
        self.assertEqual(notes["operator_picks"], {"available": False, "why": "the verdicts table is not in this database"})
        self.assertEqual({k: v for k, v in notes.items() if k != "operator_picks"},
                         {k: v for k, v in plain.items() if k != "operator_picks"})
        self.assertEqual(plain["operator_picks"]["counts"]["judged"], 0)
        self.assertTrue(plain["operator_picks"]["headline"].startswith("Not enough verdicts yet: 0 judged leads"))
        self.assertEqual([r for r in client.reads if r["table"] == "lead_opportunities"], [])

    def test_a_read_that_fails_is_named_by_type_only(self):
        client = self._client()
        real = client.table

        def table(name):
            if name == "crm_today_feedback":
                raise ConnectionError("Zebulon Quarrystone NOTEMARK")
            return real(name)
        client.table = table
        out, log = self._go(client)
        notes = client.inserts[0][1]["notes"]
        self.assertEqual((out["status"], notes["operator_picks"]), ("ok", {"available": False, "why": "ConnectionError"}))
        self.assertNotIn("Zebulon", json.dumps(notes) + log)

    def test_list_rows_that_cannot_be_read_leave_the_card_signals_standing(self):
        client = self._client()
        real = client.table

        def table(name):
            if name == "lead_opportunities":
                raise ConnectionError("4471 Marrowgate Rd")
            return real(name)
        client.table = table
        _, log = self._go(client)
        picks = client.inserts[0][1]["notes"]["operator_picks"]
        self.assertEqual((picks["counts"]["judged"], picks["counts"]["no_list_row"]), (40, 40))
        self.assertEqual(picks["not_read"], ["some ranked list rows (ConnectionError)"])
        self.assertEqual((picks["signals"]["proof"]["verdict"], picks["signals"]["fit_label"]["n"]), (rl.PICK_SEPARATES, 0))
        self.assertNotIn("Marrowgate", json.dumps(picks) + log)

    def test_too_many_verdict_rows_refuses_a_partial_answer(self):
        client = self._client()
        with patch.object(bot, "PICK_PAGES", 1), patch.object(bot, "PAGE", 10):
            self._go(client)
        self.assertEqual(client.inserts[0][1]["notes"]["operator_picks"], {"available": False, "why": "RuntimeError"})

    def test_old_ranked_days_past_the_cap_are_named_not_read(self):
        client = self._client()
        with patch.object(bot, "PICK_LIST_DAYS", 3):
            self._go(client)
        picks = client.inserts[0][1]["notes"]["operator_picks"]
        self.assertEqual(len([r for r in client.reads if r["table"] == "lead_opportunities"]), 3)
        self.assertEqual((picks["not_read"], picks["counts"]["no_list_row"]), (["ranked list rows for 1 older ranked days"], 10))

    def test_the_report_prints_the_section_after_the_outcome_report_and_writes_nothing(self):
        client = self._client()
        out, log = self._go(client, now=NOW + timedelta(days=2), report=True)
        self.assertEqual((out["status"], client.inserts, client.updates), ("ok", [], []))
        self.assertTrue(log.startswith("Not enough data yet: 0 leads have a finished outcome window"))
        outcome, _, section = log.partition("Operator picks (Today's five, judged by the operator)")
        self.assertIn("0 of the top 25 would change", outcome)
        self.assertIn("Rules: Wilson 95% ranges; a group needs 20 rated leads", outcome)
        self.assertIn("Enough verdicts for 5 of 12 signals: 40 judged leads in the last 120 days (21 good picks, 19 wrong).", section)
        self.assertIn(f"fit_label: {rl.PICK_SEPARATES}", section)
        self.assertIn("code case, severe: 18 good picks of 20, 95% range", section)
        self.assertIn("not what happened to the house", section)
        for marker in MARKERS:
            self.assertNotIn(marker, log)

    def test_no_credentials_says_not_available_yet(self):
        log = io.StringIO()
        with patch.object(bot, "_supabase", lambda: None), contextlib.redirect_stdout(log):
            self.assertEqual(bot.main(["--report"]), 0)
        text = log.getvalue()
        self.assertTrue(text.startswith("Not enough data yet"))
        self.assertIn("Not available yet: there are no database credentials here.", text)


if __name__ == "__main__":
    unittest.main()
