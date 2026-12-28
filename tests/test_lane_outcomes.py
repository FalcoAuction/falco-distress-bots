"""How estate, tax sale and code case leads ended: rules, the tracker's run,
and the weekly ranking check reading the result.

Every person, address, parcel, case number and id in here is invented.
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

from src.bots import _lane_outcomes as rules, _rank_learning as rl, _run_new  # noqa: E402
from src.bots import lane_outcomes_bot as bot, rank_learning_bot as weekly  # noqa: E402
from tests._fake_supabase import FakeClient  # noqa: E402

TODAY = date(2027, 6, 14)                                   # a Monday
NOW = datetime(2027, 6, 14, 15, 0, tzinfo=timezone.utc)     # 10 am Central
LIST_DAY = "2027-06-14"
# Planted wherever a real row holds a name, a street, a parcel or a case number.
MARKERS = ("Zebulon Quarrystone", "4471 Marrowgate", "PARCEL-ZX-0099", "CASEMARK-7781", "keymark")


def record(**over):
    row = rules.enrolled({"staging_id": "s1", "bot_source": "chattanooga_codes", "county": "Hamilton County",
                          "captured_on": "2027-06-01"}, "code", "k" * 40, date(2027, 6, 1))
    row["next_check_on"] = "2027-06-08"
    row.update(over)
    return row


class EndingTests(unittest.TestCase):
    def test_each_source_reads_its_own_status(self):
        for reader, status, outcome in (
                ("nashville", "inactive", "case_closed"), ("memphis", "terminal_request", "case_closed"),
                ("chattanooga", "corrected", "complied"), ("chattanooga", "closed", "case_closed"),
                ("chattanooga", "duplicate", "not_a_case"), ("chattanooga", "outside_jurisdiction", "not_a_case"),
                ("mt_juliet", "closed_request", "request_closed"), ("johnson_city", "docket_removal_reported", "docket_removed"),
                ("montgomery", "true", "sold_at_tax_sale")):
            got = rules.ending(reader, {"st": status, "day": "2027-06-10"})
            self.assertEqual(got, (outcome, f"{reader}:{status}", "2027-06-10"), reader)

    def test_a_record_that_was_not_found_is_never_an_ending(self):
        for reader, status in (("nashville", "not_found"), ("nashville", "identity_mismatch"), ("nashville", "ambiguous_case"),
                               ("nashville", "open"), ("memphis", "not_returned"), ("memphis", "ambiguous"),
                               ("memphis", "disposition_review"), ("chattanooga", "not_found"), ("chattanooga", "active"),
                               ("chattanooga", "litigation_review"), ("chattanooga", "unknown"), ("mt_juliet", "unverified"),
                               ("johnson_city", "hearing_listed"), ("montgomery", "false"), ("tax_status", "listed"),
                               ("tax_status", "postponed"), ("tax_status", "noticed"), ("tax_status", "unknown"),
                               ("probate", "research_hold"), ("probate", "first_trace_review")):
            self.assertEqual(rules.ending(reader, {"st": status, "day": "2027-06-10"}), ("open", f"{reader}:{status}", None))
        for reader in rules.SELECT:
            self.assertEqual(rules.ending(reader, {"st": None, "day": None})[0], "open", reader)     # no block on the row

    def test_text_from_a_source_never_reaches_the_evidence_code(self):
        for reader in rules.SELECT:
            outcome, code, _ = rules.ending(reader, {"st": "Zebulon Quarrystone 4471 Marrowgate Rd", "day": "2027-06-10",
                                                     "why": "Zebulon Quarrystone", "by": "Zebulon Quarrystone"})
            self.assertEqual((outcome, code), ("open", f"{reader}:other"))

    def test_a_tax_tract(self):
        seen = {"st": "removed", "day": "2027-06-09", "sale": "2027-07-20"}
        self.assertEqual(rules.ending("tax_status", seen), ("removed_before_sale", "tax_status:removed", "2027-06-09"))
        # Off the list when first checked: when and why is not known, so nothing is recorded.
        self.assertEqual(rules.ending("tax_status", {"st": "removed", "day": None}), ("open", "tax_status:removed_undated", None))
        held = rules.ending("tax_status", {"st": "sale_held", "day": None, "sale": "2027-05-20"})
        self.assertEqual(held, ("sale_date_passed", "tax_status:sale_held", "2027-05-20"))
        self.assertEqual(rules.CLASS["sale_date_passed"], "unknown")       # a date that passed is not a result
        self.assertEqual(rules.CLASS["removed_before_sale"], "neutral")    # paid or withdrawn: the list does not say

    def test_an_estate_card(self):
        card = {"st": "removed", "by": "probate_pilot_review", "manual": None, "day": "2027-06-08T14:00:00+00:00"}
        for why, outcome, code in (
                ("Parcel transferred out of the decedent's name: owner of record is now Zebulon Quarrystone.", "transferred", "probate:transferred"),
                ("The property was sold through Thistlewick Realty MLS 1 at $250,000.", "sold_listed", "probate:sold_listed"),
                ("The estate was reported closed or the representative discharged.", "estate_closed", "probate:estate_closed"),
                ("Repeat publication of the same estate; the review is on staging row keymark-1.", "duplicate_row", "probate:repeat_notice")):
            got = rules.ending("probate", {**card, "why": why})
            self.assertEqual(got[:2], (outcome, code))
            self.assertNotIn("Zebulon", json.dumps(got))
        # A person's own card, another reviewer's, or wording this module does not know.
        for change in ({"manual": "true"}, {"by": "someone_else"}, {"why": "Removed after a call with Zebulon Quarrystone."}):
            got = rules.ending("probate", {**card, "why": "The property was sold through a broker.", **change})
            self.assertEqual(got[0], "open", change)
            self.assertNotIn("Zebulon", json.dumps(got))

    def test_every_outcome_has_one_class_and_a_lane(self):
        listed = {o for outcomes in rules.VOCABULARY.values() for o in outcomes}
        self.assertEqual(listed, set(rules.CLASS))
        self.assertTrue(set(rules.CLASS.values()) <= {"good", "bad", "neutral", "unknown"})
        self.assertEqual(rules.CLASS["open"], "unknown")
        for reader, endings in rules._ENDINGS.items():
            lane = next(l for (_, _), (l, r) in rules.SOURCES.items() if r == reader)
            self.assertTrue(set(endings.values()) <= set(rules.VOCABULARY[lane]), reader)
        for lane, reader in rules.SOURCES.values():
            self.assertIn(reader, rules.SELECT)
            self.assertIn(lane, rules.VOCABULARY)

    def test_selects_take_one_path_never_a_payload(self):
        for reader, select in rules.SELECT.items():
            for part in select.split(","):
                self.assertNotIn(part.strip(), ("raw_payload", "phone_metadata", "*", "full_name", "property_address"), reader)
                if "raw_payload" in part or "phone_metadata" in part:
                    self.assertIn("->>", part, reader)

    def test_lanes_with_no_honest_ending_are_not_tracked(self):
        for source, kind in (("court_notices", "PARTITION"), ("court_notices", "COURT_SALE"), ("bankruptcy_events", "BANKRUPTCY"),
                             ("bankruptcy_events", "BK_DISMISSED"), ("knoxville_poh", "CODE_VIOLATION"),
                             ("davidson_tax_sale", "TAX_LIEN"), ("hamilton_tax_delinquent", "TAX_LIEN"),
                             ("tn_tax_delinquent", "TAX_LIEN"), ("court_notices", "TRUSTEE_NOTICE"), (None, None)):
            self.assertIsNone(rules.source_for(source, kind), (source, kind))
        self.assertEqual(rules.source_for("court_notices", "tax_lien"), ("tax", "tax_status"))
        self.assertEqual(rules.source_for("court_notices", "PROBATE"), ("estate", "probate"))


class RecordTests(unittest.TestCase):
    def test_an_ending_closes_the_record_with_the_sources_day(self):
        row = rules.checked(record(), "chattanooga", {"st": "corrected", "day": "2027-06-10"}, TODAY)
        self.assertEqual((row["outcome"], row["outcome_class"], row["observed_on"], row["evidence"], row["open"], row["next_check_on"]),
                         ("complied", "good", "2027-06-10", "chattanooga:corrected", False, None))
        self.assertEqual((row["first_checked_on"], row["last_checked_on"]), ("2027-06-01", TODAY.isoformat()))
        # Final: a later look changes nothing.
        self.assertEqual(rules.checked(row, "chattanooga", {"st": "active", "day": "2027-06-20"}, TODAY + timedelta(days=9)), row)

    def test_a_day_the_source_cannot_have_seen_is_replaced_by_today(self):
        for day in ("2027-09-01", "not a day", None):
            row = rules.checked(record(), "chattanooga", {"st": "closed", "day": day}, TODAY)
            self.assertEqual(row["observed_on"], TODAY.isoformat(), day)

    def test_nothing_ended_means_look_again_in_a_week(self):
        row = rules.checked(record(), "chattanooga", {"st": "active", "day": "2027-06-10"}, TODAY)
        self.assertEqual((row["outcome"], row["outcome_class"], row["observed_on"], row["open"]), ("open", "unknown", None, True))
        self.assertEqual((row["evidence"], row["next_check_on"]), ("chattanooga:active", "2027-06-21"))

    def test_a_row_that_could_not_be_read_only_moves_its_dates(self):
        row = rules.checked(record(), "chattanooga", None, TODAY)
        self.assertEqual((row["outcome"], row["outcome_class"], row["open"], row["evidence"]), ("open", "unknown", True, "staged_row_not_read"))

    def test_an_open_record_is_left_after_a_year_and_stays_unknown(self):
        old = record(first_ranked_on="2026-05-01")
        row = rules.checked(old, "chattanooga", {"st": "active", "day": None}, TODAY)
        self.assertEqual((row["outcome"], row["outcome_class"], row["open"], row["next_check_on"]), ("open", "unknown", False, None))

    def test_an_outcome_from_another_lane_is_refused(self):
        row = rules.checked(record(lane="estate"), "chattanooga", {"st": "corrected", "day": "2027-06-10"}, TODAY)
        self.assertEqual(row["outcome"], "open")

    def test_tally_is_counts_only(self):
        rows = [record(), record(outcome="complied"), record(lane="tax", outcome="sold_at_tax_sale"), record()]
        self.assertEqual(rules.tally(rows), {"code": {"complied": 1, "open": 2}, "tax": {"sold_at_tax_sale": 1}})


# ── the tracker ──────────────────────────────────────────────────────────

def staged_row(sid, source, kind, raw=None, meta=None):
    return {"id": sid, "pipeline_lead_key": f"keymark-{sid}", "bot_source": source, "distress_type": kind,
            "full_name": "Zebulon Quarrystone", "property_address": "4471 Marrowgate Rd", "staging_status": "pending",
            "raw_payload": {"parcel": "PARCEL-ZX-0099", "case_number": "CASEMARK-7781", **(raw or {})},
            "phone_metadata": meta or {}}


def ranked_row(rank, sid, source, kind, county="Davidson County", day=LIST_DAY):
    return {"captured_on": day, "rank": rank, "staging_id": sid, "bot_source": source, "distress_type": kind, "county": county,
            "property_address": "4471 Marrowgate Rd", "owner_name": "Zebulon Quarrystone", "property_value": 250000,
            "fit_label": "Code case", "score": 100, "sale_date": None}


class BotTests(unittest.TestCase):
    def _client(self):
        staging = [
            staged_row("n-open", "nashville_codes", "CODE_VIOLATION", {"nashville_codes_review": {"status": "open", "checked_on": "2027-06-13",
                                                                                               "property_address": "4471 Marrowgate Rd"}}),
            staged_row("n-done", "nashville_codes", "CODE_VIOLATION", {"nashville_codes_review": {"status": "inactive", "checked_on": "2027-06-12"}}),
            staged_row("c-fixed", "chattanooga_codes", "CODE_VIOLATION",
                       meta={"chattanooga_case_review": {"status": "corrected", "checked_on": "2027-06-11", "case_number": "CASEMARK-7781"}}),
            staged_row("t-sold", "montgomery_tax_sale", "TAX_LIEN", {"tax_sale": {"sold": True, "sale_date": "2027-06-02", "buyer": "Zebulon Quarrystone"}}),
            staged_row("t-gone", "shelby_tax_sale", "TAX_LIEN", {"tax_status": {"status": "removed", "removed_on": "2027-06-09", "sale_date": "2027-07-20"}}),
            staged_row("e-moved", "court_notices", "PROBATE", {"pilot_review": {
                "route": "removed", "reviewed_by": "probate_pilot_review", "reviewed_at": "2027-06-08T14:00:00+00:00",
                "route_reason": "Parcel transferred out of the decedent's name: owner of record is now Zebulon Quarrystone."}}),
            staged_row("e-held", "court_notices", "PROBATE", {"pilot_review": {"route": "research_hold", "reviewed_by": "probate_pilot_review"}}),
            staged_row("x-sale", "court_notices", "COURT_SALE"),
            staged_row("x-fc", "court_notices", "TRUSTEE_NOTICE"),
            # Already tracked and due; its case has since closed.
            staged_row("d-due", "memphis_codes", "CODE_VIOLATION", {"memphis_codes_review": {"finding": "terminal_request", "checked_on": "2027-06-13"}}),
        ]
        client = FakeClient(staging=staging)
        ranked = [ranked_row(i + 1, r["id"], r["bot_source"], r["distress_type"]) for i, r in enumerate(staging) if r["id"] != "d-due"]
        ranked.append(ranked_row(50, "n-gone", "nashville_codes", "CODE_VIOLATION"))            # no staged row any more
        ranked.append(ranked_row(1, "old-day", "nashville_codes", "CODE_VIOLATION", day="2027-06-13"))
        tracked = [
            {**rules.enrolled({"staging_id": "d-due", "bot_source": "memphis_codes", "county": "Shelby County", "captured_on": "2027-05-20"},
                              "code", "keymark-d-due", date(2027, 5, 20)), "next_check_on": "2027-06-10"},
            {**rules.enrolled({"staging_id": "d-later", "bot_source": "memphis_codes", "county": "Shelby County", "captured_on": "2027-06-10"},
                              "code", "keymark-d-later", date(2027, 6, 10)), "next_check_on": "2027-06-17"},
            {**rules.enrolled({"staging_id": "d-ended", "bot_source": "memphis_codes", "county": "Shelby County", "captured_on": "2027-05-01"},
                              "code", "keymark-d-ended", date(2027, 5, 1)), "outcome": "case_closed", "outcome_class": "neutral",
             "observed_on": "2027-05-20", "open": False},
        ]
        client.tables.update({"lead_opportunities": ranked, "lane_outcomes": tracked, "bot_run_health": []})
        return client

    def _go(self, client, **kw):
        log = io.StringIO()
        with patch.object(bot, "_supabase", lambda: client), patch.object(bot, "PAUSE", 0), contextlib.redirect_stdout(log):
            out = bot.run(now=NOW, **kw)
        return out, log.getvalue()

    def test_a_run(self):
        client = self._client()
        out, log = self._go(client)
        self.assertEqual((out["status"], out["fetched"]), ("ok", 8))
        saved = {r["staging_id"]: r for table, rows in client.inserts if table == "lane_outcomes" for r in rows}
        got = {sid: (r["lane"], r["outcome"], r["outcome_class"], r["observed_on"], r["open"]) for sid, r in saved.items()}
        self.assertEqual(got, {
            "n-open": ("code", "open", "unknown", None, True),
            "n-done": ("code", "case_closed", "neutral", "2027-06-12", False),
            "c-fixed": ("code", "complied", "good", "2027-06-11", False),
            "t-sold": ("tax", "sold_at_tax_sale", "bad", "2027-06-02", False),
            "t-gone": ("tax", "removed_before_sale", "neutral", "2027-06-09", False),
            "e-moved": ("estate", "transferred", "neutral", "2027-06-08", False),
            "e-held": ("estate", "open", "unknown", None, True),
            "d-due": ("code", "case_closed", "neutral", "2027-06-13", False),
        })
        # A court sale, a foreclosure, yesterday's list, a row not yet due, an ended row: untouched.
        self.assertEqual(saved["n-open"]["first_ranked_on"], LIST_DAY)
        self.assertEqual(saved["d-due"]["first_ranked_on"], "2027-05-20")
        self.assertEqual(saved["n-open"]["pipeline_lead_key"], "keymark-n-open")
        self.assertEqual(saved["n-open"]["next_check_on"], "2027-06-21")
        health = [rows for table, rows in client.inserts if table == "bot_run_health"]
        self.assertEqual(len(health), 1)
        self.assertEqual((health[0]["bot_source"], health[0]["status"], health[0]["fetched_count"], health[0]["parsed_count"]),
                         ("lane_outcomes", "ok", 8, 6))
        self.assertEqual(health[0]["notes"], {
            "enrolled": 7, "checked": 1, "ended": 6, "new_not_read": 1, "list_day": LIST_DAY, "written": 8,
            "by_lane": {"code": {"case_closed": 2, "complied": 1, "open": 1}, "estate": {"open": 1, "transferred": 1},
                        "tax": {"removed_before_sale": 1, "sold_at_tax_sale": 1}}})
        self.assertEqual(client.updates, [])
        self.assertEqual(client.rpcs, [])
        # Only the lead key, which the table is keyed to hold, may carry an id; nothing else from a row.
        for text in (json.dumps(health), log, json.dumps([{k: v for k, v in r.items() if k != "pipeline_lead_key"} for r in saved.values()])):
            for marker in MARKERS:
                self.assertNotIn(marker, text)

    def test_reads_are_thin_keyed_and_bounded(self):
        client = self._client()
        self._go(client)
        self.assertTrue(client.staging_reads())
        for read in client.staging_reads():
            self.assertIn(read["select"], rules.SELECT.values())
            self.assertEqual([f[:2] for f in read["filters"]], [("in", "id")])            # by primary key and nothing else
            self.assertLessEqual(len(read["filters"][0][2]), bot.ID_BATCH)
        self.assertEqual(client.heavy_ids("raw_payload") + client.heavy_ids("phone_metadata"), [])
        for read in client.reads:
            self.assertNotEqual(read["select"].strip(), "*")
            self.assertLessEqual(read["rows"], 1000)
            for column in ("owner_name", "property_address", "full_name"):
                self.assertNotIn(column, read["select"])
            if read["table"] == "lead_opportunities" and read["select"] != "captured_on":
                self.assertIn(("eq", "captured_on", LIST_DAY), read["filters"])               # one day, never the history
        self.assertLessEqual(len(client.reads), 12)

    def test_caps_hold(self):
        client = self._client()
        with patch.object(bot, "ENROLL_CAP", 2), patch.object(bot, "CHECK_CAP", 0):
            self._go(client)
        saved = [r["staging_id"] for table, rows in client.inserts if table == "lane_outcomes" for r in rows]
        self.assertEqual(saved, ["n-open", "n-done"])                                         # best rank first

    def test_a_second_run_enrolls_nothing_twice(self):
        client = self._client()
        self._go(client)
        client.tables["lane_outcomes"] += [r for table, rows in client.inserts if table == "lane_outcomes" for r in rows
                                           if r["staging_id"] != "d-due"]
        client.tables["lane_outcomes"][0].update(outcome="case_closed", outcome_class="neutral", open=False, next_check_on=None)
        client.inserts.clear()
        self._go(client)
        self.assertEqual([t for t, _ in client.inserts], ["bot_run_health"])
        self.assertEqual(client.inserts[0][1]["notes"]["by_lane"], {})

    def test_dry_run_writes_nothing(self):
        client = self._client()
        out, log = self._go(client, write=False)
        self.assertEqual((out["status"], client.inserts, client.updates), ("ok", [], []))
        self.assertIn("'enrolled': 7", log)

    def test_no_credentials_does_nothing_and_says_why(self):
        log = io.StringIO()
        with patch.object(bot, "_supabase", lambda: None), contextlib.redirect_stdout(log):
            self.assertEqual(bot.run()["status"], "no_supabase")
            self.assertEqual(bot.main([]), 0)
        self.assertIn("no Supabase credentials", log.getvalue())

    def test_before_the_migration_it_does_nothing_and_says_why(self):
        client = self._client()
        real = client.table

        def table(name):
            if name == "lane_outcomes":
                raise RuntimeError("PGRST205 could not find the table public.lane_outcomes")
            return real(name)
        client.table = table
        out, log = self._go(client)
        self.assertEqual((out["status"], client.inserts, client.reads), ("ok", [], []))      # stopped before any read
        self.assertIn("waiting for migration 20261228000300", log)

    def test_a_crash_leaves_a_failed_row_with_the_error_type_only(self):
        client = self._client()
        with patch.object(bot, "work", side_effect=ValueError("4471 Marrowgate Rd")):
            out, log = self._go(client)
        self.assertEqual((out["status"], out["error"]), ("failed", "ValueError"))
        row = client.inserts[0][1]
        self.assertEqual((row["status"], row["error_message"]), ("failed", "ValueError"))
        self.assertNotIn("Marrowgate", json.dumps(row) + log)

    def test_a_staged_read_that_fails_enrolls_nothing_and_ends_nothing(self):
        client = self._client()
        real = client.table

        def table(name):
            if name == "homeowner_requests_staging":
                raise ConnectionError("Zebulon Quarrystone")
            return real(name)
        client.table = table
        out, log = self._go(client)
        saved = [r for t, rows in client.inserts if t == "lane_outcomes" for r in rows]
        self.assertEqual([(r["staging_id"], r["outcome"], r["evidence"], r["open"]) for r in saved],
                         [("d-due", "open", "staged_row_not_read", True)])
        self.assertEqual(out["status"], "ok")
        self.assertNotIn("Zebulon", log + json.dumps(client.inserts))

    def test_registered_after_the_lane_bots_and_never_critical(self):
        names = [n for n, _ in _run_new.NEW_BOTS]
        at = names.index("lane_outcomes")
        for lane_bot in ("nashville_codes", "memphis_codes", "chattanooga_codes", "mtn_cities_codes", "johnson_city_bdsr",
                         "shelby_tax_sale", "montgomery_tax_sale", "cheatham_tax_sale", "court_notices", "probate_pilot_review"):
            self.assertLess(names.index(lane_bot), at, lane_bot)
        self.assertLess(at, names.index("rank_learning"))
        self.assertNotIn("lane_outcomes", _run_new.CRITICAL_BOTS | _run_new.QUICK_REVIEW_BOTS)


# ── the weekly ranking check ─────────────────────────────────────────────

OLD = (TODAY - timedelta(days=150)).isoformat()


def lane_lead(key, lane_class, lane="code", **over):
    row = {"key": key, "lane": lane, "lane_class": lane_class, "bot_source": "chattanooga_codes", "county": "Hamilton",
           "first_ranked_on": OLD, "first_sale_date": None, "sale_date": None, "moved_count": 0, "result": None, "open": False,
           "buyer_kind": None, "has_reader": True, "events": [], "review": "pending", "rejection_reason": None, "contact": False,
           "ranked": {"property_value": 250000, "fit_label": "Code case", "distress_type": "CODE_VIOLATION", "sale_date": None},
           "now": {}}
    row.update(over)
    return row


class RankLearningTests(unittest.TestCase):
    def test_each_lane_tier(self):
        for lead, tier in (
                (lane_lead("a", "good"), "good_lane_ending"),
                (lane_lead("b", "bad"), "bad_lane_ending"),
                (lane_lead("c", "neutral"), "no_recorded_outcome"),
                (lane_lead("d", "unknown"), "no_recorded_outcome"),
                (lane_lead("e", None), "no_recorded_outcome"),
                (lane_lead("f", "something new"), "no_recorded_outcome"),
                (lane_lead("g", "unknown", contact=True), "good_contact"),
                (lane_lead("h", "bad", contact=True), "good_contact"),
                (lane_lead("i", "unknown", review="rejected", rejection_reason="Not a real opportunity"), "bad_rejected"),
                (lane_lead("j", "unknown", review="rejected", rejection_reason="NASHVILLE_CASE_INACTIVE"), "no_recorded_outcome"),
                (lane_lead("k", "unknown", review="rejected", rejection_reason="Parcel no longer on current list"), "no_recorded_outcome"),
                (lane_lead("l", "good", first_ranked_on=(TODAY - timedelta(days=100)).isoformat()), "window_open"),
                (lane_lead("m", "bad", first_ranked_on=(TODAY - timedelta(days=120)).isoformat()), "window_open"),
                (lane_lead("n", "good", first_ranked_on=None), "no_recorded_outcome")):
            self.assertEqual(rl.classify(lead, TODAY), tier, lead["key"])

    def test_nothing_unknown_is_read_as_bad(self):
        leads = [lane_lead(f"u{i}", c) for i, c in enumerate(["unknown", "neutral", None] * 30)]
        notes = rl.analyze(leads, TODAY)
        self.assertEqual(notes["tiers"], {"no_recorded_outcome": 90})
        self.assertEqual((notes["cohort"]["rated"], notes["cohort"]["bad"]), (0, 0))
        self.assertEqual(notes["lanes"], {"code": {"good": 0, "rated": 0, "tracked": 90}})

    def test_lane_leads_are_rated_with_the_same_verdict_rule(self):
        def fit(label):
            return {"ranked": {"property_value": 250000, "fit_label": label, "distress_type": "CODE_VIOLATION", "sale_date": None}}
        leads = ([lane_lead(f"a{i}", "good" if i < 32 else "bad", **fit("Code case, severe")) for i in range(40)]
                 + [lane_lead(f"b{i}", "good" if i < 6 else "bad", lane="tax", **fit("Tax sale")) for i in range(40)]
                 + [lane_lead(f"c{i}", "neutral", **fit("Tax sale")) for i in range(25)])
        notes = rl.analyze(leads, TODAY)
        self.assertEqual((notes["cohort"]["rated"], notes["cohort"]["good"]), (80, 38))
        s = notes["signals"]["fit_label"]
        self.assertEqual((s["verdict"], s["best"], s["worst"]), (rl.PREDICTS, "code case, severe", "tax sale"))
        self.assertEqual(s["groups"]["tax sale"][:2], [6, 40])                 # the 25 neutral endings are not in the rate
        self.assertEqual(notes["lanes"], {"code": {"good": 32, "rated": 40, "tracked": 65}, "tax": {"good": 6, "rated": 40, "tracked": 40}})
        self.assertTrue(any("compare groups inside one lane" in n for n in notes["not_judged"]))
        self.assertIn("code leads from lane outcomes: 65 tracked, 40 rated, 32 good.", rl.render({**notes, "shadow": {"skip": "test"}}))

    def test_without_lane_rows_the_report_says_those_lanes_are_unjudged(self):
        notes = rl.analyze([], TODAY)
        self.assertEqual(notes["lanes"], {})
        self.assertTrue(any("estates, tax sales and code cases: no lane outcome rows were read" in n for n in notes["not_judged"]))

    def _client(self):
        """One finished foreclosure, and lane rows: 3 old enough to rate, one too new."""
        sale = OLD
        client = FakeClient(staging=[
            {"id": sid, "staging_status": "pending", "rejection_reason": None, "mortgage_balance": None, "property_value_source": "assessor",
             "full_name": "Zebulon Quarrystone", "property_address": "4471 Marrowgate Rd", "raw_payload": {"parcel": "PARCEL-ZX-0099"}}
            for sid in ("fc-1", "ln-good", "ln-bad", "ln-neutral", "ln-new")])
        lane_rows = [{"staging_id": sid, "pipeline_lead_key": f"keymark-{sid}", "lane": lane, "bot_source": "chattanooga_codes",
                      "county": "Hamilton County", "first_ranked_on": day, "outcome": outcome, "outcome_class": cls,
                      "observed_on": day, "evidence": "chattanooga:corrected", "open": False}
                     for sid, lane, outcome, cls, day in (
                         ("ln-good", "code", "complied", "good", OLD), ("ln-bad", "tax", "sold_at_tax_sale", "bad", OLD),
                         ("ln-neutral", "code", "case_closed", "neutral", OLD),
                         ("ln-new", "code", "complied", "good", (TODAY - timedelta(days=20)).isoformat()),
                         # Also tracked as a foreclosure: that record wins.
                         ("fc-1", "tax", "sold_at_tax_sale", "bad", OLD))]
        client.tables.update({
            "foreclosure_results": [{"staging_id": "fc-1", "bot_source": "court_notices", "county": "Davidson", "first_sale_date": sale,
                                     "sale_date": sale, "moved_count": 0, "first_ranked_on": OLD, "outcome": "sold_third_party",
                                     "open": False, "buyer": "Zebulon Quarrystone"}],
            "lane_outcomes": lane_rows,
            "lead_opportunities": [{"captured_on": OLD, "rank": i + 1, "staging_id": sid, "bot_source": "chattanooga_codes",
                                    "distress_type": "CODE_VIOLATION", "county": "hamilton", "property_value": 250000,
                                    "fit_label": "Code case", "score": 10, "sale_date": None, "owner_name": "Zebulon Quarrystone"}
                                   for i, sid in enumerate(("ln-good", "ln-bad", "ln-neutral"))],
            "sale_date_events": [], "crm_calls": [], "bot_run_health": []})
        return client

    def _weekly(self, client):
        log = io.StringIO()
        with patch.object(weekly, "_supabase", lambda: client), patch.object(weekly, "PAUSE", 0), contextlib.redirect_stdout(log):
            out = weekly.run(now=NOW)
        return out, log.getvalue()

    def test_the_weekly_step_reads_lane_outcomes(self):
        client = self._client()
        out, log = self._weekly(client)
        self.assertEqual((out["status"], out["fetched"]), ("ok", 5))
        notes = client.inserts[0][1]["notes"]
        self.assertEqual(notes["tiers"], {"bad_lane_ending": 1, "good_lane_ending": 1, "good_sold": 1,
                                          "no_recorded_outcome": 1, "window_open": 1})
        self.assertEqual(notes["cohort"]["rated"], 3)
        self.assertEqual(notes["lanes"], {"code": {"good": 1, "rated": 1, "tracked": 3}, "tax": {"good": 0, "rated": 1, "tracked": 1}})
        self.assertEqual(notes["signals"]["fit_label"]["groups"]["code case"][:2], [1, 2])     # their first ranked day rows were read
        lane_reads = [r for r in client.reads if r["table"] == "lane_outcomes"]
        self.assertEqual([r["select"] for r in lane_reads], ["staging_id,lane,bot_source,county,first_ranked_on,outcome_class"])
        # Sale date events are asked for foreclosures only.
        events = [r for r in client.reads if r["table"] == "sale_date_events"]
        self.assertEqual([f[2] for r in events for f in r["filters"] if f[0] == "in"], [["fc-1"]])
        for marker in MARKERS:
            self.assertNotIn(marker, json.dumps(notes) + log)

    def test_before_the_lane_table_exists_the_weekly_step_goes_on_and_says_so(self):
        client = self._client()
        real = client.table

        def table(name):
            if name == "lane_outcomes":
                raise RuntimeError("PGRST205 could not find the table public.lane_outcomes")
            return real(name)
        client.table = table
        out, _ = self._weekly(client)
        notes = client.inserts[0][1]["notes"]
        self.assertEqual((out["status"], notes["tiers"], notes["lanes"]), ("ok", {"good_sold": 1}, {}))
        self.assertTrue(any(n.startswith("not read this run: lane outcomes") and "not available yet" in n for n in notes["not_judged"]))


if __name__ == "__main__":
    unittest.main()
