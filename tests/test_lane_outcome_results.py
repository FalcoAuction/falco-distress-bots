"""How a closed Nashville code case closed, and the one-time reread of cases
recorded closed before the result was read.

Every person, address, parcel, case number and id in here is invented.
"""

import contextlib
import io
import json
import os
import unittest
from datetime import date, datetime, timezone
from unittest.mock import patch

os.environ["NEXT_PUBLIC_SUPABASE_URL"] = ""
os.environ["SUPABASE_SERVICE_ROLE_KEY"] = ""

from src.bots import _lane_outcomes as rules  # noqa: E402
from src.bots import lane_outcomes_bot as bot  # noqa: E402
from tests._fake_supabase import FakeClient  # noqa: E402

TODAY = date(2027, 6, 14)
NOW = datetime(2027, 6, 14, 15, 0, tzinfo=timezone.utc)     # 10 am Central
MARKERS = ("Zebulon Quarrystone", "4471 Marrowgate", "PARCEL-ZX-0099", "CASEMARK-7781")

COMPLIED = {"Violation Resolved": "violation_resolved", "PS - Resolved without Legal Action": "resolved_no_legal_action",
            "Compliant": "compliant"}
NEUTRAL = {"PS - Dismissal with Just Cost": "dismissed_with_costs", "PS - Dismissal with Fine & Just Cost": "dismissed_with_fine",
           "PS - Dismissed No Service": "dismissed_no_service", "PS - Non-Suit": "non_suit", "PS - Paid": "paid",
           "PS - Retire": "retired", "Admin Close": "admin_close", "HUB Transferred": "transferred_elsewhere",
           "Not Compliant": "not_compliant", "PS - Mandatory Injunction": "court_order",
           "PS - Mandatory Injunction plus fine": "court_order", "PS - Show Cause / Contempt Order": "court_order",
           "PS - Writ of Attachment": "court_order"}
# Seen on closed cases, or possible, with no plain meaning: closed, reason unknown.
UNMAPPED = ("DONE", "Action Completed", "PS - Resolved Default", "PS - Resolved Other", "PS - Violation Exists - Further Action",
            "PS - Dismissed No Service Violation Exst", "PS - Continuance", "Served", "Abate Violation/s Found",
            "Demolished by Zebulon Quarrystone", "4471 Marrowgate Rd")


def closed(result, status="inactive"):
    return rules.ending("nashville", {"st": status, "day": "2027-06-10", "res": result})


class NashvilleResultTests(unittest.TestCase):
    def test_every_mapped_result(self):
        self.assertEqual({k.lower() for k in {**COMPLIED, **NEUTRAL}}, set(rules.NASHVILLE_RESULTS))     # the whole table
        for result, label in COMPLIED.items():
            self.assertEqual(closed(result), ("complied", f"nashville:{label}", "2027-06-10"), result)
        for result, label in NEUTRAL.items():
            self.assertEqual(closed(result), ("case_closed", f"nashville:{label}", "2027-06-10"), result)
        self.assertEqual((rules.CLASS["complied"], rules.CLASS["case_closed"]), ("good", "neutral"))

    def test_case_and_spacing_do_not_matter(self):
        self.assertEqual(closed("  violation   RESOLVED ")[:2], ("complied", "nashville:violation_resolved"))

    def test_unmapped_results_stay_neutral_and_their_text_is_not_kept(self):
        for result in UNMAPPED:
            got = closed(result)
            self.assertEqual(got, ("case_closed", "nashville:inactive_other", "2027-06-10"), result)
            self.assertEqual(rules.CLASS[got[0]], "neutral")
        for marker in MARKERS:
            self.assertNotIn(marker, json.dumps([closed(r) for r in UNMAPPED]))

    def test_no_result_reads_as_before(self):
        for result in (None, "", "   "):
            self.assertEqual(closed(result), ("case_closed", "nashville:inactive", "2027-06-10"))
        self.assertEqual(rules.ending("nashville", {"st": "inactive", "day": "2027-06-10"})[1], rules.NASHVILLE_UNREAD)

    def test_a_result_never_closes_a_case_the_city_shows_open(self):
        for status in ("open", "not_found", "identity_mismatch", "ambiguous_case", "unrecognized", None):
            for result in ("Violation Resolved", "Compliant", "PS - Paid"):
                self.assertEqual(closed(result, status)[0], "open", (status, result))

    def test_nothing_is_classed_bad_and_every_outcome_is_one_the_table_allows(self):
        # The check constraint in site migration 20261228000300, for code rows.
        allowed = {"open", "complied", "case_closed", "request_closed", "docket_removed", "not_a_case"}
        outcomes = {outcome for outcome, _ in rules.NASHVILLE_RESULTS.values()}
        self.assertEqual(outcomes, {"complied", "case_closed"})
        self.assertTrue(outcomes <= allowed)
        self.assertEqual(set(rules.VOCABULARY["code"]), allowed)
        self.assertNotIn("bad", {rules.CLASS[o] for o in rules.VOCABULARY["code"]})
        for _, label in rules.NASHVILLE_RESULTS.values():
            self.assertRegex(f"nashville:{label}", r"^[a-z0-9_:.]{1,60}$")              # the table's evidence check
        for code in (rules.NASHVILLE_UNREAD, rules.NASHVILLE_NO_RESULT, rules.NASHVILLE_NOT_CLOSED_NOW, "nashville:inactive_other"):
            self.assertRegex(code, r"^[a-z0-9_:.]{1,60}$")

    def test_memphis_is_unchanged(self):
        # No Memphis resolution code is defined anywhere in this repo, so none is read.
        self.assertNotIn("resolution", rules.SELECT["memphis"])
        got = rules.ending("memphis", {"st": "terminal_request", "day": "2027-06-10", "res": "VOM"})
        self.assertEqual(got, ("case_closed", "memphis:terminal_request", "2027-06-10"))

    def test_the_result_is_one_more_path_on_the_same_select(self):
        select = rules.SELECT["nashville"]
        self.assertEqual(select.count("nashville_codes_review"), 3)
        self.assertIn("res:raw_payload->nashville_codes_review->>last_activity_result", select.split(","))
        for part in select.split(","):
            self.assertNotIn(part, ("raw_payload", "*"))


def tracked(sid, **over):
    row = rules.enrolled({"staging_id": sid, "bot_source": "nashville_codes", "county": "Davidson County",
                          "captured_on": "2027-05-01"}, "code", f"key-{sid}", date(2027, 5, 1))
    row.update(outcome="case_closed", outcome_class="neutral", observed_on="2027-05-20", evidence=rules.NASHVILLE_UNREAD,
               open=False, last_checked_on="2027-05-20", next_check_on=None)
    row.update(over)
    return row


class RereadTests(unittest.TestCase):
    def test_a_reread_says_how_it_closed_and_keeps_the_ending(self):
        row = rules.reread(tracked("a"), {"st": "inactive", "day": "2027-06-13", "res": "Violation Resolved"}, TODAY)
        self.assertEqual((row["outcome"], row["outcome_class"], row["evidence"]), ("complied", "good", "nashville:violation_resolved"))
        self.assertEqual((row["observed_on"], row["open"], row["next_check_on"], row["first_ranked_on"]),
                         ("2027-05-20", False, None, "2027-05-01"))                  # the ending's own day stays
        self.assertEqual(row["last_checked_on"], TODAY.isoformat())
        row = rules.reread(tracked("b"), {"st": "inactive", "day": "2027-06-13", "res": "PS - Paid"}, TODAY)
        self.assertEqual((row["outcome"], row["outcome_class"], row["evidence"]), ("case_closed", "neutral", "nashville:paid"))

    def test_every_answer_but_a_failed_read_takes_the_row_out_of_the_queue(self):
        for seen, evidence in (({"st": "inactive", "res": None}, rules.NASHVILLE_NO_RESULT),
                               ({"st": "inactive", "res": "Zebulon Quarrystone"}, "nashville:inactive_other"),
                               ({"st": "open", "res": "PS - Continuance"}, rules.NASHVILLE_NOT_CLOSED_NOW),
                               ({"st": None, "res": None}, rules.NASHVILLE_NOT_CLOSED_NOW)):
            row = rules.reread(tracked("a"), {"day": "2027-06-13", **seen}, TODAY)
            self.assertEqual((row["outcome"], row["outcome_class"], row["open"], row["evidence"]),
                             ("case_closed", "neutral", False, evidence))             # never reopened
            self.assertNotEqual(row["evidence"], rules.NASHVILLE_UNREAD)
            self.assertEqual(rules.reread(row, {"st": "inactive", "res": "Violation Resolved"}, TODAY), row)   # once only
        unread = tracked("a")
        self.assertIs(rules.reread(unread, None, TODAY), unread)                      # not read: tried again

    def test_only_unread_closed_nashville_rows_are_touched(self):
        seen = {"st": "inactive", "day": "2027-06-13", "res": "Violation Resolved"}
        for other in (tracked("a", bot_source="memphis_codes"), tracked("b", outcome="complied", outcome_class="good"),
                      tracked("c", evidence="nashville:paid"), tracked("d", evidence=None),
                      tracked("e", outcome="open", outcome_class="unknown", open=True, observed_on=None),
                      tracked("f", outcome="request_closed")):
            self.assertIs(rules.reread(other, seen, TODAY), other)


def staged_row(sid, result, status="inactive", source="nashville_codes"):
    return {"id": sid, "pipeline_lead_key": f"key-{sid}", "bot_source": source, "distress_type": "CODE_VIOLATION",
            "full_name": "Zebulon Quarrystone", "property_address": "4471 Marrowgate Rd",
            "raw_payload": {"parcel": "PARCEL-ZX-0099", "nashville_codes_review": {
                "status": status, "checked_on": "2027-06-13", "last_activity_result": result,
                "case_number": "CASEMARK-7781", "property_address": "4471 Marrowgate Rd"}},
            "phone_metadata": {}}


class RereadRunTests(unittest.TestCase):
    def _client(self, n=5):
        results = ["Violation Resolved", "PS - Paid", None, "Demolished by Zebulon Quarrystone", "Compliant"]
        staging = [staged_row(f"r{i}", results[i % len(results)]) for i in range(n)]
        staging.append(staged_row("new", "Violation Resolved"))
        client = FakeClient(staging=staging)
        rows = [tracked(f"r{i}") for i in range(n)]
        rows += [tracked("today", last_checked_on=TODAY.isoformat()),                 # closed on this very run day
                 tracked("memphis", bot_source="memphis_codes", evidence="memphis:terminal_request"),
                 tracked("said", evidence="nashville:paid"), tracked("fixed", outcome="complied", outcome_class="good")]
        client.tables.update({
            "lane_outcomes": rows, "bot_run_health": [],
            "lead_opportunities": [{"captured_on": "2027-06-14", "rank": 1, "staging_id": "new", "bot_source": "nashville_codes",
                                    "distress_type": "CODE_VIOLATION", "county": "Davidson County"}]})
        return client

    def _go(self, client, **kw):
        log = io.StringIO()
        with patch.object(bot, "_supabase", lambda: client), patch.object(bot, "PAUSE", 0), contextlib.redirect_stdout(log):
            out = bot.run(now=NOW, **kw)
        return out, log.getvalue()

    def _saved(self, client):
        return {r["staging_id"]: r for table, rows in client.inserts if table == "lane_outcomes" for r in rows}

    def test_a_run_rereads_closed_cases_in_the_same_keyed_read(self):
        client = self._client()
        out, log = self._go(client)
        self.assertEqual(out["status"], "ok")
        saved = self._saved(client)
        self.assertEqual({sid: (r["outcome"], r["outcome_class"], r["evidence"], r["open"], r["observed_on"]) for sid, r in saved.items()}, {
            "new": ("complied", "good", "nashville:violation_resolved", False, "2027-06-13"),      # a new case uses the result at once
            "r0": ("complied", "good", "nashville:violation_resolved", False, "2027-05-20"),
            "r1": ("case_closed", "neutral", "nashville:paid", False, "2027-05-20"),
            "r2": ("case_closed", "neutral", "nashville:inactive_no_result", False, "2027-05-20"),
            "r3": ("case_closed", "neutral", "nashville:inactive_other", False, "2027-05-20"),
            "r4": ("complied", "good", "nashville:compliant", False, "2027-05-20"),
        })
        # One request for the queue, and one staged request for the new lead and all five rereads together.
        queue = [r for r in client.reads if r["table"] == "lane_outcomes" and ("eq", "evidence", rules.NASHVILLE_UNREAD) in r["filters"]]
        self.assertEqual(len(queue), 1)
        self.assertIn(("eq", "bot_source", "nashville_codes"), queue[0]["filters"])
        self.assertIn(("eq", "outcome", "case_closed"), queue[0]["filters"])
        staged = client.staging_reads()
        self.assertEqual(len(staged), 1)
        self.assertEqual(staged[0]["select"], rules.SELECT["nashville"])
        self.assertEqual([f[:2] for f in staged[0]["filters"]], [("in", "id")])
        self.assertEqual(sorted(staged[0]["filters"][0][2]), ["new", "r0", "r1", "r2", "r3", "r4"])
        self.assertEqual(client.heavy_ids("raw_payload"), [])
        self.assertEqual((client.updates, client.rpcs), ([], []))
        notes = [rows for table, rows in client.inserts if table == "bot_run_health"][0]["notes"]
        self.assertEqual((notes["result_reread"], notes["reread_to_complied"]), (5, 2))
        # A reread is not a new ending: the run's counts are of the new lead only.
        self.assertEqual((notes["ended"], notes["by_lane"]), (1, {"code": {"complied": 1}}))
        for marker in MARKERS:
            self.assertNotIn(marker, json.dumps(notes) + log + json.dumps(list(saved.values())))

    def test_the_reread_is_capped_a_run_and_finishes_over_later_runs(self):
        client = self._client(n=12)
        with patch.object(bot, "REREAD_CAP", 4):
            self._go(client)
            first = self._saved(client)
            self.assertEqual(len([s for s in first if s.startswith("r")]), 4)
            self.assertLessEqual(len(client.staging_reads()), 1)
            # Save the first run, then run again: the next four, never the same ones.
            by_id = {r["staging_id"]: r for r in client.tables["lane_outcomes"]}
            by_id.update(first)
            client.tables["lane_outcomes"] = list(by_id.values())
            client.inserts.clear()
            self._go(client)
            second = self._saved(client)
        self.assertEqual(len(second), 4)
        self.assertFalse(set(first) & set(second))

    def test_many_rereads_stay_in_batches_of_ids_never_one_request_a_row(self):
        client = self._client(n=250)
        with patch.object(bot, "REREAD_CAP", 250):
            self._go(client)
        staged = client.staging_reads()
        self.assertEqual(len(staged), 3)                                              # 251 ids, 100 a request
        for read in staged:
            self.assertLessEqual(len(read["filters"][0][2]), bot.ID_BATCH)

    def test_a_cap_of_zero_switches_the_reread_off(self):
        client = self._client()
        with patch.object(bot, "REREAD_CAP", 0):
            self._go(client)
        self.assertEqual(sorted(self._saved(client)), ["new"])

    def test_a_staged_read_that_fails_leaves_the_rows_in_the_queue(self):
        client = self._client()
        real = client.table

        def table(name):
            if name == "homeowner_requests_staging":
                raise ConnectionError("Zebulon Quarrystone")
            return real(name)
        client.table = table
        out, log = self._go(client)
        self.assertEqual((out["status"], self._saved(client)), ("ok", {}))
        self.assertNotIn("Zebulon", log + json.dumps(client.inserts))

    def test_dry_run_writes_nothing(self):
        client = self._client()
        _, log = self._go(client, write=False)
        self.assertEqual((client.inserts, client.updates), ([], []))
        self.assertIn("'result_reread': 5", log)


if __name__ == "__main__":
    unittest.main()
