"""Morning brief: the email text, what changed since the last brief, light reads."""
import contextlib
import io
import os
import unittest
from datetime import datetime, timezone
from unittest.mock import patch

os.environ["NEXT_PUBLIC_SUPABASE_URL"] = ""
os.environ["SUPABASE_SERVICE_ROLE_KEY"] = ""

from src.bots import _base
from src.bots import morning_brief as mb
from tests._fake_supabase import FakeClient as BaseFakeClient


class FakeClient(BaseFakeClient):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.tables["pretrace_context_state"] = [{"singleton": True, "generation": 0}]

NOW = datetime(2026, 12, 1, 12, 30, tzinfo=timezone.utc)     # Tue Dec 1, 6:30 am Central
EM_DASH = "—"


def staged(sid, owner, address, lane="pre_foreclosure", deadline=None, queue=None, route="first_trace_review",
           reason="A dated sale notice names this owner.", check_reason="", fact="", codes=None, slug=None):
    raw = {"pilot_review": {"route": route, "lane": lane, "route_reason": reason,
                            "owner_group_key": f"tn|davidson|P:{owner.split()[-1].upper()} {owner[0]}",
                            "property_key": f"tn|davidson|a:{address.upper()}",
                            "decider": {"name": owner}, "asset": {"address": address},
                            "economics": {"deadline": deadline}, "event": {"what": "x" * 500}},
           "big_blob": "y" * 2000}
    if queue:
        raw["pretrace_check"] = {"queue": queue, "reason": check_reason, "fact_to_verify": fact, "deadline": deadline,
                                 "codes": codes or [], "material": {"z": "z" * 500},
                                 "version": "pretrace-check-2", "context_generation": 0,
                                 "checked_on": "2026-12-01", "recheck_on": "2026-12-02"}
    return {"id": sid, "county": "Davidson", "full_name": owner, "owner_name_records": owner.upper(),
            "property_address": f"{address}, Nashville, TN 37206", "pipeline_lead_key": slug or f"slug-{sid}",
            "raw_payload": raw, "phone_metadata": {"heavy": "w" * 2000}}


def fixture():
    rows = [
        staged("a1", "Ann Reed", "101 Oak St", deadline="2026-12-03", queue="trace_now"),
        staged("a2", "Bob Stone", "202 Elm Ave", lane="tax", deadline="2026-12-10", queue="verify_first",
               check_reason="The county owner record was last read 40 days ago.", fact="Who the county lists as owner today."),
        staged("a3", "Cara Diaz", "303 Pine Rd", deadline="2026-12-05", queue="remove", codes=["runway_too_short"],
               check_reason=f"4 day(s) left before 2026-12-05 {EM_DASH} under the 10-day minimum."),
        staged("a4", "Dan Moss", "404 Ash Ct", lane="probate", deadline="2027-01-20", queue="trace_now"),
        staged("a5", "Eve Hart", "505 Fir Ln", lane="land", queue="trace_now", reason="Vacant tract, taxes two years behind."),
        staged("b1", "Gone Away", "909 Left St", route="research_hold", reason="The sale was cancelled per the trustee."),
        staged("z9", "Not Pilot", "1 Other St", route="removed"),
    ]
    client = FakeClient(staging=rows)
    client.tables["bot_run_health"] = [
        {"id": 1, "bot_source": "morning_brief", "status": "ok", "started_at": "2026-11-30T12:30:00+00:00",
         "notes": {"brief": 1, "day": "2026-11-30",
                   "cards": {"a1": ["t", "2026-12-03"], "a2": ["t", "2026-12-10"], "a3": ["r", "2026-12-05"],
                             "a4": ["t", "2026-12-16"], "b1": ["t", "2026-12-09"]}}},
        {"id": 2, "bot_source": "pretrace_check", "status": "ok", "started_at": "2026-11-30T22:10:00+00:00",
         "finished_at": "2026-11-30T22:14:00+00:00"},
        {"id": 3, "bot_source": "mackie_wolf", "status": "failed", "started_at": "2026-11-30T21:05:00+00:00"},
        {"id": 4, "bot_source": "tn_probate", "status": "timed_out", "started_at": "2026-12-01T12:05:00+00:00"},
        {"id": 5, "bot_source": "old_fail", "status": "failed", "started_at": "2026-11-20T12:05:00+00:00"},
    ]
    client.tables["dialer_lead_workflow"] = [
        {"listing_slug": "slug-a1", "status": "attempting_contact", "next_action": "call", "next_action_at": "2026-11-28T15:00:00+00:00"},
        {"listing_slug": "slug-a4", "status": "rpc_made", "next_action": "wait_callback", "next_action_at": "2026-12-01T20:00:00+00:00"},
        {"listing_slug": "slug-a5", "status": "closed_lost", "next_action": "call", "next_action_at": "2026-11-25T15:00:00+00:00"},
        {"listing_slug": "slug-a2", "status": "attempting_contact", "next_action": "call", "next_action_at": "2026-12-04T15:00:00+00:00"},
    ]
    # rank is not a count: some rows are numbered in a range of their own.
    client.tables["lead_opportunities"] = ([{"captured_on": "2026-11-30", "rank": n} for n in range(1, 900)]
                                           + [{"captured_on": "2026-12-01", "rank": n} for n in range(1, 1101)]
                                           + [{"captured_on": "2026-12-01", "rank": 100000 + n} for n in range(44)])
    return client


def compose(client, now=NOW):
    return mb.MorningBriefBot().compose(mb.Meter(client), now)


def section(text, title):
    """Lines of one section, by its heading."""
    out, on = [], False
    for line in text.splitlines():
        if line == title:
            on = True
        elif on and not line:
            break
        elif on:
            out.append(line)
    return out


class BriefText(unittest.TestCase):
    def setUp(self):
        self.client = fixture()
        self.built = compose(self.client)
        self.text = self.built["text"]

    def test_subject_and_headline(self):
        self.assertEqual(self.built["subject"], "FALCO brief Tue Dec 1: 2 deadlines this week, 2 callbacks today")
        lines = self.text.splitlines()
        self.assertEqual(lines[0], "FALCO brief Tue Dec 1")
        self.assertEqual(lines[2], "3 owners worth tracing now. 2 deadlines in the next 7 days. 2 callbacks due today.")
        self.assertEqual(lines[-1], "Worklist: falco.llc/crm/leads/pilot")
        self.assertNotIn("http", self.text)

    def test_callbacks(self):
        self.assertEqual(section(self.text, "CALL BACK TODAY"), [
            "- ANN REED, 101 Oak St, Nashville: call (3 days overdue)",
            "- DAN MOSS, 404 Ash Ct, Nashville: wait for callback (due today)"])

    def test_changes(self):
        self.assertEqual(section(self.text, "CHANGED SINCE YESTERDAY"), [
            "Now worth tracing:",
            "- Eve Hart, 505 Fir Ln, Nashville. Vacant tract, taxes two years behind.",
            "No longer worth tracing:",
            "- Bob Stone, 202 Elm Ave, Nashville. Now verify one fact first. The county owner record was last read 40 days ago.",
            "- Gone Away, 909 Left St, Nashville. Moved back to research. The sale was cancelled per the trustee.",
            "Sale dates moved:",
            "- Dan Moss, 404 Ash Ct, Nashville: postponed from Wed Dec 16 to Wed Jan 20"])

    def test_deadlines(self):
        self.assertEqual(section(self.text, "DEADLINES IN THE NEXT 14 DAYS"), [
            "- Thu Dec 3, 2 days left: Ann Reed, 101 Oak St, Nashville. Foreclosure sale. Worth tracing now.",
            "- Sat Dec 5, 4 days left: Cara Diaz, 303 Pine Rd, Nashville. Foreclosure sale. Too close to sale.",
            "- Thu Dec 10, 9 days left: Bob Stone, 202 Elm Ave, Nashville. Delinquent tax sale. Verify one fact first."])

    def test_verify_and_pipeline(self):
        self.assertEqual(section(self.text, "VERIFY ONE FACT FIRST"),
                         ["- Bob Stone, 202 Elm Ave, Nashville: Who the county lists as owner today."])
        self.assertEqual(section(self.text, "PIPELINE"), [
            "Last run: finished Mon Nov 30 4:14 pm Central, final step ok.",
            "2 bots failed or timed out in the last 24 hours: tn_probate, mackie_wolf",
            "Ranked list: 1,144 leads"])
        ranked = [r for r in self.client.reads if r["table"] == "lead_opportunities"]
        self.assertEqual([r["rows"] for r in ranked], [1, 1])      # counted by the database, not downloaded
        self.assertNotIn("rank", ",".join(r["select"] for r in ranked))

    def test_plain_words_only(self):
        for word in ("first_trace_review", "trace_now", "verify_first", "pilot_review", "pretrace", EM_DASH):
            self.assertNotIn(word, self.text)
            self.assertNotIn(word, self.built["subject"])

    def test_state_is_small(self):
        state = self.built["state"]
        self.assertEqual(state["cards"], {"a1": ["t", "2026-12-03"], "a2": ["v", "2026-12-10"], "a3": ["r", "2026-12-05"],
                                          "a4": ["t", "2027-01-20"], "a5": ["t", ""]})
        self.assertEqual(state["day"], "2026-12-01")

    def test_reads_are_light(self):
        self.assertLessEqual(len(self.client.reads), 11)
        for read in self.client.reads:
            parts = [p.strip() for p in read["select"].split(",")]
            self.assertNotIn("*", read["select"], read)
            if read["table"] != "bot_run_health":
                self.assertNotIn("notes", parts)
            for whole in ("raw_payload", "phone_metadata", "pilot_review:raw_payload->pilot_review",
                          "raw_payload->pilot_review", "raw_payload->pretrace_check"):
                self.assertNotIn(whole, parts, read)
        self.assertEqual(self.client.heavy_ids("raw_payload"), [])
        self.assertEqual(self.client.heavy_ids("phone_metadata"), [])
        staging = self.client.staging_reads()
        # Cards by the indexed route filter, departed rows and callback names by key: never an open scan.
        self.assertEqual([f[:2] for f in staging[0]["filters"]], [("eq", "raw_payload->pilot_review->>route")])
        self.assertEqual(staging[0]["filters"][0][2], "first_trace_review")
        self.assertEqual(staging[1]["filters"], [("in", "id", ["a2", "a5", "b1"])])
        self.assertEqual(staging[2]["filters"][0][:2], ("in", "pipeline_lead_key"))
        self.assertEqual(len(staging), 3)
        self.assertNotIn("z9", [i for r in staging for i in r["ids"]])
        self.assertEqual(self.client.updates, [])
        self.assertEqual(self.client.inserts, [])


class Changes(unittest.TestCase):
    def test_no_previous_state(self):
        client = fixture()
        client.tables["bot_run_health"] = [r for r in client.tables["bot_run_health"] if r["bot_source"] != "morning_brief"]
        text = compose(client)["text"]
        self.assertEqual(section(text, "CHANGED SINCE YESTERDAY"), ["First brief, nothing to compare."])
        self.assertEqual(len(client.staging_reads()), 2)      # nothing to look up by id

    def test_failed_brief_rows_are_not_a_baseline(self):
        client = fixture()
        for r in client.tables["bot_run_health"]:
            if r["bot_source"] == "morning_brief":
                r["status"] = "failed"
        self.assertIn("First brief, nothing to compare.", compose(client)["text"])

    def test_nothing_changed(self):
        client = fixture()
        state = compose(client)["state"]
        client.tables["bot_run_health"][0]["notes"] = state
        self.assertEqual(section(compose(client)["text"], "CHANGED SINCE YESTERDAY"), ["No changes."])

    def test_older_baseline_is_named(self):
        client = fixture()
        client.tables["bot_run_health"][0]["notes"]["day"] = "2026-11-27"
        self.assertEqual(section(compose(client)["text"], "CHANGED SINCE YESTERDAY")[0], "Compared with the last brief, Fri Nov 27.")

    def test_row_deleted_since(self):
        client = fixture()
        client.tables["bot_run_health"][0]["notes"]["cards"]["gone"] = ["t", ""]
        self.assertIn("- A record that is no longer in the database.", compose(client)["text"])


class Sections(unittest.TestCase):
    def test_empty_sections_are_omitted(self):
        client = FakeClient(staging=[staged("a5", "Eve Hart", "505 Fir Ln", lane="land", queue="trace_now")])
        text = compose(client)["text"]
        for title in ("CALL BACK TODAY", "DEADLINES IN THE NEXT 14 DAYS", "VERIFY ONE FACT FIRST"):
            self.assertNotIn(title, text)
        self.assertIn("1 owner worth tracing now. 0 deadlines in the next 7 days. 0 callbacks due today.", text)
        self.assertIn("Last run: no record found.", text)
        self.assertIn("No bots failed or timed out in the last 24 hours.", text)
        self.assertIn("Ranked list: no snapshot found", text)

    def test_deadline_cap(self):
        rows = [staged(f"d{n:02d}", f"Owner{n:02d} Person{n:02d}", f"{n} Main St", deadline="2026-12-08", queue="trace_now")
                for n in range(27)]
        got = section(compose(FakeClient(staging=rows))["text"], "DEADLINES IN THE NEXT 14 DAYS")
        self.assertEqual(len(got), 21)
        self.assertEqual(got[-1], "and 7 more")
        self.assertTrue(got[0].startswith("- Tue Dec 8, 7 days left: Owner00 Person00, 0 Main St, Nashville."))

    def test_verify_cap_and_failed_names_cap(self):
        rows = [staged(f"v{n:02d}", f"Owner{n:02d} Person{n:02d}", f"{n} Main St", queue="verify_first", fact="One fact.")
                for n in range(13)]
        client = FakeClient(staging=rows)
        client.tables["bot_run_health"] = [{"id": n, "bot_source": f"bot_{n:02d}", "status": "failed",
                                            "started_at": f"2026-12-01T10:{n:02d}:00+00:00"} for n in range(11)]
        text = compose(client)["text"]
        got = section(text, "VERIFY ONE FACT FIRST")
        self.assertEqual((len(got), got[-1]), (11, "and 3 more"))
        line = next(x for x in text.splitlines() if x.startswith("11 bots failed"))
        self.assertEqual(line.count("bot_"), 8)
        self.assertTrue(line.endswith("and 3 more"))

    def test_change_reasons_are_read_only_for_printed_lines(self):
        rows = [staged(f"n{n:02d}", f"Owner{n:02d} Person{n:02d}", f"{n} Main St", queue="trace_now") for n in range(14)]
        client = FakeClient(staging=rows)
        client.tables["bot_run_health"] = [{"id": 1, "bot_source": "morning_brief", "status": "ok", "started_at": "2026-11-30T12:30:00+00:00",
                                            "notes": {"brief": 1, "day": "2026-11-30", "cards": {f"x{n:02d}": ["t", ""] for n in range(13)}}}]
        got = section(compose(client)["text"], "CHANGED SINCE YESTERDAY")
        self.assertEqual(got[11], "and 4 more")
        self.assertEqual(got[-1], "and 3 more")
        self.assertEqual(len(client.staging_reads()[1]["filters"][0][2]), 20)

    def test_same_property_staged_twice_prints_once(self):
        rows = [staged("s1", "Ann Reed", "101 Oak St", deadline="2026-12-08", queue="trace_now"),
                staged("s2", "Ann Reed", "101 Oak St", deadline="2026-12-08", queue="verify_first", fact="One fact.")]
        text = compose(FakeClient(staging=rows))["text"]
        self.assertEqual(section(text, "DEADLINES IN THE NEXT 14 DAYS"),
                         ["- Tue Dec 8, 7 days left: Ann Reed, 101 Oak St, Nashville. Foreclosure sale. Verify one fact first."])

    def test_owner_count_groups_like_the_worklist(self):
        from src.bots._pilot_review import dedupe_worklist

        def card(sid, key, queue="trace_now", county="shelby"):
            row = staged(sid, "Tyrone Byrd", f"{sid} Oak St", queue=queue)
            row["raw_payload"]["pilot_review"]["owner_group_key"] = key and f"tn|{county}|{key}"
            return row
        rows = [card("g1", "P:BYRD T"), card("g2", "P:BYRD B+P:BYRD T"),          # alone, and with a spouse: one group
                card("g3", "P:BYRD B"),                                           # joined through the spouse
                card("g4", "P:BYRD T", county="knox"),                            # same name, another county
                card("g5", None), card("g6", None),                               # unknown owners never merge
                card("g7", "P:COLE A"), card("g8", "P:COLE A", queue="verify_first"),
                card("g9", "P:DOE J", queue="remove")]
        text = compose(FakeClient(staging=rows))["text"]
        self.assertIn("5 owners worth tracing now.", text)
        stored = [r["raw_payload"]["pilot_review"] for r in rows if r["raw_payload"]["pretrace_check"]["queue"] == "trace_now"]
        self.assertEqual(len(dedupe_worklist(stored)), 5)

    def test_same_owner_on_two_parcels_counts_once(self):
        rows = [staged("p1", "Ann Reed", "101 Oak St", queue="trace_now"), staged("p2", "Ann Reed", "102 Oak St", queue="trace_now")]
        self.assertIn("1 owner worth tracing now.", compose(FakeClient(staging=rows))["text"])

    def test_central_time(self):
        self.assertEqual(mb.central(datetime(2026, 12, 1, 12, 30, tzinfo=timezone.utc)).hour, 6)
        self.assertEqual(mb.central(datetime(2026, 7, 1, 12, 30, tzinfo=timezone.utc)).hour, 7)
        self.assertEqual(mb.day_text("2026-12-01"), "Tue Dec 1")


class FreshnessTests(unittest.TestCase):
    def test_expired_future_old_version_or_old_context_cannot_recommend_spend(self):
        for changed in ({"recheck_on": "2026-12-01"}, {"checked_on": "2026-12-02"},
                        {"version": "pretrace-check-1"}, {"context_generation": 9},
                        {"checked_on": "invalid"}, {"recheck_on": None}):
            with self.subTest(changed=changed):
                row = staged("x", "Ann Reed", "101 Oak St", queue="trace_now")
                row["raw_payload"]["pretrace_check"].update(changed)
                client = FakeClient(staging=[row])
                built = compose(client)
                self.assertIn("0 owners worth tracing now.", built["text"])
                self.assertIn("Rerun the final check", built["text"])

    def test_unread_context_cannot_recommend_spend(self):
        client = FakeClient(staging=[staged("x", "Ann Reed", "101 Oak St", queue="trace_now")])
        client.tables["pretrace_context_state"] = []
        self.assertEqual(mb.read_cards(client, NOW)[0]["queue"], "verify_first")

    def test_concurrent_hold_change_invalidates_brief_snapshot(self):
        client = FakeClient(staging=[staged("x", "Ann Reed", "101 Oak St", queue="trace_now")])
        original, reads = client.table, []

        def table(name):
            if name == "pretrace_context_state":
                reads.append(name)
                if len(reads) == 2:
                    client.tables[name][0]["generation"] = 1
            return original(name)

        client.table = table
        self.assertEqual(mb.read_cards(client, NOW)[0]["queue"], "verify_first")


class _Broken:
    def table(self, name):
        raise ConnectionError("upstream timed out")


class Running(unittest.TestCase):
    def run_bot(self, client, dry_run, key="re_test", public=""):
        sent = []
        out = io.StringIO()
        with patch.object(mb, "_supabase", return_value=client), patch.object(_base, "_supabase", return_value=client), \
                patch.object(mb._alert, "send_email", side_effect=lambda s, t: sent.append((s, t)) or bool(key)), \
                patch.dict(os.environ, {"RESEND_API_KEY": key, "GITHUB_ACTIONS": public}), \
                contextlib.redirect_stdout(out), contextlib.redirect_stderr(io.StringIO()):
            result = mb.MorningBriefBot().run(dry_run=dry_run, now=NOW)
        return result, sent, out.getvalue()

    def test_dry_run_sends_and_stores_nothing(self):
        client = fixture()
        result, sent, printed = self.run_bot(client, dry_run=True)
        self.assertEqual(sent, [])
        self.assertEqual((client.inserts, client.updates), ([], []))
        self.assertIn("FALCO brief Tue Dec 1", printed)
        self.assertNotIn(EM_DASH, printed)
        self.assertEqual(result["status"], "dry_run")

    def test_sent_brief_stores_state(self):
        client = fixture()
        result, sent, _ = self.run_bot(client, dry_run=False)
        self.assertEqual(len(sent), 1)
        self.assertNotIn(EM_DASH, sent[0][0] + sent[0][1])
        (table, row), = client.inserts
        self.assertEqual((table, row["bot_source"], row["status"]), ("bot_run_health", "morning_brief", "ok"))
        self.assertEqual(sorted(row["notes"]["cards"]), ["a1", "a2", "a3", "a4", "a5"])
        self.assertEqual(result["status"], "ok")

    def test_a_public_job_emails_the_brief_but_never_prints_it(self):
        _, sent, private = self.run_bot(fixture(), dry_run=False)
        _, public_sent, printed = self.run_bot(fixture(), dry_run=False, public="true")
        self.assertEqual(public_sent, sent)
        self.assertGreater(len(private.splitlines()), 10)
        self.assertEqual(len(printed.splitlines()), 1)

    def test_missing_key_prints_and_stores_nothing(self):
        client = fixture()
        result, _, printed = self.run_bot(client, dry_run=False, key="")
        self.assertEqual(client.inserts, [])
        self.assertIn("Worklist: falco.llc/crm/leads/pilot", printed)
        self.assertEqual(result["sent"], False)

    def test_database_failure_sends_fallback(self):
        result, sent, _ = self.run_bot(_Broken(), dry_run=False)
        (subject, text), = sent
        self.assertEqual(subject, "FALCO brief Tue Dec 1: could not be built")
        self.assertEqual(len(text.splitlines()), 2)
        self.assertIn("could not be built", text)
        self.assertIn("ConnectionError: upstream timed out", text)
        self.assertEqual(result["status"], "failed")

    def test_no_credentials_is_a_fallback_too(self):
        _, sent, _ = self.run_bot(None, dry_run=False)
        self.assertIn("no database credentials", sent[0][1])

    def test_main_fails_when_database_and_delivery_fail(self):
        with patch.object(mb, "_supabase", return_value=_Broken()), patch.object(_base, "_supabase", return_value=None), \
                patch.object(mb._alert, "send_email", return_value=False), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(mb.main(["--dry-run"]), 1)
            self.assertEqual(mb.main([]), 1)

    def test_main_reports_delivery_failure(self):
        with patch.object(mb.MorningBriefBot, "run", return_value={"status": "not_sent", "sent": False}), \
                contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(mb.main([]), 1)

    def test_main_reports_failed_build_even_when_fallback_sent(self):
        with patch.object(mb.MorningBriefBot, "run", return_value={"status": "failed", "sent": True}), \
                contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(mb.main([]), 1)

    def test_main_reports_unexpected_exception_without_exception_text(self):
        output = io.StringIO()
        with patch.object(mb.MorningBriefBot, "run", side_effect=RuntimeError("sensitive response")), \
                contextlib.redirect_stderr(output):
            self.assertEqual(mb.main([]), 1)
        self.assertNotIn("sensitive response", output.getvalue())

    def test_main_success_and_successful_dry_run(self):
        with patch.object(mb.MorningBriefBot, "run", return_value={"status": "ok", "sent": True}):
            self.assertEqual(mb.main([]), 0)
        with patch.object(mb.MorningBriefBot, "run", return_value={"status": "dry_run", "sent": False}):
            self.assertEqual(mb.main(["--dry-run"]), 0)

    def test_side_reads_fail_soft(self):
        client = fixture()
        real = client.table

        def table(name):
            if name in ("dialer_lead_workflow", "lead_opportunities"):
                raise ConnectionError("x")
            return real(name)
        client.table = table
        text = compose(client)["text"]
        self.assertIn("Could not read the callback list today.", text)
        self.assertIn("Could not read the pipeline status today.", text)
        self.assertIn("DEADLINES IN THE NEXT 14 DAYS", text)


if __name__ == "__main__":
    unittest.main()
