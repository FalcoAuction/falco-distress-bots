"""A whole cycle of real bots, twice, over one seeded in-memory database.

Almost every other test here hands one bot one stubbed table. This one runs
an ordered slice of the nightly cycle (the order is read from the runner's own
list, src/bots/_run_new.py NEW_BOTS) through the runner's own run_pipeline,
against one small database (tests/_cycle_seed.py) held by the strict stand-in
in tests/_fake_supabase.py (SeededClient). A bot reads what the bots before it
wrote. Then it holds the result to rules that must be true whatever the bots
produce, so nothing here pins an exact output.

Only the outside edges are replaced: the Supabase client, the network (every
socket and every requests call refuses, and is counted), the paid and sending
clients (they raise, and are counted), the working directory (cursor files
and reports go to a temp folder) and the .env loader.

    python -m unittest tests.test_seeded_cycle -v
"""
from __future__ import annotations

import contextlib
import copy
import io
import json
import logging
import os
import re
import socket

import requests
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import _cycle_seed as seed  # noqa: E402
from _fake_supabase import SeededClient, apply_staging_enrichment  # noqa: E402

# Nothing a test imports may read a credentials file: the runner loads .env at import.
with mock.patch("dotenv.load_dotenv", lambda *a, **k: False):
    from src.bots import _base, _paid, _provenance, _run_new, phone_classifier_bot  # noqa: E402

STAGING, LIVE = seed.STAGING, seed.LIVE

# The slice of the nightly cycle that runs here: bots that read and write only
# the database, the paid bots (the runner parks them), and three that reach
# for a public source and find it down. The order is the runner's own.
SLICE = {
    "bot_health_monitor", "source_timing", "land_review", "notice_reparse", "phone_classifier", "shelby_loan_value",
    "comptroller_parcels", "code_case_values", "probate_pilot_review", "asset_profile", "owner_classifier",
    "xref_avm_enricher", "continuance_reaper", "trustee_status_reaper", "preforeclosure_review", "sale_date_watch",
    "stale_regrade", "skip_trace_enricher", "phone_resolver", "davidson_tax_stack", "property_lane", "cre_review",
    "stacked_distress_aggregator", "personal_property_lane", "boat_owner_skiptrace", "hmda_enricher",
    "realestateapi_property", "mortgage_amortizer", "mortgage_estimator", "lien_shortlist", "free_lien_review",
    "shelby_free_chain", "free_county_completion", "owner_of_record", "lane_outcomes", "foreclosure_results",
    "rank_learning", "tracerfy_skip_trace", "middle_tn_skiptrace", "enformion_skip_trace", "middle_tn_twilio_lookup",
    "auto_promoter", "decision_engine", "pretrace_check",
}
CYCLE = tuple(n for n, _ in _run_new.NEW_BOTS if n in SLICE)
# These three read a public source on every run. Here every source is
# unreachable (the request is refused the way a dead connection is), so what
# runs is each bot's own handling of that. Every other bot must not try.
SOURCE_DOWN = {"davidson_tax_stack", "hmda_enricher", "foreclosure_results"}

# Environment a nightly run has, with every switch that spends or sends off and
# every provider key absent. A key present on the machine running the tests
# must not reach a bot.
ENV_OFF = {"FALCO_PAID_DATA_ENABLED": "0", "FALCO_OUTREACH_ENABLED": "0", "PRETRACE_CHECK_WRITE": "1"}
ENV_DROP = re.compile(r"SUPABASE|OPENAI|TWILIO|BATCHDATA|TRACERFY|ENFORMION|REALESTATEAPI|RESEND|ANTHROPIC|ATTOM|"
                      r"FALCO_|PRETRACE|CODE_CASE|RUBIN|PROPSTREAM|NOTION", re.I)


class Outside:
    """Everything beyond the database. Each attempt is counted, then refused."""

    def __init__(self, who):
        self.network, self.paid, self.who = [], [], who

    def refuse_network(self, kind, error=OSError):
        def refuse(*args, **kwargs):
            # The kind of call only: an address could carry a lead's details.
            self.network.append(f"{self.who()}: {kind}")
            raise error("network is off in tests")
        return refuse

    def refuse_paid(self, name):
        def refuse(*args, **kwargs):
            self.paid.append(f"{self.who()}: {name}")
            raise RuntimeError(f"{name} must not be reached with paid data and outreach off")
        return refuse


def record_lead_field(client, args):
    """Site migration 20261228000200 as _provenance.py describes it: the same
    lead, field, value, source, confidence and metadata is one row."""
    row = {k[2:]: v for k, v in args.items()}
    same = ("lead_id", "field_name", "value", "source", "confidence", "metadata")
    table = client.tables["lead_field_provenance"]
    found = next((r for r in table if all(r.get(k) == row.get(k) for k in same)), None)
    if found:
        found["fetched_at"] = client.clock()
        return None
    new = client.new_row("lead_field_provenance", {**row, "fetched_at": client.clock()})
    table.append(new)
    client.writes.append({"bot": client.actor, "table": "lead_field_provenance", "op": "rpc", "id": new["id"],
                          "changed": sorted(new), "before": None, "after": copy.deepcopy(new)})
    return None


def write_pretrace_check(client, args):
    """Site function write_pretrace_check: store the result beside a first-trace
    card only if the row still matches the snapshot the check was made from."""
    expected, result = args["p_expected"], args["p_result"]
    if not {"raw_payload", "phone_metadata", "staging_status", "pretrace_generation"} <= set(expected) \
            or result.get("version") != "pretrace-check-2":
        raise RuntimeError("Missing pretrace snapshot")
    generation = client.tables["pretrace_context_state"][0]["generation"]
    out = []
    for r in client.tables[STAGING]:
        card = (r.get("raw_payload") or {}).get("pilot_review") or {}
        if (r["id"] == args["p_id"] and card.get("route") == "first_trace_review"
                and result.get("context_generation") == generation and all(r.get(k) == v for k, v in expected.items())):
            old = copy.deepcopy(r)
            r["raw_payload"] = {**(r.get("raw_payload") or {}), "pretrace_check": result}
            client.writes.append({"bot": client.actor, "table": STAGING, "op": "rpc", "id": r["id"],
                                  "changed": ["raw_payload"], "before": old, "after": copy.deepcopy(r)})
            out.append(r["id"])
    return out


class Cycle:
    """One seeded database and the means to run bots over it."""

    def __init__(self, now=None, tables=None):
        self.now = now or datetime.now(timezone.utc)
        self.client = SeededClient(tables or seed.tables(self.now), seed.COLUMNS, unique=seed.UNIQUE, primary=seed.PRIMARY,
                                   defaults=seed.DEFAULTS, checks=seed.CHECKS,
                                   functions={"apply_staging_enrichment": apply_staging_enrichment,
                                              "record_lead_field": record_lead_field,
                                              "write_pretrace_check": write_pretrace_check})
        self.outside = Outside(lambda: self.client.actor)
        self.log = io.StringIO()
        self.spans = []                # (run number, bot, log start, log end)
        self.summaries = []
        self.before = self.client.snapshot()

    @contextlib.contextmanager
    def world(self):
        """The edges, replaced for as long as bots run."""
        handler = logging.StreamHandler(self.log)
        logger = logging.getLogger("bot")
        folder = tempfile.TemporaryDirectory()
        home = os.getcwd()
        env = {k: v for k, v in os.environ.items() if not ENV_DROP.search(k)}
        env.update(ENV_OFF)
        out = self.outside
        patches = [
            mock.patch.dict(os.environ, env, clear=True),
            mock.patch.object(_base, "_SUPABASE_CLIENT", self.client),
            mock.patch.object(_base, "create_client", out.refuse_paid("a real Supabase client")),
            mock.patch.object(_provenance, "_RPC_MISSING", False),
            mock.patch.object(socket.socket, "connect", out.refuse_network("socket")),
            mock.patch.object(socket, "create_connection", out.refuse_network("socket")),
            mock.patch.object(socket, "getaddrinfo", out.refuse_network("name lookup")),
            # What a bot sees when a source is unreachable, so its own handling of that runs.
            mock.patch("requests.sessions.Session.send", out.refuse_network("requests", requests.exceptions.ConnectionError)),
            mock.patch.object(phone_classifier_bot, "_supabase", lambda: self.client),
            mock.patch("urllib.request.urlopen", out.refuse_network("urlopen")),
            mock.patch("src.bots._twilio_lookup.get_twilio_client", out.refuse_paid("Twilio")),
            contextlib.redirect_stdout(self.log), contextlib.redirect_stderr(self.log),
        ]
        with contextlib.ExitStack() as stack:
            os.chdir(folder.name)
            stack.callback(folder.cleanup)
            stack.callback(os.chdir, home)
            logger.addHandler(handler)
            stack.callback(logger.removeHandler, handler)
            stack.callback(self._release_loggers)
            for p in patches:
                stack.enter_context(p)
            self.folder = Path(folder.name)
            yield self

    def _release_loggers(self):
        """A bot's logger keeps the stream it was first given. Give ours back,
        so a later test's bot does not write into this one's log."""
        for name, logger in logging.root.manager.loggerDict.items():
            if name.startswith("bot.") and isinstance(logger, logging.Logger):
                for h in [h for h in logger.handlers if getattr(h, "stream", None) is self.log]:
                    logger.removeHandler(h)

    def bots(self, names=CYCLE):
        """(name, run) pairs in the runner's order, each run labelled for the write log."""
        def labelled(name, run):
            def go():
                self.client.actor, start = name, self.log.tell()
                try:
                    return run()
                finally:
                    self.spans.append((len(self.summaries) + 1, name, start, self.log.tell()))
                    self.client.actor = "runner"
            return go
        return [(n, labelled(n, r)) for n, r in _run_new.select_bots(only=list(names))]

    def run(self, names=CYCLE):
        """One pass of the cycle through the runner. Returns its summary."""
        mark = len(self.client.writes)
        summary = _run_new.run_pipeline(self.bots(names), budget_seconds=3600, summary_path=None)
        summary["writes"] = self.client.writes[mark:]
        summary["after"] = self.client.snapshot()
        summary["cursors"] = {p.name: json.loads(p.read_text()) for p in sorted(Path("data/candidate_cursors").glob("*.json"))} \
            if Path("data/candidate_cursors").exists() else {}
        summary["files"] = sorted(p.relative_to(self.folder).as_posix() for p in self.folder.rglob("*") if p.is_file())
        self.summaries.append(summary)
        return summary

    def said(self, bot=None, run=None):
        text = self.log.getvalue()
        return "".join(text[a:b] for n, name, a, b in self.spans if bot in (None, name) and run in (None, n))


# ---- What is compared, and what is not ---------------------------------------

LEADS = (STAGING, LIVE)
# Tables the bots here only read. The operator's side owns them.
READ_ONLY = ("automation_controls", "pretrace_context_state", "dialer_lead_workflow", "dialer_activities",
             "sms_outreach_state", "outreach_suppressions", "lead_opportunities", "crm_today_feedback", "crm_calls")
# Identity of a lead: what it is and whose. No bot in this slice may change these.
IDENTITY = ("id", "bot_source", "pipeline_lead_key", "property_address", "county", "distress_type", "owner_name_records",
            "full_name", "source")
# Once set, never emptied.
KEPT = IDENTITY + ("staging_status", "trustee_sale_date", "property_value", "mortgage_balance", "phone", "email",
                   "raw_payload", "phone_metadata", "staged_at", "created_at")
# A value that says when, not what. Two runs differ here and nowhere else.
WHEN = re.compile(r"(_at|_on|^at|_time|timestamp|^checked|^as_of|^date)$")
PAID = sorted(_paid.PAID_BOTS & set(CYCLE))


def at(row, path):
    value = row
    for key in path:
        value = value.get(key) if isinstance(value, dict) else None
    return value


def timeless(value):
    """The value with every "when" key removed, for comparing two runs."""
    if isinstance(value, dict):
        return {k: timeless(v) for k, v in value.items() if not WHEN.search(k)}
    if isinstance(value, list):
        return [timeless(v) for v in value]
    return value


def by_id(rows, key="id"):
    return {r[key]: r for r in rows}


def who(row_id):
    return seed.WHO.get(row_id, f"row {row_id}")


class SeededCycle(unittest.TestCase):
    """The cycle, three times over the one database. Run once, read by every test."""

    @classmethod
    def setUpClass(cls):
        cls.cycle = Cycle()
        with cls.cycle.world():
            cls.runs = [cls.cycle.run() for _ in range(3)]
        cls.client, cls.outside = cls.cycle.client, cls.cycle.outside
        cls.seeded = cls.cycle.before
        cls.final = cls.runs[-1]["after"]
        cls.writes = [w for run in cls.runs for w in run["writes"]]

    def lead_writes(self, run=None, bot=None):
        runs = self.runs if run is None else [self.runs[run - 1]]
        return [w for r in runs for w in r["writes"] if w["table"] in LEADS and bot in (None, w["bot"])]

    # -- the run itself -------------------------------------------------------

    def test_every_bot_in_the_slice_runs_and_reports(self):
        self.assertEqual(set(CYCLE), SLICE, "a bot in SLICE is not in the runner's list any more")
        for n, run in enumerate(self.runs, start=1):
            self.assertEqual([b["bot"] for b in run["bots"]], list(CYCLE), f"run {n}")
            self.assertEqual(run["critical_incomplete"], [], f"run {n}: a critical bot did not complete")
            for b in run["bots"]:
                if b["bot"] in PAID:
                    want = {"parked_paid_data"}
                elif b["bot"] in ("davidson_tax_stack", "hmda_enricher"):
                    want = {"failed"}            # its one source is unreachable here, and it says so
                elif b["bot"] == "comptroller_parcels":
                    want = {"no_data"}           # the weekly county files are not on disk here, as in CI
                else:
                    want = _run_new.COMPLETE_STATUSES
                self.assertIn(b["status"], want, f"run {n}: {b['bot']} reported {b['status']}: {b.get('error')}")

    def test_every_question_asked_is_one_the_database_can_answer(self):
        # A bot may swallow the error and report success, so the stand-in keeps its own list.
        self.assertEqual(sorted(set(self.client.faults)), [],
                         "asked the seeded database something it does not model (extend tests/_cycle_seed.py or SeededClient)")

    def test_no_write_is_refused_by_a_table_constraint(self):
        self.assertEqual(sorted(set(self.client.refused)), [])

    def test_no_run_is_left_marked_running(self):
        left = [r["bot_source"] for r in self.final["bot_run_health"] if r["status"] == "running"]
        self.assertEqual(left, [], "a bot_run_health row was opened and never closed")

    # -- money and messages ---------------------------------------------------

    def test_nothing_reaches_the_network_except_the_three_sources_that_are_down(self):
        tried = {t.split(":")[0] for t in self.outside.network}
        self.assertLessEqual(tried, SOURCE_DOWN, f"network attempts: {sorted(set(self.outside.network))}")

    def test_an_unreachable_source_decides_nothing(self):
        # Absence is not a result: with the county records unreachable no sale is closed, sold or cancelled.
        results = self.final["foreclosure_results"]
        self.assertTrue(results, "no sale was enrolled: the test proves nothing")
        self.assertEqual({(r["outcome"], r["open"]) for r in results}, {("pending", True)})
        self.assertEqual(self.final["trustee_deeds"], [])
        self.assertEqual([w for w in self.lead_writes() if w["bot"] in SOURCE_DOWN], [])

    def test_hmda_enricher_says_so_when_the_geocoder_never_answered(self):
        # Was a pinned defect: hmda_enricher_bot._geocode() caught the failed
        # request and returned None, and run() counted None as "no_tract", so
        # with the Census geocoder down for every lead the run ended "ok",
        # errors=0. Nothing wrong was written to a lead; the health row and
        # the alert were blind. A run whose every lookup failed is now
        # "failed" and its health row names the source and the counts.
        tried = [t for t in self.outside.network if t.startswith("hmda_enricher")]
        self.assertTrue(tried)
        for run in self.runs:
            self.assertEqual(next(b for b in run["bots"] if b["bot"] == "hmda_enricher")["status"], "failed")
        rows = [r for r in self.final["bot_run_health"] if r["bot_source"] == "hmda_enricher"]
        self.assertEqual(len(rows), 3)
        for r in rows:
            self.assertEqual(r["status"], "failed")
            self.assertTrue(r["error_message"].startswith("source_not_read: the Census geocoder answered none of "))
            self.assertGreater(r["notes"]["geocoder_asked"], 0)
            self.assertEqual(r["notes"]["geocoder_not_read"], r["notes"]["geocoder_asked"])
            self.assertNotIn("geocoder_read_on", r["notes"])

    def test_paid_and_sending_clients_are_never_reached(self):
        self.assertEqual(self.outside.paid, [])
        for run in self.runs:
            for b in run["bots"]:
                if b["bot"] in PAID:
                    self.assertEqual(b["status"], "parked_paid_data")
        self.assertEqual([w for w in self.writes if w["bot"] in PAID], [], "a parked paid bot wrote")
        self.assertEqual([a for a in self.client.asked if a[0] in PAID], [], "a parked paid bot read the database")

    def test_the_switches_and_the_operators_tables_are_not_written(self):
        self.assertEqual(sorted({(w["bot"], w["table"]) for w in self.writes if w["table"] in READ_ONLY}), [])
        for table in READ_ONLY:
            self.assertEqual(self.final[table], self.seeded[table], table)

    # -- rejected rows --------------------------------------------------------

    def rejected_writes(self):
        """(bot, row, what it changed) for every write to a rejected row that
        is not one of the two made on purpose: the notice re-reader leaves its
        "already read" stamp on every row it scans (its own comment says so),
        and the final check files a rejected card under "remove"."""
        on_purpose = {"notice_reparse": "notice_reparse", "pretrace_check": "pretrace_check"}
        rejected = {seed.ID[n] for n in seed.REJECTED}
        out, reached = [], set()
        for w in self.writes:
            if w["table"] != STAGING:
                continue
            if w["id"] not in rejected:
                if w["after"] and w["after"].get("staging_status") == "rejected":
                    rejected.add(w["id"])       # rejected during the cycle: the rule holds from here on
                continue
            reached.add(w["id"])
            old, new = w["before"].get("raw_payload") or {}, w["after"].get("raw_payload") or {}
            keys = sorted(k for k in set(old) | set(new) if old.get(k) != new.get(k))
            fine = w["changed"] == ["raw_payload"] and keys == [on_purpose.get(w["bot"])] and (
                w["bot"] != "pretrace_check" or new["pretrace_check"]["queue"] == "remove")
            if not fine:
                out.append((w["bot"], who(w["id"]), w["changed"]))
        return out, rejected, reached

    def test_a_rejected_row_is_left_alone(self):
        out, rejected, reached = self.rejected_writes()
        self.assertEqual([x for x in out if x[0] != "continuance_reaper"], [])
        self.assertIn(seed.ID["generalTax"], rejected, "the notice re-reader should reject a county-wide tax notice")
        self.assertIn(seed.ID["rejectedLoan"], reached, "the seeded rejected card was never reached: the test proves nothing")
        final = by_id(self.final[STAGING])
        for name in seed.REJECTED:
            was = by_id(self.seeded[STAGING])[seed.ID[name]]
            self.assertEqual(final[was["id"]]["staging_status"], "rejected", who(was["id"]))
            for column in IDENTITY + ("rejection_reason", "reviewed_by", "reviewed_at", "property_value", "mortgage_balance",
                                      "trustee_sale_date", "phone"):
                if column in was:
                    self.assertEqual(final[was["id"]][column], was[column], f"{who(was['id'])} {column}")

    def test_the_continuance_reaper_leaves_a_rejected_row_alone(self):
        # Was a pinned defect: continuance_reaper_bot._candidates() selected
        # every staging row with priority_score 0 and never looked at
        # staging_status, so a rejected row once graded REJECT_FORECLOSED with
        # a sale date in the future had its priority_score cleared and its
        # phone_metadata rewritten. It now drops rejected rows as every other
        # scanner here does (_slim_read in_play / live_only).
        self.assertEqual(self.rejected_writes()[0], [])

    # -- holds ----------------------------------------------------------------

    def test_contact_holds_and_do_not_call_flags_are_never_cleared(self):
        for n, run in enumerate(self.runs, start=1):
            rows = by_id(run["after"][STAGING])
            for name, paths in seed.HOLDS.items():
                was = by_id(self.seeded[STAGING])[seed.ID[name]]
                for path in paths:
                    self.assertIsNotNone(at(was, path), f"seed: {name} {path}")
                    self.assertEqual(at(rows[seed.ID[name]], path), at(was, path),
                                     f"run {n}: {who(was['id'])} lost or changed {'.'.join(path)}")

    def test_a_hold_goes_with_the_lead_when_it_is_promoted(self):
        live = {r["pipeline_lead_key"]: r for r in self.final[LIVE] if r["pipeline_lead_key"]}
        self.assertIn(seed.key_of("dncReady"), live, "no row with a hold was promoted: the test proves nothing")
        for name, paths in seed.HOLDS.items():
            copy_of = live.get(seed.key_of(name))
            if copy_of is None:
                continue
            was = by_id(self.seeded[STAGING])[seed.ID[name]]
            for path in paths:
                self.assertEqual(at(copy_of, path), at(was, path), f"the live copy of {who(was['id'])} lost {'.'.join(path)}")

    def test_an_owner_who_said_stop_is_never_filed_as_worth_tracing(self):
        rows = by_id(self.final[STAGING])
        for name in ("dncCard", "optedOut"):
            check = at(rows[seed.ID[name]], ("raw_payload", "pretrace_check")) or {}
            self.assertEqual(check.get("queue"), "remove", f"{who(seed.ID[name])}: {check.get('queue')} {check.get('codes')}")
            self.assertIn("do_not_contact", check.get("codes") or [])
        clean = at(rows[seed.ID["cardClean"]], ("raw_payload", "pretrace_check", "queue"))
        self.assertEqual(clean, "trace_now", "the control row: a card with nothing against it")

    def test_a_do_not_call_phone_does_not_promote_a_lead(self):
        self.assertEqual(by_id(self.final[STAGING])[seed.ID["dnc"]]["staging_status"], "pending")
        self.assertNotIn(seed.key_of("dnc"), [r["pipeline_lead_key"] for r in self.final[LIVE]])

    # -- rows keep what they had ----------------------------------------------

    def test_no_row_loses_a_required_field(self):
        for table in LEADS:
            for n, run in enumerate(self.runs, start=1):
                now = by_id(run["after"][table])
                for was in self.seeded[table]:
                    row = now.get(was["id"])
                    self.assertIsNotNone(row, f"run {n}: {who(was['id'])} is gone from {table}")
                    for column in KEPT:
                        if was.get(column) is not None:
                            self.assertIsNotNone(row[column], f"run {n}: {who(was['id'])} lost {column}")

    def test_only_the_notice_re_reader_changes_what_a_lead_is_and_only_to_repair_it(self):
        changed = [(w["bot"], who(w["id"]), c, w["before"][c], w["after"][c]) for w in self.lead_writes() if w["before"]
                   for c in IDENTITY if c in w["changed"]]
        fixed = who(seed.ID["misfiled"])
        self.assertEqual(sorted(changed, key=str), sorted([
            ("notice_reparse", fixed, "distress_type", "TAX_LIEN", "PRE_FORECLOSURE"),
            ("notice_reparse", fixed, "full_name", None, f"Orlin {seed.SURNAMES[31]}"),
            ("notice_reparse", fixed, "owner_name_records", None, f"Orlin {seed.SURNAMES[31]}")], key=str))
        row = by_id(self.final[STAGING])[seed.ID["misfiled"]]
        self.assertEqual(row["raw_payload"]["filed_as"], "TAX_LIEN", "the type it was filed under is kept")
        self.assertIsNotNone(row["trustee_sale_date"])

    def test_no_bot_drops_a_key_another_bot_wrote(self):
        # The two JSON columns are shared: each bot owns a key or two and must
        # hand the rest back as it found them.
        dropped = set()
        for w in self.writes:
            if w["table"] not in LEADS or not w["before"] or not w["after"]:
                continue
            for column in ("raw_payload", "phone_metadata"):
                old, new = w["before"].get(column), w["after"].get(column)
                if isinstance(old, dict):
                    for key in set(old) - set(new if isinstance(new, dict) else {}):
                        dropped.add((w["bot"], column, key))
        self.assertEqual(sorted(dropped), [])

    def test_a_status_only_moves_forward(self):
        for w in self.lead_writes():
            if w["table"] == STAGING and w["before"] and "staging_status" in w["changed"]:
                move = (w["bot"], w["before"]["staging_status"], w["after"]["staging_status"])
                self.assertIn(move, {("auto_promoter", "pending", "promoted"), ("auto_promoter", "verified", "promoted"),
                                     ("notice_reparse", "pending", "rejected")}, who(w["id"]))

    # -- promotion ------------------------------------------------------------

    def promoted(self):
        return {r["pipeline_lead_key"] for r in self.final[STAGING] if r["staging_status"] == "promoted"}

    def test_every_promoted_row_has_exactly_one_live_copy(self):
        keys = [r["pipeline_lead_key"] for r in self.final[LIVE] if r["source"] == "bot"]
        self.assertEqual(sorted(keys), sorted(set(keys)), "the same lead is live twice")
        self.assertEqual(set(keys), self.promoted())
        for name in ("ready", "verified", "loan", "codePhone"):
            self.assertIn(seed.key_of(name), keys, f"{name} meets the promotion rule and was not promoted")

    def test_rows_that_must_not_be_promoted_are_not(self):
        keys = self.promoted()
        for name in ("rejected", "rejectedLoan", "hud", "florida", "noValue", "clean", "untouchedA", "untouchedB",
                     "untouchedC", "probateHold", "codeCase", "dnc"):
            self.assertNotIn(seed.key_of(name), keys, f"{who(seed.ID[name])} was promoted")

    def test_two_records_of_one_house_become_one_live_lead(self):
        # Was a pinned defect: auto_promoter's duplicate check was the
        # pipeline key, then the exact (address, owner name) pair, so two
        # records that print the owner differently ("ORLIN UMBERFOLD",
        # "UMBERFOLD ORLIN") were both promoted. The promoter now compares the
        # house (same address and county, or same parcel and house number),
        # promotes the first by id and notes the live lead on the other.
        homes = [r["property_address"].lower() for r in self.final[LIVE] if r["source"] == "bot"]
        self.assertEqual(sorted(homes), sorted(set(homes)))
        staged, live = by_id(self.final[STAGING]), by_id(self.final[LIVE], "pipeline_lead_key")
        for first, second, how in (("twinA", "twinB", "address"), ("lotA", "lotB", "parcel")):
            self.assertIn(seed.key_of(first), live, f"{first} was not promoted")
            self.assertNotIn(seed.key_of(second), live, f"{second} was promoted")
            row = staged[seed.ID[second]]
            self.assertEqual(row["staging_status"], "pending")
            note = row["phone_metadata"]["auto_promoter"]
            self.assertEqual((note["not_promoted"], note["live_key"], note["live_id"], note["matched_on"]),
                             ("house_already_live", seed.key_of(first), live[seed.key_of(first)]["id"], how))
            # What the row held is still there, beside the note.
            was = by_id(self.seeded[STAGING])[seed.ID[second]]["phone_metadata"]
            self.assertEqual({k: row["phone_metadata"].get(k) for k in was}, was)
        # Noted once, in the first run, and not written again.
        noted = [(n, who(w["id"])) for n, run in enumerate(self.runs, start=1) for w in run["writes"]
                 if w["bot"] == "auto_promoter" and w["table"] == STAGING and w["after"]["staging_status"] != "promoted"]
        self.assertEqual(noted, [(1, who(seed.ID["twinB"])), (1, who(seed.ID["lotB"]))])
        results = [next(b for b in run["bots"] if b["bot"] == "auto_promoter") for run in self.runs]
        self.assertEqual([r["duplicates"] for r in results], [2, 2, 2])

    def test_a_card_marked_removed_or_on_hold_is_not_promoted(self):
        # Was a pinned defect: auto_promoter did not read
        # raw_payload.pilot_review, so a foreclosure with a recorded loan and a
        # value went to the live table even when its review card said
        # "removed" (taken out of pursuit) or "research_hold" (one fact still
        # unchecked). The promoter now refuses those two routes and counts
        # them; the row stays pending, so a hold that lifts promotes later.
        keys = self.promoted()
        for name in ("removedLoan", "holdLoan"):
            self.assertNotIn(seed.key_of(name), keys, f"{who(seed.ID[name])} was promoted")
            self.assertEqual(by_id(self.final[STAGING])[seed.ID[name]]["staging_status"], "pending")
        for run in self.runs:
            result = next(b for b in run["bots"] if b["bot"] == "auto_promoter")
            self.assertEqual(result["status"], "ok")

    # -- the second and third run ---------------------------------------------

    def test_the_third_run_changes_no_lead(self):
        # Run 2 may still act on what the last bots of run 1 wrote (the phone
        # classifier meets the leads the promoter created after it). By run 3
        # nothing is new, so nothing may be written.
        self.assertEqual([(w["bot"], w["op"], who(w["id"]), w["changed"]) for w in self.lead_writes(run=3)], [])

    def test_the_second_run_changes_only_what_the_first_one_left_for_it(self):
        # The promoter runs near the end. The bots ahead of it meet what it did on the next run.
        late = {w["id"] for w in self.runs[0]["writes"] if w["bot"] == "auto_promoter" and w["table"] in LEADS}
        changed = [(w["bot"], w["op"], who(w["id"]), w["changed"]) for w in self.lead_writes(run=2)
                   if w["id"] not in late and timeless(w["before"]) != timeless(w["after"])]
        self.assertEqual(changed, [])
        self.assertLessEqual({w["bot"] for w in self.lead_writes(run=2) if w["id"] in late},
                             {"phone_classifier", "preforeclosure_review"})

    def test_a_repeat_run_adds_no_second_history_line_or_outcome_row(self):
        for table in ("lead_field_provenance", "lane_outcomes", "foreclosure_results", "trustee_deeds", "sale_date_events"):
            self.assertEqual(timeless(self.runs[2]["after"][table]), timeless(self.runs[1]["after"][table]), table)
            self.assertEqual(len(self.runs[1]["after"][table]), len(self.runs[0]["after"][table]), table)

    def test_each_run_leaves_one_health_row_per_bot_at_most(self):
        for n in (1, 2, 3):
            base = self.seeded if n == 1 else self.runs[n - 2]["after"]
            old = {r["id"] for r in base["bot_run_health"]}
            new = [r["bot_source"] for r in self.runs[n - 1]["after"]["bot_run_health"] if r["id"] not in old]
            self.assertEqual(sorted(new), sorted(set(new)), f"run {n}")

    def test_rotation_cursors_and_the_read_log_are_the_only_files_written(self):
        scanners = {"owner_classifier", "stale_regrade", "skip_trace_enricher", "phone_resolver", "mortgage_estimator",
                    "shelby_loan_value"}
        for run in self.runs:
            self.assertEqual({name.split("-")[0] for name in run["cursors"]}, scanners)
            # A table smaller than one run's window is read to its end: the next run starts over.
            self.assertEqual({c["after"] for c in run["cursors"].values()}, {None})
            other = [f for f in run["files"] if not f.startswith("data/candidate_cursors/")]
            self.assertEqual(other, ["out/reports/candidate_reads.jsonl"])

    # -- caps -----------------------------------------------------------------

    def test_no_bot_writes_one_lead_more_than_twice_in_a_run(self):
        for n, run in enumerate(self.runs, start=1):
            count = {}
            for w in run["writes"]:
                if w["table"] in LEADS:
                    count[(w["bot"], w["id"])] = count.get((w["bot"], w["id"]), 0) + 1
            self.assertEqual({(bot, who(i)): c for (bot, i), c in count.items() if c > 2}, {}, f"run {n}")

    def test_writes_stay_inside_each_bots_own_cap(self):
        from src.bots import auto_promoter_bot, lane_outcomes_bot, lien_shortlist_bot
        caps = {"auto_promoter": auto_promoter_bot.AutoPromoterBot.max_leads_per_run,
                "lien_shortlist": lien_shortlist_bot.QUEUE_CAP,
                "lane_outcomes": lane_outcomes_bot.ENROLL_CAP + lane_outcomes_bot.CHECK_CAP + lane_outcomes_bot.REREAD_CAP}
        for n, run in enumerate(self.runs, start=1):
            for bot, cap in caps.items():
                rows = {(w["table"], w["id"]) for w in run["writes"] if w["bot"] == bot and w["table"] != "bot_run_health"}
                self.assertLessEqual(len(rows), cap, f"run {n}: {bot}")

    # -- the log --------------------------------------------------------------

    def test_the_log_names_no_person_address_phone_or_parcel(self):
        text = self.cycle.log.getvalue()
        self.assertIn("Running", text, "the log was not captured")
        private = set(seed.SURNAMES) | {"Orlin", "ORLIN", "seed Lane", "seed Court", "SEED-PARCEL", "SEED-CASE", "Seedling Holdings"}
        for row in self.seeded[STAGING] + self.seeded[LIVE]:
            private |= {v for v in (row.get("phone"), row.get("property_address"), row.get("owner_name_records"), row.get("full_name")) if v}
        found = sorted({p for p in private if p.lower() in text.lower()})
        self.assertEqual(found, [], "the public job log would carry these")
        self.assertIsNone(re.search(r"\b\d{3}[-. ]?555[-. ]?01\d\d\b", text), "a phone number in the log")


class Caps(unittest.TestCase):
    """Each cap set low enough to bind on the seed."""

    def test_the_promoter_stops_at_its_cap_and_takes_up_the_rest_next_run(self):
        cycle = Cycle()
        with cycle.world(), mock.patch.dict(os.environ, {"FALCO_AUTO_PROMOTE_MAX": "2"}):
            made = []
            for _ in range(5):
                run = cycle.run(("auto_promoter",))
                made.append(len([w for w in run["writes"] if w["table"] == LIVE and w["op"] == "insert"]))
        self.assertLessEqual(max(made), 2, made)
        self.assertEqual(made[-1], 0, f"still promoting after five runs: {made}")
        self.assertGreater(sum(made), 2, "the cap never bound: the test proves nothing")
        live = [r["pipeline_lead_key"] for r in cycle.client.tables[LIVE] if r["source"] == "bot"]
        self.assertEqual(len(live), len(set(live)))
        self.assertEqual(cycle.client.faults, [])

    def test_the_lien_queue_and_the_outcome_enrolment_stop_at_their_caps(self):
        from src.bots import lane_outcomes_bot, lien_shortlist_bot
        cycle = Cycle()
        with cycle.world(), mock.patch.object(lien_shortlist_bot, "QUEUE_CAP", 2), \
                mock.patch.object(lane_outcomes_bot, "ENROLL_CAP", 1):
            run = cycle.run(("lien_shortlist", "lane_outcomes"))
        queued = [w for w in run["writes"] if w["bot"] == "lien_shortlist" and w["table"] == STAGING]
        enrolled = [w for w in run["writes"] if w["bot"] == "lane_outcomes" and w["table"] == "lane_outcomes"]
        self.assertEqual((len(queued), len(enrolled)), (2, 1))
        self.assertEqual(cycle.client.faults, [])


class StandIn(unittest.TestCase):
    """The stand-in must say so when it is asked something it cannot answer,
    even when the caller swallows the error, as bots do."""

    def test_what_it_cannot_answer_is_recorded_and_refused(self):
        client = Cycle().client
        client.actor = "probe"
        table = lambda: client.table(STAGING)
        probes = {
            "table no_such_table": lambda: client.table("no_such_table"),
            "column 'no_such_column'": lambda: table().select("id,no_such_column"),
            "column 'nope'": lambda: table().select("id").eq("nope->>x", 1),
            "like()": lambda: table().select("id").like("county", "D%"),
            "or_ term": lambda: table().select("id").or_("county.cs.{a}"),
            "embedded resource": lambda: table().select("id,other(id)"),
            "rpc no_such_function": lambda: client.rpc("no_such_function", {}).execute(),
            "update() with no filter": lambda: table().update({"county": "x"}).execute(),
            "column 'made_up'": lambda: table().update({"made_up": 1}),
            "upsert(on_conflict='county')": lambda: table().upsert({"id": "x"}, on_conflict="county"),
            "compares unlike types": lambda: table().select("id").gt("property_value", "abc").execute(),
        }
        for expected, ask in probes.items():
            before = len(client.faults)
            try:
                ask()
            except Exception:           # what a bot's own handler would do with it
                pass
            self.assertEqual(len(client.faults), before + 1, f"no fault recorded for: {expected}")
            self.assertIn(expected, client.faults[-1])
        self.assertEqual(client.writes, [])

    def test_what_a_table_constraint_refuses_is_recorded_and_not_stored(self):
        client = Cycle().client
        with self.assertRaises(RuntimeError):
            client.table("lane_outcomes").upsert([{
                "staging_id": seed.rid(1), "pipeline_lead_key": "k", "lane": "estate", "bot_source": "court_notices",
                "first_ranked_on": "2026-01-01", "outcome": "sold_at_tax_sale", "observed_on": "2026-01-02", "open": False,
                "first_checked_on": "2026-01-01", "last_checked_on": "2026-01-02"}], on_conflict="staging_id").execute()
        self.assertEqual(len(client.refused), 1)
        self.assertEqual(client.tables["lane_outcomes"], [])


class PaidEntrypoints(unittest.TestCase):
    """The runner parks paid bots. Started on their own they must park themselves."""

    def test_each_paid_bot_run_directly_parks_without_a_read_a_write_or_a_call(self):
        cycle = Cycle()
        with cycle.world():
            import importlib
            for name in PAID:
                module = importlib.import_module(f"src.bots.{name}_bot")
                cycle.client.actor = name
                result = module.run()
                self.assertEqual(result.get("status"), "parked_paid_data", name)
        self.assertEqual(cycle.client.writes, [])
        self.assertEqual(cycle.outside.network + cycle.outside.paid, [])
        self.assertEqual(cycle.client.faults, [])


class SmallWindows(unittest.TestCase):
    """The rotating scanners with a window smaller than the table."""

    SCANNERS = ("owner_classifier", "stale_regrade", "skip_trace_enricher", "phone_resolver", "mortgage_estimator")
    BUDGET = 7

    def test_a_small_window_reads_no_more_than_its_budget_and_ends_at_the_same_place(self):
        import importlib
        whole, windowed = Cycle(), Cycle()
        with whole.world():
            whole.run(self.SCANNERS)
        classes = []
        for name in self.SCANNERS:
            module = importlib.import_module(f"src.bots.{name}_bot")
            classes += [c for c in vars(module).values() if isinstance(c, type) and getattr(c, "name", None) == name]
        self.assertEqual(len(classes), len(self.SCANNERS))
        with windowed.world(), contextlib.ExitStack() as stack:
            for c in classes:
                stack.enter_context(mock.patch.object(c, "max_leads_per_run", self.BUDGET))
            passes = 0
            while passes < 12:
                mark = len(windowed.client.reads)
                run = windowed.run(self.SCANNERS)
                passes += 1
                for name in self.SCANNERS:
                    for table in LEADS:
                        scans = [r for r in windowed.client.reads[mark:] if r["bot"] == name and r["table"] == table
                                 and r["ordered"] == ["id"] and not any(f[0] in ("in", "eq") for f in r["filters"])]
                        self.assertLessEqual(sum(r["rows"] for r in scans), self.BUDGET, f"pass {passes}: {name} on {table}")
                if passes > 1 and all(c["after"] is None for c in run["cursors"].values()):
                    break
            self.assertLess(passes, 12, "the windows never came back to the start of the table")
            self.assertGreater(passes, 2, "the table fits in one window: nothing rotated")
        self.assertEqual(windowed.client.faults, [])
        for table in LEADS:
            self.assertEqual(timeless(by_id(windowed.client.tables[table])), timeless(by_id(whole.client.tables[table])),
                             f"{table}: working the table a window at a time ended somewhere else")




def explore(names=CYCLE, runs=2):
    """python tests/test_seeded_cycle.py: what each bot did, for whoever extends the seed."""
    cycle = Cycle()
    real = sys.stdout
    with cycle.world():
        for n in range(runs):
            s = cycle.run(names)
            print(f"\n===== run {n + 1}", file=real)
            for b in s["bots"]:
                mine = [w for w in s["writes"] if w["bot"] == b["bot"]]
                by = {}
                for w in mine:
                    by.setdefault((w["table"], w["op"]), []).append(w)
                print(f"{b['bot']:30s} {b['status']:18s} " + "; ".join(
                    f"{t}.{op} x{len(ws)}" for (t, op), ws in by.items()) + (f"  ERROR {b['error']}" if b.get("error") else ""), file=real)
                for w in mine:
                    if w["table"] in (STAGING, LIVE):
                        print(f"      {w['op']:6s} {seed.WHO.get(w['id'], w['id'])}: {w['changed']}", file=real)
        print("\nfaults:", *sorted(set(cycle.client.faults)), sep="\n  ", file=real)
        print("refused:", *sorted(set(cycle.client.refused)), sep="\n  ", file=real)
        print("network:", sorted(set(cycle.outside.network)), "paid:", cycle.outside.paid, file=real)
        print("cursors:", cycle.summaries[-1]["cursors"], file=real)
    if "--log" in sys.argv:
        print(cycle.log.getvalue(), file=real)
    return cycle


if __name__ == "__main__":
    if "--explore" in sys.argv:
        only = [a for a in sys.argv[1:] if not a.startswith("--")]
        explore(only or CYCLE)
    else:
        unittest.main()
