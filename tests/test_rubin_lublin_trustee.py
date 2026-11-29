"""Rubin Lublin statewide sale list: staging, county owner check, cards."""

from __future__ import annotations

import copy
import json
import os
import sqlite3
import sys
import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.bots import _base, _run_new, _trustee_list_owner as owner_mod, rubin_lublin_list  # noqa: E402
from src.bots import rubin_lublin_trustee_bot as rl  # noqa: E402
from src.bots._comptroller import SCHEMA, street_key_from_comptroller  # noqa: E402
from src.bots._preforeclosure_review import _stamp, sale_card, sale_state  # noqa: E402
from src.bots._trustee_list_owner import KEY as OWNER_KEY, card_hold, check_entry, gate  # noqa: E402
from src.bots._value_guard import value_status  # noqa: E402

TODAY = date(2026, 11, 28)
NOW = datetime(2026, 11, 28, 18, 0, tzinfo=timezone.utc)
ON = {rubin_lublin_list.ENABLE_ENV: "1", rl.SWITCH_ENV: ""}


def page(*rows):
    head = ("<html><body><table class=\"property-listing\"><tr><th>Sale Date</th><th>File #</th><th>Property</th>"
            "<th>City</th><th>Zip</th><th>County</th><th>Bid</th></tr>")
    body = "".join(f"<tr><td>{d} (9am - 7pm)</td><td>{f}</td><td>{s}</td><td>{c}</td><td>{z}</td><td>{k}</td>"
                   f"<td>Go to Auction.com</td></tr>" for d, f, s, c, z, k in rows)
    return head + body + "</table></body></html>"


SUMNER = ("12/18/2026", "26-05001", "1078 Magnolia Springs Road", "Portland", "37148", "Sumner")
SHELBY = ("01/19/2027", "22-01494", "7331 Woodshire Rd", "Memphis", "38125", "Shelby")
KNOX = ("12/01/2026", "24-01036", "5224 Horsestall Drive", "Knoxville", "37918", "Knox")


class Response:
    def __init__(self, text="", status=200):
        self.text, self.status_code = text, status


class Session:
    def __init__(self, text="", status=200, fail=False):
        self.text, self.status, self.fail, self.gets = text, status, fail, 0
        self.headers = {}

    def get(self, *a, **k):
        self.gets += 1
        if self.fail:
            raise ConnectionError("down")
        return Response(self.text, self.status)


# ── A small in-memory staging table ─────────────────────────────────────────


class Q:
    def __init__(self, db, op="select", values=None):
        self.db, self.op, self.values, self.filters = db, op, values, []

    def select(self, *_):
        return self

    def update(self, values):
        return Q(self.db, "update", values)

    def insert(self, values):
        return Q(self.db, "insert", values)

    def eq(self, k, v):
        self.filters.append((k, lambda r, v=v, k=k: r.get(k) == v))
        return self

    def is_(self, k, _):
        self.filters.append((k, lambda r, k=k: r.get(k) is None))
        return self

    def in_(self, k, vs):
        self.filters.append((k, lambda r, vs=tuple(vs), k=k: r.get(k) in vs))
        return self

    def gte(self, k, v):
        self.filters.append((k, lambda r, v=v, k=k: (r.get(k) or "") >= v))
        return self

    def filter(self, k, op, v):
        self.filters.append((k, lambda r, v=v, k=k: json.dumps(r.get(k), separators=(",", ":")) == v))
        return self

    def limit(self, _):
        return self

    def order(self, *_a, **_k):
        return self

    def execute(self):
        if self.op == "insert":
            rows = self.values if isinstance(self.values, list) else [self.values]
            for r in rows:
                self.db.rows.append({"id": f"s{len(self.db.rows) + 1}", **copy.deepcopy(r)})
            self.db.inserts += len(rows)
            return type("R", (), {"data": rows})()
        hits = [r for r in self.db.rows if all(f(r) for _, f in self.filters)]
        if self.op == "update":
            self.db.updates.append((copy.deepcopy(self.values), [k for k, _ in self.filters]))
            for r in hits:
                r.update(copy.deepcopy(self.values))
            return type("R", (), {"data": [{"id": r["id"]} for r in hits]})()
        out = []
        for r in hits:
            row = dict(r)
            row["prior"] = (r.get("raw_payload") or {}).get(OWNER_KEY)
            out.append(copy.deepcopy(row))
        return type("R", (), {"data": out})()


class DB:
    def __init__(self):
        self.rows, self.updates, self.inserts, self.rpcs, self.deletes = [], [], 0, [], 0

    def table(self, _):
        return Q(self)

    def rpc(self, name, params):
        self.rpcs.append(copy.deepcopy(params["p_rows"]))
        for item in params["p_rows"]:
            for r in self.rows:
                if r["id"] == item["id"]:
                    r.setdefault("raw_payload", {}).update(item.get("raw_patch") or {})
                    if item.get("property_value") and not r.get("property_value"):
                        r.update({k: item[k] for k in ("property_value", "property_value_source",
                                                       "property_value_as_of")})
        n = len(params["p_rows"])
        return type("X", (), {"execute": lambda self: type("R", (), {"data": n})()})()


def run_bot(db, html, *, now=NOW, cap=0, reader=None):
    bot = rl.RubinLublinTrusteeBot()
    bot.session = Session(html)
    bot._report_health = lambda **k: None
    bot._source_frozen = lambda fp: False

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return now

    with patch.dict(os.environ, ON), patch.object(rl, "_supabase", return_value=db), \
            patch.object(rl, "MAX_OWNER_CHECKS", cap), patch.object(rl, "datetime", Clock):
        rubin_lublin_list.forget_page()
        result = bot.run()
    return bot, result


def roll(rows):
    """A temporary Comptroller index holding these (county, parcel, address, owner, appraisal) rows."""
    folder = tempfile.mkdtemp()
    path = Path(folder) / "index.sqlite"
    con = sqlite3.connect(path)
    con.executescript(SCHEMA)
    for county, parcel, address, owner, value in rows:
        con.execute(f"INSERT INTO parcels VALUES ({','.join('?' * 23)})",
                    (county, parcel, street_key_from_comptroller(address), "PORTLAND", owner, "", None, None, "", "",
                     "TN", "", "00", "", value, 0, 0, 1, "", 0, "", "", address))
    con.commit()
    con.close()
    (Path(folder) / "refresh_state.json").write_text(json.dumps({"Sumner": "Mon, 23 Nov 2026 14:27:23 GMT"}))
    return path


class RollTest(unittest.TestCase):
    def use_roll(self, rows):
        path = roll(rows)
        self.enterContext(patch.object(owner_mod, "COMPTROLLER_DB", path))
        self.enterContext(patch.object(owner_mod, "COMPTROLLER_STATE", path.with_name("refresh_state.json")))


def list_row(listing=SUMNER, **over):
    leads, _ = rl.leads_from(rubin_lublin_list.parse_rows(page(listing)), NOW)
    lead = leads[0]
    row = lead.as_db_row("t")
    row.update(id="r1", phone_metadata=rl.first_tracking(lead, NOW.isoformat()), staging_status="pending")
    return {**row, **over}


def card_row(row, check, **over):
    return {**row, "notice_tracking": row["phone_metadata"]["notice_tracking"], "county_check": check,
            "owner_name_records": (check or {}).get("owner"), "ranked": True, **over}


def card(row, now=NOW, last_read=None):
    state = sale_state(row, _stamp((last_read or now).isoformat()), now, TODAY)
    return state, sale_card(row, state, TODAY)


# ── Staging ─────────────────────────────────────────────────────────────────


class StagingTests(unittest.TestCase):
    def test_listing_row_staged_once_and_updated_on_a_repeat_run(self):
        db = DB()
        _, first = run_bot(db, page(SUMNER, KNOX))
        self.assertEqual((first["staged"], first["duplicates"], db.inserts), (2, 0, 2))
        row = next(r for r in db.rows if r["county"] == "Sumner")
        self.assertEqual(row["pipeline_lead_key"], _base.BotBase.make_lead_key("rubin_lublin", "26-05001"))
        self.assertEqual(row["property_address"], "1078 Magnolia Springs Road, Portland, TN 37148")
        self.assertEqual(row["phone_metadata"]["notice_tracking"]["last_seen_by"], rl.NAME)
        later = datetime(2026, 11, 29, 12, 0, tzinfo=timezone.utc)
        _, second = run_bot(db, page(SUMNER, KNOX), now=later)
        self.assertEqual((second["staged"], second["duplicates"], db.inserts, len(db.rows)), (0, 2, 2, 2))
        self.assertEqual(second["seen_again"], 2)
        self.assertEqual(row["phone_metadata"]["notice_tracking"]["last_seen_at"], later.isoformat())
        self.assertEqual(row["trustee_sale_date"], "2026-12-18")

    def test_postponed_date_updates_the_same_row_and_keeps_the_prior_date(self):
        db = DB()
        run_bot(db, page(SUMNER))
        moved = ("01/22/2027",) + SUMNER[1:]
        _, result = run_bot(db, page(moved), now=datetime(2026, 11, 29, 12, tzinfo=timezone.utc))
        self.assertEqual((result["staged"], result["date_moved"], len(db.rows)), (0, 1, 1))
        row = db.rows[0]
        self.assertEqual(row["trustee_sale_date"], "2027-01-22")
        tracking = row["phone_metadata"]["notice_tracking"]
        self.assertEqual((tracking["prior_sale_dates"], tracking["published_sale_date"]), (["2026-12-18"], "2027-01-22"))
        values, guards = db.updates[-1]
        for key in ("id", "pipeline_lead_key", "staging_status", "property_address", "trustee_sale_date",
                    "bot_source", "phone_metadata"):
            self.assertIn(key, guards)                      # compare-and-set on the whole identity
        # The card reads the move from the list, even with no earlier review track.
        state, got = card(card_row({**row, "id": "r1"}, None))
        self.assertEqual((state["status"], state["prior_date"]), ("postponed", "2026-12-18"))
        self.assertIn("postponed from 2026-12-18 to 2027-01-22", got["event"]["what"])
        # Moving again keeps both earlier dates, once each.
        again = ("02/05/2027",) + SUMNER[1:]
        run_bot(db, page(again), now=datetime(2026, 11, 30, 12, tzinfo=timezone.utc))
        self.assertEqual(row["phone_metadata"]["notice_tracking"]["prior_sale_dates"], ["2026-12-18", "2027-01-22"])

    def test_manual_status_or_a_date_changed_elsewhere_is_left_alone(self):
        for change in ({"phone_metadata": {"sale_status": {"status": "cancelled"}}},
                       {"trustee_sale_date": "2026-12-30"}):
            db = DB()
            run_bot(db, page(SUMNER))
            if "phone_metadata" in change:
                db.rows[0]["phone_metadata"] = {**db.rows[0]["phone_metadata"], **change["phone_metadata"]}
            else:
                db.rows[0].update(change)
            before = copy.deepcopy(db.rows[0])
            _, result = run_bot(db, page(("01/22/2027",) + SUMNER[1:]), now=datetime(2026, 11, 29, tzinfo=timezone.utc))
            self.assertEqual(result["protected_or_mismatch"], 1)
            self.assertEqual(db.rows[0], before)

    def test_failed_fetch_changes_nothing(self):
        db = DB()
        run_bot(db, page(SUMNER))
        before = copy.deepcopy(db.rows)
        for session in (Session(fail=True), Session("<html>Please agree to our terms</html>"), Session("", 503)):
            bot = rl.RubinLublinTrusteeBot()
            bot.session = session
            bot._report_health = lambda **k: None
            with patch.dict(os.environ, ON), patch.object(rl, "_supabase", return_value=db):
                rubin_lublin_list.forget_page()
                result = bot.run()
            self.assertEqual(result["status"], "failed")
            self.assertEqual(db.rows, before)
            self.assertEqual((len(db.updates), db.inserts, db.rpcs), (0, 1, []))

    def test_row_dropped_from_the_list_holds_and_is_not_removed(self):
        db = DB()
        run_bot(db, page(SUMNER, KNOX))
        two_days = datetime(2026, 11, 30, 18, tzinfo=timezone.utc)
        run_bot(db, page(KNOX), now=two_days)
        self.assertEqual(len(db.rows), 2)                    # nothing deleted, nothing rejected
        gone = next(r for r in db.rows if r["county"] == "Sumner")
        self.assertEqual(gone["staging_status"], "pending")
        check = {"status": "matched", "owner": "SMITH JOHN", "parcel": "085 01200 000", "value": 250000,
                 "value_basis": "x", "checked_on": "2026-11-28", "source": "comptroller"}
        state, got = card(card_row(gone, check), now=two_days, last_read=two_days)
        self.assertEqual(state["status"], "withdrawn")
        self.assertEqual(got["route"], "research_hold")
        self.assertEqual(got["route_reason"].split(".")[0], "No longer on Rubin Lublin's sale list as of 2026-11-30")

    def test_conflicting_file_numbers_and_unknown_counties_are_withheld(self):
        rows = rubin_lublin_list.parse_rows(page(SUMNER, ("12/19/2026",) + SUMNER[1:], KNOX[:5] + ("Nowhere",)))
        leads, notes = rl.leads_from(rows, NOW)
        self.assertEqual(leads, [])
        self.assertEqual(dict(notes), {"withheld_unknown_county": 1, "withheld_conflicting_file": 2})


class KillSwitchTests(unittest.TestCase):
    def test_switch_off_or_list_read_off_requests_nothing(self):
        for env in ({rubin_lublin_list.ENABLE_ENV: "1", rl.SWITCH_ENV: "0"},
                    {rubin_lublin_list.ENABLE_ENV: "1", rl.SWITCH_ENV: "off"},
                    {rubin_lublin_list.ENABLE_ENV: "", rl.SWITCH_ENV: "1"}):
            bot = rl.RubinLublinTrusteeBot()
            bot.session = Session(fail=True)
            with patch.dict(os.environ, env), patch.object(_base, "_supabase", side_effect=AssertionError), \
                    patch.object(rl, "_supabase", side_effect=AssertionError):
                result = bot.run()
            self.assertEqual((result["status"], bot.session.gets), ("disabled", 0))

    def test_review_treats_the_list_as_a_sale_source_like_mackie_wolf(self):
        from src.bots import _preforeclosure_review as review
        from src.bots.preforeclosure_review_bot import SALE_COLUMNS
        self.assertIn(rl.NAME, review.SALE_SOURCES)
        self.assertEqual(review.FIRMS[rl.NAME], "Rubin Lublin")
        self.assertIn(f"county_check:raw_payload->{OWNER_KEY}", SALE_COLUMNS)
        self.assertNotIn("raw_payload,", SALE_COLUMNS + ",")      # specific paths only, no whole payload

    def test_registered_before_the_review_that_reuses_its_page(self):
        names = [n for n, _ in _run_new.NEW_BOTS]
        self.assertIn(rl.NAME, names)
        self.assertLess(names.index(rl.NAME), names.index("preforeclosure_review"))


# ── The Memphis recheck keeps working, on the same download ─────────────────


class MemphisRecheckTests(unittest.TestCase):
    def setUp(self):
        rubin_lublin_list.forget_page()
        self.addCleanup(rubin_lublin_list.forget_page)

    def test_shelby_rows_unchanged(self):
        html = page(SUMNER, SHELBY, KNOX)
        self.assertEqual(rubin_lublin_list.parse(html), [{"date": "2027-01-19", "file": "22-01494",
                                                          "street": "7331 Woodshire Rd", "city": "Memphis",
                                                          "zip": "38125"}])

    def test_page_read_by_the_staging_bot_is_reused_not_fetched_again(self):
        html = page(SUMNER, SHELBY)
        first = Session(html)
        with patch.dict(os.environ, ON):
            rubin_lublin_list.fetch_page(first)
            second = Session(fail=True)
            self.assertEqual(rubin_lublin_list.load(second), rubin_lublin_list.parse(html))
        self.assertEqual((first.gets, second.gets), (1, 0))

    def test_a_failed_staging_read_is_not_read_and_not_retried(self):
        with patch.dict(os.environ, ON):
            with self.assertRaises(ConnectionError):
                rubin_lublin_list.fetch_page(Session(fail=True))
            again = Session(page(SHELBY))
            with self.assertRaises(ValueError):
                rubin_lublin_list.load(again)
        self.assertEqual(again.gets, 0)

    def test_without_the_staging_bot_the_recheck_reads_the_page_itself_once(self):
        session = Session(page(SHELBY))
        with patch.dict(os.environ, {rubin_lublin_list.ENABLE_ENV: "1", rl.SWITCH_ENV: "0"}):
            self.assertEqual(len(rubin_lublin_list.load(session)), 1)
        self.assertEqual(session.gets, 1)

    def test_one_download_for_the_bot_and_the_recheck(self):
        db = DB()
        html = page(SHELBY)
        bot = rl.RubinLublinTrusteeBot()
        bot.session = Session(html)
        bot._report_health = lambda **k: None
        with patch.dict(os.environ, ON), patch.object(rl, "_supabase", return_value=db), \
                patch.object(rl, "MAX_OWNER_CHECKS", 0):
            bot.run()
            from src.bots.preforeclosure_review_bot import PreforeclosureReviewBot
            reviewer = PreforeclosureReviewBot()
            reviewer.session = Session(fail=True)
            checks = reviewer._list_checks([{"id": "n1", "firm": "Rubin Lublin TN, PLLC",
                                             "property_address": "7331 Woodshire Road, Memphis, TN 38125",
                                             "trustee_sale_date": "2027-01-19"}], {}, NOW, TODAY)
        self.assertEqual(checks["n1"]["status"], "confirmed")
        self.assertEqual((bot.session.gets, reviewer.session.gets), (1, 0))


# ── County owner of record ──────────────────────────────────────────────────


class OwnerCheckTests(RollTest):
    def test_one_parcel_on_the_roll_reaches_first_trace(self):
        self.use_roll([("SUMNER", "085 012.00 000 2026", "MAGNOLIA SPRINGS RD 1078", "SMITH JOHN A", 312000)])
        row = list_row()
        entry = check_entry(None, row, TODAY.isoformat())
        self.assertEqual((entry["status"], entry["write"]["property_value"], entry["write"]["owner_name_records"]),
                         ("matched", 312000, "SMITH JOHN A"))
        self.assertEqual(entry["evidence"]["value_as_of"], "2026-11-23")
        _, got = card(card_row(row, entry["evidence"]))
        self.assertEqual(got["route"], "first_trace_review")
        self.assertEqual(got["asset"]["parcel"], "085 012.00 000 2026")
        self.assertTrue(got["decider"]["verified"])
        # A check older than the card allows is not relied on.
        old = {**entry["evidence"], "checked_on": "2026-11-01"}
        _, stale = card(card_row(row, old))
        self.assertEqual(stale["route"], "research_hold")
        self.assertIn("too old", stale["route_reason"])

    def test_two_parcels_at_one_address_holds(self):
        self.use_roll([("SUMNER", "085 012.00 000 2026", "MAGNOLIA SPRINGS RD 1078", "SMITH JOHN A", 312000),
                       ("SUMNER", "085 012.01 000 2026", "MAGNOLIA SPRINGS RD 1078", "SMITH JOHN A", 40000)])
        row = list_row()
        entry = check_entry(None, row, TODAY.isoformat())
        self.assertEqual((entry["status"], entry["reason"], entry["write"]), ("held", "ambiguous_address", {}))
        _, got = card(card_row(row, entry["evidence"], owner_name_records=None))
        self.assertEqual(got["route"], "research_hold")
        self.assertIn("More than one parcel sits at this street in the Sumner County record", got["route_reason"])

    def test_unit_not_on_the_county_record_holds(self):
        self.use_roll([("SUMNER", "085 012.00 000 2026", "MAGNOLIA SPRINGS RD 1078", "SMITH JOHN A", 312000)])
        unit = ("12/18/2026", "26-05002", "1078 Magnolia Springs Road, Unit 4", "Portland", "37148", "Sumner")
        row = list_row(unit)
        self.assertEqual(row["property_address"], "1078 Magnolia Springs Road Unit 4, Portland, TN 37148")
        entry = check_entry(None, row, TODAY.isoformat())
        self.assertEqual((entry["status"], entry["reason"], entry["write"]), ("held", "unit_not_matched", {}))
        self.assertNotIn("owner", entry["evidence"])
        self.assertIn("names a unit", card_hold(entry["evidence"], "Sumner", TODAY))

    def test_no_county_owner_record_holds(self):
        self.use_roll([("SUMNER", "085 012.00 000 2026", "OTHER RD 5", "SMITH JOHN A", 312000)])
        cases = [(SUMNER, "The Sumner County record has no parcel at this street"),
                 (KNOX, "No permitted county record can be read for Knox County"),
                 (("12/01/2026", "26-04941", "105 Sunset Cir", "Centerville", "37033", "Hickman"),
                  "Hickman County is outside the state's county roll files")]
        for listing, text in cases:
            row = list_row(listing)
            entry = check_entry(None, row, TODAY.isoformat())
            self.assertEqual((entry["status"], entry["write"]), ("held", {}))
            _, got = card(card_row(row, entry["evidence"], owner_name_records=None))
            self.assertEqual(got["route"], "research_hold")
            self.assertTrue(got["route_reason"].startswith(text), got["route_reason"])
        # Never checked: the card says the check has not run, and holds.
        _, got = card(card_row(list_row(), None))
        self.assertIn("has not run", got["route_reason"])

    def test_a_failed_county_read_stores_nothing(self):
        class Down:
            def fetch(self, *a, **k):
                return None
        row = list_row(("12/18/2026", "26-05003", "813 Chadwell Dr", "Madison", "37115", "Davidson"))
        entry = check_entry(Down(), row, TODAY.isoformat())
        self.assertEqual((entry["status"], entry["evidence"], entry["write"]), ("unavailable", None, {}))

    def test_davidson_needs_one_metro_parcel_in_the_same_zip(self):
        class Metro:
            def __init__(self, features):
                self.features = features

            def fetch(self, url, **kw):
                self.where = kw["data"]["where"]
                return type("R", (), {"status_code": 200, "json": lambda s: {"features": self.features}})()

        rec = {"PropAddr": "813 CHADWELL DR", "PropZip": "37115", "Owner": "DOE JANE", "TotlAppr": 280000,
               "STANPAR": "05110001300"}
        row = list_row(("12/18/2026", "26-05003", "813 Chadwell Drive", "Madison", "37115", "Davidson"))
        one = Metro([{"attributes": rec}])
        entry = check_entry(one, row, TODAY.isoformat())
        self.assertEqual((entry["status"], entry["write"]["owner_name_records"]), ("matched", "DOE JANE"))
        self.assertEqual(one.where, "PropAddr IN ('813 CHADWELL DR')")
        two = check_entry(Metro([{"attributes": rec}, {"attributes": {**rec, "STANPAR": "05110001301"}}]),
                          row, TODAY.isoformat())
        self.assertEqual((two["status"], two["reason"]), ("held", "ambiguous_address"))
        elsewhere = check_entry(Metro([{"attributes": {**rec, "PropZip": "37216"}}]), row, TODAY.isoformat())
        self.assertEqual((elsewhere["status"], elsewhere["reason"]), ("held", "zip_differs"))

    def test_bot_writes_the_check_through_the_stored_procedure_once(self):
        self.use_roll([("SUMNER", "085 012.00 000 2026", "MAGNOLIA SPRINGS RD 1078", "SMITH JOHN A", 312000)])
        db = DB()
        bot, result = run_bot(db, page(SUMNER, KNOX), cap=10)
        self.assertEqual((result["owner_checked"], result["owner_matched"], result["owner_held"]), (2, 1, 1))
        row = next(r for r in db.rows if r["county"] == "Sumner")
        self.assertEqual((row["property_value"], row["property_value_source"], row["owner_name_records"]),
                         (312000, "comptroller", "SMITH JOHN A"))
        self.assertEqual(row["raw_payload"][OWNER_KEY]["parcel"], "085 012.00 000 2026")
        self.assertEqual(value_status(row)["status"], "verified")
        knox = next(r for r in db.rows if r["county"] == "Knox")
        self.assertEqual(knox["raw_payload"][OWNER_KEY]["reason"], "no_permitted_county_source")
        self.assertIsNone(knox.get("property_value"))
        # Checked rows are not read again within the week.
        _, again = run_bot(db, page(SUMNER, KNOX), cap=10, now=datetime(2026, 11, 29, tzinfo=timezone.utc))
        self.assertEqual(again.get("owner_checked", 0), 0)
        self.assertEqual(len(db.rpcs), 2)


# ── One lead per sale with a Memphis notice ─────────────────────────────────


class DuplicateTests(unittest.TestCase):
    def test_ranking_key_folds_case_and_spacing_only(self):
        self.assertEqual(rl.ranking_key("7331  Woodshire Rd, Memphis, TN 38125", "Shelby"),
                         rl.ranking_key("7331 WOODSHIRE RD, Memphis, TN 38125", "shelby"))
        self.assertNotEqual(rl.ranking_key("7331 Woodshire Road, Memphis", "Shelby"),
                            rl.ranking_key("7331 Woodshire Rd, Memphis", "Shelby"))

    def test_shelby_row_duplicating_a_newspaper_notice_is_one_lead(self):
        notice = {"id": "n1", "bot_source": "memphis_daily_news", "county": "shelby", "staging_status": "pending",
                  "property_address": "7331 Woodshire Rd, Memphis, TN 38125", "trustee_sale_date": "2027-01-19",
                  "pipeline_lead_key": "k"}
        plan = rl.dry_run(page(SHELBY, SUMNER), [notice], now=NOW, county_checks=False)
        shelby = next(r for r in plan["rows"] if r["county"] == "Shelby")
        self.assertEqual((shelby["ranking_duplicate_of"], shelby["same_sale_staged_by"]), (["n1"], ["memphis_daily_news"]))
        self.assertIn("duplicate", shelby["ranking_reasons"])
        self.assertEqual(shelby["route"], "research_hold")
        self.assertEqual(plan["ranking_duplicates"], 1)
        self.assertEqual(plan["cards_new_rows"]["removed_as_duplicate (ranking keeps the older record at this street)"], 1)
        # With a list read and an exact county owner, the card would otherwise
        # recommend a trace; off the ranked list it holds, so the sale is
        # worked once, on the notice's own card.
        check = {"status": "matched", "owner": "DOE JANE", "parcel": "077011  00021", "value": 300000,
                 "value_basis": "x", "checked_on": "2026-11-28", "source": "shelby_trustee_assessment_estimate"}
        row = list_row(SHELBY)
        _, ranked = card(card_row(row, check))
        _, dup = card(card_row(row, check, ranked=False))
        self.assertEqual((ranked["route"], dup["route"]), ("first_trace_review", "research_hold"))
        self.assertIn("Not on the ranked list", dup["route_reason"])

    def test_memphis_notice_without_a_zip_still_counts_as_the_same_sale(self):
        notice = {"id": "n2", "bot_source": "memphis_daily_news", "county": None, "staging_status": "pending",
                  "property_address": "7331 Woodshire Rd", "trustee_sale_date": "2027-01-19", "pipeline_lead_key": "k"}
        plan = rl.dry_run(page(SHELBY), [notice], now=NOW, county_checks=False)
        self.assertEqual((plan["same_sale_staged_by_another_source"], plan["ranking_duplicates"],
                          plan["same_sale_missed_by_ranking_key"]), (1, 0, 1))


class GateTests(unittest.TestCase):
    def test_gate_refuses_a_value_without_a_parcel_or_date(self):
        row = list_row()
        found = {"status": "matched", "parcel": None, "owner": "SMITH JOHN", "value": 1, "source": "comptroller",
                 "observed_on": "2026-11-23"}
        entry = gate(row, found, TODAY.isoformat())
        self.assertEqual((entry["status"], entry["reason"], entry["write"]), ("held", "no_parcel", {}))
        found.update(parcel="085 012.00 000", observed_on=None)
        self.assertEqual(gate(row, found, TODAY.isoformat())["reason"], "no_observation_date")


if __name__ == "__main__":
    unittest.main()
