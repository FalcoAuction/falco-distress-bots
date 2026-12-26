"""Owner of record: matching rules, name comparison, and the daily step.
No network and no database. Every person and address here is invented."""
import contextlib
import hashlib
import io
import json
import logging
import os
import sqlite3
import tempfile
import unittest
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

from src.bots import _owner_of_record as rules
from src.bots import _run_new
from src.bots import _trustee_list_owner as county_check
from src.bots import owner_of_record_bot as step
from src.bots._comptroller import SCHEMA, street_key_from_comptroller
from src.bots._hamilton_assessor_file import COLUMNS
from tests import _fake_supabase

TODAY = "2026-12-26"
NOW = datetime(2026, 12, 26, 15, 0, tzinfo=timezone.utc)
MARK = "ZZQMARKER"          # planted in every name; must never reach a log or a health row
OWNER = f"{MARK} ORVILLE T"
STREET = "12 Sampletest Ln, Faketown, TN 37000"


def row(id_="r1", county="Montgomery", address=STREET, raw=None, name=f"Orville T {MARK.title()}", **cols):
    return {"id": id_, "bot_source": "test_source", "county": county, "property_address": address, "full_name": name,
            "distress_type": "PRE_FORECLOSURE", "trustee_sale_date": None, "staging_status": "pending",
            "staged_at": "2026-12-20T00:00:00+00:00", "raw_payload": raw or {}, "phone_metadata": {}, **cols}


def shaped(**kw):
    return step.from_stored(row(**kw))


def mont(owner=OWNER, address="12 SAMPLETEST LN", parcel="063A B 01200 000"):
    return {"montgomery_gis": {"owner": owner, "parcel_id": parcel, "property_address": address}}


class Names(unittest.TestCase):
    def outcome(self, owner, notice):
        return rules.compare_names(owner, notice)["outcome"]

    def test_same_person(self):
        self.assertEqual(self.outcome("QUILLFEATHER ORVILLE T & QUILLFEATHER MABEL", "Orville T Quillfeather"), "same_person")
        self.assertEqual(self.outcome("QUILLFEATHER, ORVILLE", "Quillfeather, Orville"), "same_person")
        self.assertEqual(self.outcome("QUILLFEATHER ORVILLE ETUX MABEL", "Mabel Quillfeather"), "same_person")
        # a notice printed surname first, like the roll
        self.assertEqual(self.outcome("QUILLFEATHER ORVILLE", "QUILLFEATHER ORVILLE"), "same_person")
        self.assertEqual(self.outcome("QUILLFEATHER ORVILLE", ["Mabel Roe", "Orville Quillfeather"]), "same_person")

    def test_same_surname_is_not_the_same_person(self):
        self.assertEqual(self.outcome("QUILLFEATHER ORVILLE", "Mabel Quillfeather"), "same_surname")
        self.assertEqual(self.outcome("QUILLFEATHER ORVILLE", "MABEL QUILLFEATHER"), "same_surname")
        # father and son, and two people one initial apart
        self.assertEqual(self.outcome("QUILLFEATHER ORVILLE JR", "Orville Quillfeather"), "same_surname")
        self.assertEqual(self.outcome("QUILLFEATHER ORVILLE T", "Orville B Quillfeather"), "same_surname")
        self.assertEqual(self.outcome("QUILLFEATHER ORVILLE T", "QUILLFEATHER ORVILLE B"), "same_surname")

    def test_different(self):
        self.assertEqual(self.outcome("QUILLFEATHER ORVILLE", "Mabel Roe"), "different")
        # a shared first name is not a tie
        self.assertEqual(self.outcome("QUILLFEATHER ORVILLE", "ORVILLE ROE"), "different")
        self.assertEqual(self.outcome("QUILLFEATHER ORVILLE", "Roe Holdings LLC"), "different")

    def test_entity_owner(self):
        got = rules.compare_names("SAMPLETEST HOLDINGS LLC", "Orville Quillfeather")
        self.assertEqual((got["outcome"], got["entity_kind"], got["names_notice_party"]), ("entity_owner", "company", False))
        got = rules.compare_names("ESTATE OF ORVILLE QUILLFEATHER", "Orville Quillfeather")
        self.assertEqual((got["outcome"], got["entity_kind"], got["names_notice_party"]), ("entity_owner", "estate", True))
        self.assertEqual(rules.compare_names("QUILLFEATHER FAMILY TRUST", None)["entity_kind"], "trust")

    def test_cannot_tell(self):
        self.assertEqual(self.outcome("QUILLFEATHER ORVILLE", None), "cannot_tell")
        self.assertEqual(self.outcome("QUILLFEATHER ORVILLE", "Quillfeather"), "cannot_tell")
        self.assertEqual(self.outcome("", "Orville Quillfeather"), "cannot_tell")


class Matching(unittest.TestCase):
    def test_one_parcel_at_the_street_is_a_match(self):
        f = rules.from_blocks(shaped(raw=mont()), TODAY)
        self.assertEqual((f["status"], f["match"], f["via"]), ("matched", "address_one_parcel", "row:montgomery_gis"))
        self.assertEqual(f["owner"], OWNER)
        self.assertEqual(f["name_check"], {"outcome": "same_person", "basis": "middle_confirmed", "compared_with": "full_name"})
        self.assertFalse(f["read_date_known"])          # this stored block carries no read date
        self.assertEqual(f["written_by"], rules.WRITER)

    def test_parcel_printed_on_the_document_is_an_exact_match(self):
        raw = {"parcel": "999 99 0Z 999.00", "padctn": {"owner": OWNER, "parcel": "999 99 0Z 999.00", "checked_at": "2026-12-01"}}
        f = rules.from_blocks(shaped(county="Davidson", raw=raw), TODAY)
        self.assertEqual((f["status"], f["match"], f["read_on"]), ("matched", "parcel_exact", "2026-12-01"))

    def test_bulk_street_match_is_not_a_match(self):
        for county, raw in (
                ("Davidson", {"padctn": {"owner": OWNER, "parcel": "999 99 0Z 999.00"}}),
                ("Davidson", {"metro_parcel": {"owner": OWNER, "parcel": "99999099900"}}),
                ("Hamilton", {"hamilton_assessor": {"owner": OWNER, "parcel": "145K-B-007"}}),
                ("Sumner", {"comptroller_parcel": {"owner": OWNER, "parcelid": "999 099Z Z 09900 000 2026",
                                                   "method": "address", "county": "SUMNER"}})):
            f = rules.from_blocks(shaped(county=county, raw=raw), TODAY)
            self.assertEqual(f["status"], "unconfirmed", raw)
            self.assertNotIn("owner", f)
            self.assertNotIn(MARK, json.dumps(f))

    def test_record_found_by_the_notice_name_is_not_used(self):
        for method in ("debtor_name", "owner_name", "land_lane"):
            raw = {"comptroller_parcel": {"owner": OWNER, "parcelid": "999 099Z Z 09900 000 2026", "method": method}}
            self.assertIsNone(rules.from_blocks(shaped(county="Sumner", raw=raw), TODAY))

    def test_parcel_that_differs_from_the_document(self):
        raw = {"parcel": "063A B 01300 000", **mont()}
        f = rules.from_blocks(shaped(raw=raw), TODAY)
        self.assertEqual((f["status"], f["reason"]), ("not_matched", "parcel_differs_from_the_document"))
        self.assertNotIn("owner", f)

    def test_first_street_word_alone_is_not_the_street(self):
        f = rules.from_blocks(shaped(raw=mont(address="12 SAMPLETEST RIDGE RD")), TODAY)
        self.assertEqual((f["status"], f["reason"]), ("not_matched", "street_differs"))

    def test_unit_missing_from_the_county_record(self):
        f = rules.from_blocks(shaped(address="12 Sampletest Ln Unit 4, Faketown, TN", raw=mont()), TODAY)
        self.assertEqual((f["status"], f["reason"]), ("not_matched", "unit_not_on_the_county_record"))

    def test_record_in_another_county(self):
        f = rules.from_blocks(shaped(county="Robertson", raw=mont()), TODAY)
        self.assertEqual((f["status"], f["reason"]), ("not_matched", "record_is_in_another_county"))

    def test_held_or_unmatched_checks_and_empty_owners_give_nothing(self):
        raw = {"trustee_list_parcel": {"status": "held", "reason": "ambiguous_address", "owner": OWNER},
               "montgomery_gis": {"status": "not_found"}, "rutherford_arcgis": {"owner": " ", "parcel_id": "1"}}
        self.assertIsNone(rules.from_blocks(shaped(raw=raw), TODAY))

    def test_roles_say_what_the_name_is(self):
        ruth = {"rutherford_arcgis": {"owner": OWNER, "parcel_id": "R1", "property_address": "12 SAMPLETEST LN"}}
        self.assertEqual(rules.from_blocks(shaped(county="Rutherford", raw=ruth), TODAY)["role"], rules.ROLE_GRANTEE)
        bill = {"appointment_county_evidence": {"roll_owner": OWNER, "parcel_id": "099099  00099", "checked_on": "2026-12-20"}}
        f = rules.from_blocks(shaped(county="Shelby", raw=bill), TODAY)
        self.assertEqual((f["role"], f["source"], f["read_on"]), (rules.ROLE_BILL, "shelby_trustee_bill", "2026-12-20"))

    def test_old_layer_is_flagged_stale(self):
        raw = {"williamson_inigo": {"owner": OWNER, "parcel_id": "W1", "property_address": "12 SAMPLETEST LN",
                                    "source_layer": "brentwood", "checked_at": "2026-12-20"}}
        f = rules.from_blocks(shaped(county="Williamson", raw=raw), TODAY)
        self.assertEqual((f["status"], f["read_on"], f["stale"]), ("matched", "2025-04-07", True))

    def test_several_parcels_from_a_county_answer_are_never_a_match(self):
        found = {"status": "held", "reason": "ambiguous_address", "candidate_parcels": ["A", "B"], "owner": OWNER}
        f = rules.from_county_answer(shaped(), found, TODAY, "local_roll:comptroller")
        self.assertEqual((f["status"], f["reason"], f["candidate_count"]), ("not_matched", "several_parcels_at_this_street", 2))
        self.assertNotIn("owner", f)
        self.assertNotIn(MARK, json.dumps(f))

    def test_other_county_answers(self):
        answer = lambda **kw: rules.from_county_answer(shaped(), kw, TODAY, "local_roll:comptroller")
        self.assertIsNone(answer(status="unavailable", reason="county_roll_not_loaded"))
        self.assertEqual(answer(status="held", reason="no_county_address")["reason"], "no_parcel_at_this_street")
        self.assertEqual(answer(status="matched", parcel="P1", owner="")["reason"], "county_record_names_no_owner")
        self.assertEqual(answer(status="matched", parcel="P1", owner=OWNER, record_address="12 OTHERTEST LN")["reason"],
                         "street_differs")
        good = answer(status="matched", parcel="P1", owner=OWNER, record_address="SAMPLETEST LN 12",
                      source="comptroller", observed_on="2026-12-18", owner_source="Roll")
        self.assertEqual((good["status"], good["match"], good["read_on"]), ("matched", "address_one_parcel", "2026-12-18"))

    def test_reviewed_or_foreign_findings_are_locked(self):
        mine = {"status": "matched", "written_by": rules.WRITER, "checked_on": "2026-12-01"}
        self.assertFalse(rules.locked(mine))
        self.assertTrue(rules.locked({**mine, "reviewed_by": "operator"}))
        self.assertTrue(rules.locked({**mine, "set_by": "operator"}))
        self.assertTrue(rules.locked({"status": "matched", "owner": "typed by hand"}))
        self.assertFalse(rules.due({**mine, "reviewed_at": "2026-12-02"}, "2027-06-01"))
        self.assertFalse(rules.due(mine, "2026-12-26"))
        self.assertTrue(rules.due(mine, "2027-02-01"))
        self.assertTrue(rules.due({**mine, "status": "unconfirmed"}, "2026-12-09"))

    def test_order_puts_a_sale_still_ahead_first(self):
        rows = [{"id": "new", "staged_at": "2026-12-25"}, {"id": "old", "staged_at": "2026-11-01"},
                {"id": "ranked", "rank": 3, "staged_at": "2026-10-01"}, {"id": "past", "trustee_sale_date": "2026-12-01"},
                {"id": "later", "trustee_sale_date": "2027-02-01"}, {"id": "soon", "trustee_sale_date": "2026-12-30"}]
        self.assertEqual([r["id"] for r in rules.ordered(rows, TODAY)], ["soon", "later", "ranked", "new", "old", "past"])


class _Query(_fake_supabase.Query):
    """The fake query, plus two things the live table needs from this bot:
    a filter or an order on raw_payload is recorded as a violation (that test
    is what made the live read take 7.6 s), and order() may be called twice."""

    def __init__(self, client, table):
        super().__init__(client, table)
        self.orders = []

    def _add(self, record, test):
        if self.table == step.TABLE and "raw_payload" in str(record[1]):
            self.client.violations.append(("filter", record[1]))
        return super()._add(record, test)

    def order(self, column, desc=False, **_):
        if self.table == step.TABLE and "raw_payload" in column:
            self.client.violations.append(("order", column))
        self.orders.append((column, desc))
        return self

    def execute(self):
        rows = self.client.tables.setdefault(self.table, [])
        for column, desc in reversed(self.orders):      # stable sorts, last key first
            rows.sort(key=lambda r: (_fake_supabase._path(r, column) is None, _fake_supabase._path(r, column)), reverse=desc)
        if self.select_text and "raw_payload" in self.select_text and self.table == step.TABLE \
                and not any(f[0] == "in" and f[1] == "id" for f in self.filters):
            self.client.violations.append(("payload_read_not_by_id", self.select_text[:40]))
        return super().execute()


class FakeClient(_fake_supabase.FakeClient):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.violations = []

    def table(self, name):
        return _Query(self, name)

    def full_rows_read(self):
        return sum(r["rows"] for r in self.reads if r["table"] == step.TABLE and r["select"] == step.SELECT)


def comptroller_db(folder, parcels):
    """A tiny county roll: (parcelid, 'STREET NAME 12', owner)."""
    path = Path(folder) / "index.sqlite"
    con = sqlite3.connect(str(path))
    con.executescript(SCHEMA)
    for pid, address, owner in parcels:
        con.execute(f"INSERT INTO parcels VALUES ({','.join('?' * 23)})",
                    ("SUMNER", pid, street_key_from_comptroller(address), "FAKETOWN", owner, "", owner.split()[0], None,
                     "", "", "TN", "", "00", "", 100000.0, 0.0, 0.0, 1, "", 0.0, "", "", address))
    con.commit()
    con.close()
    return path


def hamilton_copy(folder, parcels):
    """A saved copy of the county export: (map, parcel, 'NUM STREET', owner)."""
    buf = io.StringIO()
    buf.write(",".join(COLUMNS) + "\n")
    for map_, parcel, address, owner in parcels:
        rec = dict.fromkeys(COLUMNS, "")
        rec.update(MAP=map_, GROUP="B", PARCEL=parcel, OWNER_NAME_1=owner, ST_ADDRESS=address,
                   STATE_GRID=f"{map_}B{parcel}", LAND_VALUE="1", BUILD_VALUE="1", APPRAISED_VALUE="100000", ASSESSED_VALUE="1")
        buf.write(",".join(rec[c] for c in COLUMNS) + "\n")
    archive = io.BytesIO()
    with zipfile.ZipFile(archive, "w") as z:
        z.writestr("AssessorExport.csv", buf.getvalue())
    content = archive.getvalue()
    Path(folder, "hamilton_assessor.zip").write_bytes(content)
    Path(folder, "hamilton_assessor.json").write_text(json.dumps({
        "sha256": hashlib.sha256(content).hexdigest(), "stamp": "Fri, 18 Dec 2026 10:00:00 GMT", "rows": len(parcels),
        "saved_at": "2026-12-20T12:00:00+00:00"}))


def fail(*_a, **_k):
    raise AssertionError("this path must not be used")


class Step(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        env = {k: v for k, v in os.environ.items()
               if not k.startswith("OWNER_OF_RECORD") and k not in ("FALCO_SHELBY_OWNER_LOOKUP", "FALCO_SOURCE_COPY_DIR")}
        patches = [mock.patch.dict(os.environ, env, clear=True),
                   mock.patch.object(county_check, "COMPTROLLER_DB", Path(self.tmp.name) / "absent.sqlite"),
                   mock.patch.object(county_check, "COMPTROLLER_STATE", Path(self.tmp.name) / "absent.json")]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)

    def bot(self, client=None, offline=False):
        bot = step.OwnerOfRecordBot(client=client, now=NOW, offline=offline)
        bot.fetch = mock.Mock(side_effect=fail)     # no test here may reach the network
        self.addCleanup(lambda: self.assertEqual(bot.fetch.call_count, 0))
        return bot

    def run_step(self, client):
        with mock.patch.object(step, "_supabase", return_value=client), \
                mock.patch("src.bots._base._supabase", return_value=client):
            bot = self.bot(client)
            result = bot.run()
        self.assertEqual(client.violations, [])
        return bot, result

    def test_candidate_reads_never_touch_raw_payload_and_stay_inside_the_cap(self):
        many = [row(f"s{i:03d}", raw=mont(), trustee_sale_date=f"2027-01-{1 + i % 28:02d}") for i in range(260)]
        many += [row(f"n{i:03d}", raw=mont(), staged_at=f"2026-12-{1 + i % 25:02d}T00:00:00+00:00") for i in range(150)]
        done = {"status": "matched", "written_by": rules.WRITER, "checked_on": TODAY}
        many += [row(f"d{i:03d}", raw={**mont(), rules.KEY: done}, trustee_sale_date="2026-12-27") for i in range(130)]
        client = FakeClient(staging=many)
        with mock.patch.object(step, "MAX_PER_RUN", 40), mock.patch.object(step, "SALE_PAGE", 100):
            _, result = self.run_step(client)
        self.assertEqual(client.violations, [])
        self.assertEqual((result["staged"], result["checked"]), (40, 40))
        self.assertLessEqual(client.full_rows_read(), 40 + step.ID_BATCH)
        self.assertEqual(client.full_rows_read(), 40)
        # the 130 finished rows sort first and are passed over on one small path each
        self.assertEqual(result["checked_recently"], 130)
        worked = [i["id"] for _, args in client.rpcs for i in args["p_rows"]]
        self.assertTrue(all(i.startswith("s") for i in worked))
        self.assertEqual(worked[0], "s000")                     # soonest sale first
        for r in client.staging_reads():
            if "raw_payload" in r["select"]:
                self.assertLessEqual(r["rows"], step.ID_BATCH)
            else:
                self.assertNotIn("full_name", r["select"])      # id reads carry small columns only

    def test_sale_day_longer_than_a_page_is_read_to_its_end(self):
        client = FakeClient(staging=[row(f"s{i:02d}", raw=mont(), trustee_sale_date="2027-01-05") for i in range(25)]
                            + [row("z", raw=mont(), trustee_sale_date="2027-01-09")])
        with mock.patch.object(step, "SALE_PAGE", 10):
            ids = self.bot(client)._sale_ahead_ids(TODAY)
        self.assertEqual(ids, [f"s{i:02d}" for i in range(25)] + ["z"])
        with mock.patch.object(step, "SALE_PAGE", 10), mock.patch.object(step, "SALE_PAGES", 2):
            self.assertEqual(len(self.bot(client)._sale_ahead_ids(TODAY)), 20)      # hard cap on requests
        self.assertEqual(client.violations, [])

    def test_local_comptroller_roll_one_parcel_or_nothing(self):
        db = comptroller_db(self.tmp.name, [("P1", "SAMPLETEST LN 12", OWNER), ("P2", "TWINTEST RD 40", OWNER),
                                            ("P3", "TWINTEST RD 40", f"{MARK} OTHER")])
        with mock.patch.object(county_check, "COMPTROLLER_DB", db):
            bot = self.bot(offline=True)
            one = bot.resolve(shaped(county="Sumner"), TODAY)
            two = bot.resolve(shaped(county="Sumner", address="40 Twintest Rd, Faketown, TN"), TODAY)
            none = bot.resolve(shaped(county="Sumner", address="99 Nowhere Test Ct, Faketown, TN"), TODAY)
        self.assertEqual((one["status"], one["match"], one["via"], one["owner"]),
                         ("matched", "address_one_parcel", "local_roll:comptroller", OWNER))
        self.assertEqual((two["status"], two["reason"], two["candidate_count"]),
                         ("not_matched", "several_parcels_at_this_street", 2))
        self.assertNotIn("owner", two)
        self.assertEqual(none["reason"], "no_parcel_at_this_street")

    def test_local_hamilton_copy_is_read_without_a_download(self):
        hamilton_copy(self.tmp.name, [("145K", "007", "12 SAMPLETEST LN", OWNER), ("146A", "001", "40 TWINTEST RD", OWNER),
                                      ("146A", "002", "40 TWINTEST RD", OWNER)])
        with mock.patch.dict(os.environ, {"FALCO_SOURCE_COPY_DIR": self.tmp.name}):
            bot = self.bot(offline=True)
            one = bot.resolve(shaped(county="Hamilton", address="12 Sampletest Ln, Chattanooga, TN"), TODAY)
            two = bot.resolve(shaped(county="Hamilton", address="40 Twintest Rd, Chattanooga, TN"), TODAY)
        self.assertEqual((one["status"], one["via"], one["read_on"]), ("matched", "local_roll:hamilton", "2026-12-18"))
        self.assertEqual(two["reason"], "several_parcels_at_this_street")

    def test_missing_local_file_waits_instead_of_guessing(self):
        bot = self.bot(FakeClient())
        self.assertIsNone(bot.resolve(shaped(county="Sumner"), TODAY))
        self.assertIsNone(bot.resolve(shaped(county="Hamilton"), TODAY))
        out = bot.process([shaped(county="Sumner")], write=False, today=TODAY)
        self.assertEqual(out["counts"], {"deferred": 1})

    def test_counties_with_no_source_say_so(self):
        bot = self.bot(FakeClient())
        self.assertEqual(bot.resolve(shaped(county="Knox"), TODAY)["reason"], "no_permitted_county_source")
        self.assertEqual(bot.resolve(shaped(county="Davidson"), TODAY)["reason"], "no_county_record_on_the_row")
        self.assertEqual(bot.resolve(shaped(county=None), TODAY)["reason"], "no_county")
        self.assertEqual(bot.resolve(shaped(county="Sumner", address="Lot 4 Test Subdivision"), TODAY)["reason"],
                         "no_usable_address")

    # ── allowance ───────────────────────────────────────────────────────────

    def health(self, bot_source, fetched, finished=True, started="2026-12-26T13:00:00+00:00"):
        return {"bot_source": bot_source, "fetched_count": fetched, "started_at": started,
                "finished_at": "2026-12-26T13:05:00+00:00" if finished else None}

    def test_allowance_arithmetic(self):
        self.assertEqual(step.allowance(200, 200, 15), 0)
        self.assertEqual(step.allowance(200, 230, 15), 0)
        self.assertEqual(step.allowance(200, 195, 15), 5)
        self.assertEqual(step.allowance(200, 0, 15), 15)
        self.assertEqual(step.allowance(200, None, 15), 0)

    def test_lookups_are_off_unless_named(self):
        self.assertEqual(step.lookups_enabled(), set())
        client = FakeClient()
        client.tables["bot_run_health"] = [self.health("rutherford_assessor", 0)]
        bot = self.bot(client)
        with mock.patch.object(bot, "_lookup", side_effect=fail) as lookup:
            f = bot.resolve(shaped(county="Rutherford"), TODAY)
        lookup.assert_not_called()
        self.assertEqual(f["reason"], "no_county_record_on_the_row")

    def test_source_at_its_limit_is_not_called(self):
        cases = {"at the limit": [self.health("rutherford_assessor", 200)],
                 "did not run": [],
                 "did not finish": [self.health("rutherford_assessor", 3, finished=False)],
                 "an earlier run": [self.health("rutherford_assessor", 3, started="2026-12-26T03:00:00+00:00")]}
        for label, rows in cases.items():
            client = FakeClient()
            client.tables["bot_run_health"] = rows
            with mock.patch.dict(os.environ, {"OWNER_OF_RECORD_LOOKUPS": "rutherford"}):
                bot = self.bot(client)
            with mock.patch.object(bot, "_lookup", side_effect=fail) as lookup:
                self.assertIsNone(bot.resolve(shaped(county="Rutherford"), TODAY), label)
            lookup.assert_not_called()
            self.assertEqual(bot.budget.used["rutherford"], 0, label)

    def test_only_what_the_county_bot_left_is_used(self):
        client = FakeClient()
        client.tables["bot_run_health"] = [self.health("rutherford_assessor", 198)]
        with mock.patch.dict(os.environ, {"OWNER_OF_RECORD_LOOKUPS": "rutherford"}):
            bot = self.bot(client)
        answer = {"status": "matched", "parcel": "R1", "owner": OWNER, "record_address": "12 SAMPLETEST LN",
                  "source": "rutherford_assessor", "observed_on": TODAY, "role": rules.ROLE_GRANTEE}
        with mock.patch.object(bot, "_lookup", return_value=answer) as lookup:
            got = [bot.resolve(shaped(id_=f"r{i}", county="Rutherford"), TODAY) for i in range(5)]
        self.assertEqual(lookup.call_count, 2)
        self.assertEqual([g and g["status"] for g in got], ["matched", "matched", None, None, None])
        self.assertEqual(got[0]["via"], "county_lookup:rutherford")

    def test_failed_county_read_is_not_an_empty_answer(self):
        client = FakeClient()
        client.tables["bot_run_health"] = [self.health("montgomery_assessor", 0)]
        with mock.patch.dict(os.environ, {"OWNER_OF_RECORD_LOOKUPS": "montgomery"}):
            bot = self.bot(client)
        county = mock.Mock()
        county._lookup.return_value = None          # the county bot returns None for a miss and for a failed read
        bot._county_bots["montgomery"] = county
        bot._last_status = None
        self.assertIsNone(bot.resolve(shaped(), TODAY))
        bot._last_status = 200
        county._lookup.side_effect = lambda a: setattr(bot, "_last_status", 200)
        self.assertEqual(bot.resolve(shaped(id_="r2"), TODAY)["reason"], "no_single_parcel_at_this_street")

    # ── Shelby ──────────────────────────────────────────────────────────────

    def test_shelby_is_never_read(self):
        from src.bots import _owner_lookup, _shelby_trustee_value, code_case_values_bot, shelby_assessor_bot
        client = FakeClient()
        client.tables["bot_run_health"] = [self.health(n, 0) for n in ("rutherford_assessor", "montgomery_assessor",
                                                                       "davidson_parcels", "shelby_assessor")]
        bill = {"appointment_county_evidence": {"roll_owner": OWNER, "parcel_id": "099099  00099", "checked_on": "2026-12-20"}}
        trap = mock.Mock(side_effect=fail)      # a call is counted even if something catches the error
        with mock.patch.dict(os.environ, {"OWNER_OF_RECORD_LOOKUPS": "shelby,rutherford,montgomery,davidson"}), \
                mock.patch.object(_owner_lookup, "search_shelby", trap), \
                mock.patch.object(_owner_lookup, "shelby_value", trap), \
                mock.patch.dict(_owner_lookup.SEARCHERS, {"shelby": trap}), \
                mock.patch.object(_owner_lookup, "lookup", trap), \
                mock.patch.object(_shelby_trustee_value, "lookup", trap), \
                mock.patch.object(code_case_values_bot.CodeCaseValuesBot, "_shelby", trap), \
                mock.patch.object(shelby_assessor_bot.ShelbyAssessorBot, "_lookup", trap):
            self.assertNotIn("shelby", step.lookups_enabled())
            bot = self.bot(client)          # any request at all fails the test
            with mock.patch.object(bot, "_lookup", side_effect=fail) as lookup:
                bot.process([shaped(id_="s3", county="Shelby", address="14 Sampletest Ln, Memphis, TN")], write=False, today=TODAY)
            lookup.assert_not_called()
            bare = bot.resolve(shaped(county="Shelby", address="12 Sampletest Ln, Memphis, TN"), TODAY)
            held = bot.resolve(shaped(id_="s2", county="Shelby County", address="12 Sampletest Ln, Memphis, TN", raw=bill), TODAY)
            self.assertNotIn("FALCO_SHELBY_OWNER_LOOKUP", os.environ)
            self.assertNotIn("shelby", _owner_lookup.supported_counties())
        self.assertEqual(bare["reason"], "no_county_record_on_the_row")
        self.assertEqual((held["status"], held["via"]), ("matched", "row:appointment_county_evidence"))
        self.assertEqual(trap.call_count, 0)
        self.assertNotIn("shelby", step.LOOKUP_OWNERS)
        self.assertEqual(bot.budget.used, {})

    # ── the scheduled run ───────────────────────────────────────────────────

    def staging(self):
        reviewed = {"status": "matched", "owner": "KEPT BY HAND", "written_by": rules.WRITER, "reviewed_by": "operator",
                    "checked_on": "2026-01-01"}
        return [
            row("soon", raw=mont(), trustee_sale_date="2027-01-05", owner_name_records=None, property_value=None),
            row("later", raw=mont(owner=f"{MARK} HOLDINGS LLC"), trustee_sale_date="2027-02-01"),
            row("recent", county="Knox", staged_at="2026-12-24T00:00:00+00:00"),
            row("reviewed", raw={**mont(), rules.KEY: reviewed}, trustee_sale_date="2027-01-02"),
            row("by_hand", raw={**mont(), rules.KEY: {"owner": "TYPED IN", "checked_on": "2026-01-01"}},
                trustee_sale_date="2027-01-03"),
            row("rejected", raw=mont(), trustee_sale_date="2027-01-04", staging_status="rejected"),
            row("old", raw=mont(), staged_at="2026-06-01T00:00:00+00:00"),
        ]

    def test_run_writes_one_block_and_nothing_else(self):
        client = FakeClient(staging=self.staging())
        before = {r["id"]: {k: v for k, v in r.items() if k != "raw_payload"} for r in client.tables[step.TABLE]}
        bot, result = self.run_step(client)
        self.assertEqual((result["status"], result["staged"]), ("ok", 3))
        self.assertEqual(client.written_ids(), ["later", "recent", "soon"])
        self.assertEqual(client.updates, [])                    # no column is set
        for _, args in client.rpcs:
            for item in args["p_rows"]:
                self.assertEqual(set(item), {"id", "raw_patch"})
                self.assertEqual(set(item["raw_patch"]), {rules.KEY})
        for r in client.tables[step.TABLE]:
            self.assertEqual({k: v for k, v in r.items() if k != "raw_payload"}, before[r["id"]])
        self.assertEqual(client.row("soon")["raw_payload"][rules.KEY]["name_check"]["outcome"], "same_person")
        self.assertEqual(client.row("later")["raw_payload"][rules.KEY]["name_check"]["outcome"], "entity_owner")
        self.assertEqual(client.row("recent")["raw_payload"][rules.KEY]["reason"], "no_permitted_county_source")
        # a sale still ahead is worked first
        self.assertEqual([i["id"] for i in client.rpcs[0][1]["p_rows"]], ["soon", "later", "recent"])
        self.assertEqual(result["name:same_person"], 1)

    def test_reviewed_and_hand_set_findings_are_never_replaced(self):
        client = FakeClient(staging=self.staging())
        self.run_step(client)
        self.assertEqual(client.row("reviewed")["raw_payload"][rules.KEY]["owner"], "KEPT BY HAND")
        self.assertEqual(client.row("by_hand")["raw_payload"][rules.KEY], {"owner": "TYPED IN", "checked_on": "2026-01-01"})
        self.assertNotIn(rules.KEY, client.row("rejected")["raw_payload"])
        self.assertNotIn(rules.KEY, client.row("old")["raw_payload"])       # outside every window

    def test_finding_set_while_the_batch_was_open_is_kept(self):
        client = FakeClient(staging=[row("soon", raw=mont(), trustee_sale_date="2027-01-05")])
        bot = self.bot(client)
        rows = bot.candidates(TODAY, 10, __import__("collections").Counter())
        client.row("soon")["raw_payload"][rules.KEY] = {"owner": "TYPED IN", "reviewed_by": "operator"}
        out = bot.process(rows, write=True, today=TODAY)
        self.assertEqual(out["counts"]["left_alone_changed_meanwhile"], 1)
        self.assertEqual(client.rpcs, [])
        self.assertEqual(client.row("soon")["raw_payload"][rules.KEY]["owner"], "TYPED IN")

    def test_second_run_leaves_fresh_findings_alone(self):
        client = FakeClient(staging=self.staging())
        self.run_step(client)
        first = len(client.rpcs)
        _, again = self.run_step(client)
        self.assertEqual((again["status"], again["staged"], len(client.rpcs)), ("all_dupes", 0, first))

    def test_no_names_in_logs_or_health_rows(self):
        client = FakeClient(staging=self.staging() + [row("broken", raw=mont(), trustee_sale_date="2027-01-06")])
        out, err = io.StringIO(), io.StringIO()
        handler = logging.StreamHandler(err)
        logging.getLogger().addHandler(handler)
        self.addCleanup(logging.getLogger().removeHandler, handler)
        real = step.OwnerOfRecordBot.resolve

        def resolve(bot, r, today):
            if r["id"] == "broken":
                raise RuntimeError(f"county said {OWNER} at {STREET}")
            return real(bot, r, today)

        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err), \
                self.assertLogs("bot.owner_of_record", level="WARNING") as logs, \
                mock.patch.object(step.OwnerOfRecordBot, "resolve", resolve), \
                mock.patch.object(client, "rpc", side_effect=RuntimeError(f"write of {OWNER} refused")):
            _, result = self.run_step(client)
        self.assertEqual((result["row_failed"], result["write_failed"]), (1, 1))
        health = json.dumps([client.inserts, client.updates, result], default=str)
        for text in (health, out.getvalue(), err.getvalue(), "\n".join(logs.output)):
            self.assertNotIn(MARK, text.upper())
            self.assertNotIn("SAMPLETEST", text.upper())
        notes = [u["patch"]["notes"] for u in client.updates if u["table"] == "bot_run_health" and u["patch"].get("notes")]
        self.assertTrue(notes or any(t == "bot_run_health" for t, _ in client.inserts))

    def test_failed_reads_fail_the_run_and_say_only_the_error_type(self):
        client = mock.Mock()
        client.table.side_effect = RuntimeError(f"timeout reading {OWNER}")
        with mock.patch.object(step, "_supabase", return_value=client), \
                mock.patch("src.bots._base._supabase", return_value=None):
            result = self.bot(client).run()
        self.assertEqual((result["status"], result["error"]), ("failed", "RuntimeError"))

    def test_safe_without_credentials(self):
        with mock.patch.object(step, "_supabase", return_value=None), \
                mock.patch("src.bots._base._supabase", return_value=None):
            result = step.OwnerOfRecordBot(now=NOW).run()
        self.assertEqual(result["status"], "no_supabase")
        self.assertIn("no_supabase", _run_new.COMPLETE_STATUSES)

    def test_registered_after_the_county_bots_and_not_critical(self):
        names = [n for n, _ in _run_new.NEW_BOTS]
        self.assertGreater(names.index("owner_of_record"), names.index("free_county_completion"))
        for county_bot in ("rutherford_assessor", "montgomery_assessor", "davidson_parcels", "hamilton_assessor",
                           "comptroller_parcels", "preforeclosure_review"):
            self.assertGreater(names.index("owner_of_record"), names.index(county_bot))
        self.assertNotIn("owner_of_record", _run_new.CRITICAL_BOTS | _run_new.QUICK_REVIEW_BOTS)
        from src.bots._paid import PAID_BOTS
        self.assertNotIn("owner_of_record", PAID_BOTS)

    def test_dry_run_reads_only_the_fixture_and_prints_counts(self):
        path = Path(self.tmp.name) / "rows.json"
        path.write_text(json.dumps(self.staging()), encoding="utf-8")
        out = io.StringIO()
        with mock.patch.object(step, "_supabase", side_effect=fail), mock.patch.object(step.OwnerOfRecordBot, "fetch", fail), \
                contextlib.redirect_stdout(out):
            self.assertEqual(step.main(["--fixture", str(path)]), 0)
        counts = json.loads(out.getvalue())
        self.assertEqual((counts["matched"], counts["left_alone_reviewed"], counts["name:entity_owner"]), (4, 2, 1))
        self.assertTrue(all(isinstance(v, int) for v in counts.values()))
        self.assertNotIn(MARK, out.getvalue().upper())


if __name__ == "__main__":
    unittest.main()
