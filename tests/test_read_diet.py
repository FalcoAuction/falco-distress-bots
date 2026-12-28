"""Three staging readers ask the database for less and write the same.

Each bot is run against an in-memory table that mixes pending, verified,
promoted and rejected rows (and one row with no status). The same table is
also run through a copy of the reader as it was before the change, kept
below, and the two sets of writes are compared. Then the request itself is
pinned: the filter that must be there, the wide column that must not.

Every person, address and notice here is invented.

    python -m unittest tests.test_read_diet -v
"""

from __future__ import annotations

import copy
import os
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

os.environ["NEXT_PUBLIC_SUPABASE_URL"] = ""
os.environ["SUPABASE_SERVICE_ROLE_KEY"] = ""
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from _fake_supabase import FakeClient  # noqa: E402
from src.bots import asset_profile_bot, cre_review_bot, notice_reparse_bot  # noqa: E402
from src.bots._asset_profile import asset_profile  # noqa: E402
from src.bots._slim_read import in_play, live_only  # noqa: E402

STAGING = "homeowner_requests_staging"
STATUSES = ("pending", "verified", "promoted", "rejected", None)
LIVE_ONLY = ("or", "staging_status.is.null,staging_status.neq.rejected")
BULK = "x" * 600                                  # the part of a payload a light scan must not download
START = "00000000-0000-0000-0000-000000000000"


def rid(n):
    return f"{n:08d}-0000-0000-0000-000000000000"


def run_with(module, client):
    with mock.patch.object(module, "_supabase", lambda: client):
        return module.run()


def without_stamp_time(rows):
    """Table contents with the one field that holds the time of the write removed."""
    rows = copy.deepcopy(rows)
    for r in rows:
        raw = r.get("raw_payload")
        if isinstance(raw, dict) and isinstance(raw.get("notice_reparse"), dict):
            raw["notice_reparse"].pop("at", None)
    return rows


def writes(client):
    """(id, patch) for every update that touched a row, in order."""
    out = []
    for u in client.updates:
        patch = without_stamp_time([u["patch"]])[0]
        out.extend((i, patch) for i in u["ids"])
    return out


class LiveOnlyTests(unittest.TestCase):
    def test_same_rows_as_in_play(self):
        rows = [{"id": rid(i), "staging_status": s} for i, s in enumerate(STATUSES, start=1)]
        client = FakeClient(rows)
        got = live_only(client.table(STAGING).select("id,staging_status")).order("id").execute().data
        self.assertEqual([r["id"] for r in got], [r["id"] for r in rows if in_play(r)])
        self.assertEqual(client.reads[0]["filters"], [LIVE_ONLY])

    def test_a_row_with_no_status_is_kept_where_plain_neq_drops_it(self):
        client = FakeClient([{"id": rid(1), "staging_status": None}])
        self.assertEqual(len(live_only(client.table(STAGING).select("id")).execute().data), 1)
        self.assertEqual(client.table(STAGING).select("id").neq("staging_status", "rejected").execute().data, [])


# ── cre_review: which rows are in scope ──────────────────────────────────────

def commercial(n, status, lane="commercial", **tag):
    return {"id": rid(n), "bot_source": "hamilton_tax_delinquent", "distress_type": "TAX_LIEN",
            "trustee_sale_date": None, "staging_status": status,
            "raw_payload": {"property_lane": {"lane": lane, **tag}, "body": BULK}}


def scope_ids_before(client):
    """CreReviewBot._scope_ids as it was: every status read, rejected dropped here."""
    ids, after = [], START
    while True:
        page = (client.table(STAGING).select(cre_review_bot.SLIM).not_.is_("raw_payload->property_lane", "null")
                .eq("raw_payload->property_lane->>lane", "commercial").gt("id", after)
                .order("id").limit(1000).execute().data) or []
        ids.extend(r["id"] for r in page if cre_review_bot.in_scope(r))
        if len(page) < 1000:
            return ids
        after = page[-1]["id"]


class CreReviewScopeTests(unittest.TestCase):
    def rows(self):
        rows = []
        for i, status in enumerate(STATUSES):
            rows.append(commercial(10 * i + 1, status, grade="B"))
            rows.append(commercial(10 * i + 2, status, exclude_reason="personal_property_tax"))
            rows.append(commercial(10 * i + 3, status, exclude_reason="weak_signal_only"))     # never in scope
            rows.append(commercial(10 * i + 4, status, lane="land", grade="A"))                # another lane
            dated = commercial(10 * i + 5, status)
            dated["trustee_sale_date"] = "2027-01-15"
            rows.append(dated)
        return rows

    def test_scope_is_unchanged(self):
        before = scope_ids_before(FakeClient(self.rows()))
        after = cre_review_bot.CreReviewBot()._scope_ids(FakeClient(self.rows()))
        self.assertEqual(after, before)
        self.assertEqual(len(after), 12)      # three per status that is not rejected, the no-status row included

    def test_rejected_rows_are_not_read(self):
        client = FakeClient(self.rows())
        cre_review_bot.CreReviewBot()._scope_ids(client)
        rejected = {r["id"] for r in self.rows() if r["staging_status"] == "rejected"}
        for read in client.reads:
            self.assertIn(LIVE_ONLY, read["filters"])
            self.assertFalse(rejected & set(read["ids"]))
            self.assertNotIn("raw_payload", [c.strip() for c in read["select"].split(",")])

    def test_paging_reaches_every_row_when_rejected_rows_fill_a_page(self):
        # More rows than one page, with a run of rejected rows across the page edge.
        rows = [commercial(n, "rejected" if 3 <= n <= 9 else "pending", grade="B") for n in range(1, 13)]
        with mock.patch.object(FakeClient, "__init__", lambda self, staging=(), live=(), max_rows=1000:
                               _small_page_init(self, staging)):
            before = scope_ids_before(FakeClient(rows))
            after = cre_review_bot.CreReviewBot()._scope_ids(FakeClient(rows))
        self.assertEqual(after, before)
        self.assertEqual(after, [rid(n) for n in (1, 2, 10, 11, 12)])


def _small_page_init(self, staging):
    self.tables = {STAGING: [copy.deepcopy(r) for r in staging], "homeowner_requests": []}
    self.max_rows = 1000
    self.reads, self.updates, self.inserts, self.rpcs = [], [], [], []


# ── notice_reparse: the notice text is read only for rows still to be worked ──

SALE = ("SUBSTITUTE TRUSTEE'S SALE. WHEREAS, Avery Quillfeather, an unmarried person, executed a deed of trust "
        "recorded in Book 1234, Page 56. Sale on March 3, 2027. " + BULK)
TAX_DUE = "County taxes are now due and payable at the office of the trustee. " + BULK
OTHER = "Notice to creditors of an estate. " + BULK
DONE = {"v": notice_reparse_bot.VERSION, "at": "2026-12-01T00:00:00+00:00", "kind": "foreclosure"}


def notice(n, status, excerpt, source="tn_public_notice", stamp=None, days_old=5, **columns):
    raw = {"excerpt": excerpt, "body": BULK}
    if stamp is not None:
        raw["notice_reparse"] = stamp
    row = {"id": rid(n), "bot_source": source, "staging_status": status, "distress_type": "TAX_LIEN",
           "full_name": None, "owner_name_records": None, "trustee_sale_date": None,
           "staged_at": (datetime.now(timezone.utc) - timedelta(days=days_old)).isoformat(), "raw_payload": raw}
    row.update(columns)
    return row


def notice_rows():
    rows = []
    for i, status in enumerate(STATUSES):
        base = 100 * (i + 1)
        rows.append(notice(base + 1, status, SALE))                                    # reclassified, name filled
        rows.append(notice(base + 2, status, TAX_DUE))                                 # rejected as a general tax notice
        rows.append(notice(base + 3, status, OTHER, source="tn_lis_pendens"))          # stamped only
        rows.append(notice(base + 4, status, SALE, stamp=DONE))                        # already done
        rows.append(notice(base + 5, status, SALE, stamp={"v": 0, "at": "x"}))         # an older version: worked again
        rows.append(notice(base + 6, status, SALE, full_name="Certain Real Property Therein Described",
                           distress_type="PRE_FORECLOSURE"))                           # bad stored name replaced
        rows.append(notice(base + 7, status, SALE, days_old=400))                      # outside the window
        rows.append(notice(base + 8, status, SALE, source="nashville_ledger"))         # another bot's row
        empty = notice(base + 9, status, SALE)
        empty["raw_payload"] = None                                                    # no payload at all
        rows.append(empty)
    return rows


def notice_reparse_before(client, started):
    """NoticeReparseBot.run's read and write loop as it was: whole payload for every row."""
    since = (started - timedelta(days=notice_reparse_bot.LOOKBACK_DAYS)).isoformat()
    after, scanned, already = START, 0, 0
    while True:
        page = (client.table(STAGING)
                .select("id,distress_type,full_name,owner_name_records,trustee_sale_date,raw_payload")
                .in_("bot_source", ["tn_public_notice", "tn_lis_pendens"]).gte("staged_at", since).gt("id", after)
                .order("id").limit(notice_reparse_bot.PAGE).execute().data) or []
        if not page:
            break
        after = page[-1]["id"]
        for row in page:
            scanned += 1
            upd = notice_reparse_bot.reparse(row)
            if upd is None:
                already += 1
                continue
            client.table(STAGING).update(upd).eq("id", row["id"]).execute()
        if len(page) < notice_reparse_bot.PAGE:
            break
    return scanned, already


class NoticeReparseTests(unittest.TestCase):
    def both(self, rows, page=None):
        old, new = FakeClient(rows), FakeClient(rows)
        with mock.patch.object(notice_reparse_bot, "PAGE", page or notice_reparse_bot.PAGE), \
                mock.patch.object(notice_reparse_bot.time, "sleep", lambda _: None):
            counts = notice_reparse_before(old, datetime.now(timezone.utc))
            result = run_with(notice_reparse_bot, new)
        return old, new, counts, result

    def test_writes_are_identical(self):
        old, new, (scanned, already), result = self.both(notice_rows())
        self.assertEqual(writes(new), writes(old))
        self.assertEqual(without_stamp_time(new.tables[STAGING]), without_stamp_time(old.tables[STAGING]))
        self.assertEqual(result["stats"]["scanned"], scanned)
        self.assertEqual(result["stats"]["already"], already)
        self.assertEqual(result["stats"]["written"], len(old.updates))
        self.assertNotIn("gone", result["stats"])
        # Every status is worked, rejected included: 5 statuses x 6 rows that needed it.
        self.assertEqual(len(old.updates), 30)
        self.assertEqual(result["stats"]["rejected_general_tax"], 5)

    def test_writes_are_identical_across_pages(self):
        old, new, _, _ = self.both(notice_rows(), page=4)
        self.assertEqual(writes(new), writes(old))
        self.assertEqual(without_stamp_time(new.tables[STAGING]), without_stamp_time(old.tables[STAGING]))

    def test_payload_is_read_only_for_rows_still_to_be_worked(self):
        rows = notice_rows()
        old, new, _, _ = self.both(rows)
        in_window = {r["id"] for r in rows if r["bot_source"] != "nashville_ledger" and int(r["id"][:8]) % 100 != 7}
        done = {r["id"] for r in rows if int(r["id"][:8]) % 100 == 4}
        self.assertEqual(set(old.heavy_ids("raw_payload")), in_window)
        self.assertEqual(set(new.heavy_ids("raw_payload")), in_window - done)
        scan = new.reads[0]
        self.assertEqual(scan["select"], "id,stamp:raw_payload->notice_reparse->v")
        self.assertEqual([f[:2] for f in scan["filters"]], [("in", "bot_source"), ("gte", "staged_at"), ("gt", "id")])

    def test_second_run_reads_no_payload_and_writes_nothing(self):
        client = FakeClient(notice_rows())
        with mock.patch.object(notice_reparse_bot.time, "sleep", lambda _: None):
            run_with(notice_reparse_bot, client)
            client.reads.clear(), client.updates.clear()
            result = run_with(notice_reparse_bot, client)
        self.assertEqual(client.updates, [])
        self.assertEqual(client.heavy_ids("raw_payload"), [])
        self.assertEqual(result["stats"]["already"], result["stats"]["scanned"])

    def test_a_stamp_that_is_not_this_version_is_never_taken_as_done(self):
        for stamp in ({"v": "1"}, {"v": None}, {"at": "x"}, {"v": 2}):
            old, new, _, _ = self.both([notice(1, "pending", SALE, stamp=stamp)])
            self.assertEqual(writes(new), writes(old))
            self.assertEqual(len(new.updates), 1, stamp)


# ── asset_profile: two records and the stored profile, not the payload ───────

PARCELS = {"status": "matched", "parcels": [{"parcel": "001-01-0-001.00", "acres": "12.5", "value": "80000", "class": "FARM"},
                                            {"parcel": "001-01-0-002.00", "acres": "1.0", "value": "45000", "class": "RESIDENTIAL"}]}
ONE = {"parcel": "002-02-0-010.00", "acres": "0.3", "appraised": "210000", "land_use": "SINGLE FAMILY"}


def matched(n, status, raw, address="12 Invented Way, Nashville, TN 37201"):
    return {"id": rid(n), "staging_status": status, "bot_source": "tn_public_notice", "distress_type": "PROBATE",
            "property_address": address, "raw_payload": {"body": BULK, "other_bot": {"keep": "me"}, **raw}}


def profile_rows():
    rows = []
    for i, status in enumerate(STATUSES):
        base = 100 * (i + 1)
        rows.append(matched(base + 1, status, {"owner_match": PARCELS}))                                   # no profile yet
        rows.append(matched(base + 2, status, {"owner_match": PARCELS,
                                               "asset_profile": asset_profile({"owner_match": PARCELS})}))  # current
        rows.append(matched(base + 3, status, {"owner_match": PARCELS, "asset_profile": {"tier": "old"}}))  # stale
        rows.append(matched(base + 4, status, {"padctn_owner_match": ONE}))                                 # second key only
        rows.append(matched(base + 5, status, {"owner_match": PARCELS, "padctn_owner_match": ONE}))         # both keys: once
        rows.append(matched(base + 6, status, {"owner_match": {"status": "no_match"}}))                     # nothing matched
        rows.append(matched(base + 7, status, {"owner_match": PARCELS}, address=None))                      # no address
        rows.append(matched(base + 8, status, {"deed": "none"}))                                            # neither key
    return rows


def asset_profile_before(client):
    """AssetProfileBot.run's read and write loop as it was: whole payload for every matched row."""
    seen, scanned, unchanged = set(), 0, 0
    for key in ("owner_match", "padctn_owner_match"):
        after = START
        while True:
            page = (client.table(STAGING).select("id,raw_payload")
                    .gt("id", after).not_.is_("property_address", "null")
                    .not_.is_(f"raw_payload->{key}", "null")
                    .order("id").limit(asset_profile_bot.PAGE).execute().data) or []
            if not page:
                break
            after = page[-1]["id"]
            rows = [r for r in page if r["id"] not in seen]
            seen.update(r["id"] for r in rows)
            for row in rows:
                scanned += 1
                raw = row.get("raw_payload") or {}
                profile = asset_profile(raw)
                if not profile:
                    continue
                if raw.get("asset_profile") == profile:
                    unchanged += 1
                    continue
                raw["asset_profile"] = profile
                client.table(STAGING).update({"raw_payload": raw}).eq("id", row["id"]).execute()
            if len(page) < asset_profile_bot.PAGE:
                break
    return scanned, unchanged


class AssetProfileTests(unittest.TestCase):
    def both(self, rows, page=None):
        old, new = FakeClient(rows), FakeClient(rows)
        with mock.patch.object(asset_profile_bot, "PAGE", page or asset_profile_bot.PAGE):
            counts = asset_profile_before(old)
            result = run_with(asset_profile_bot, new)
        return old, new, counts, result

    def test_writes_are_identical(self):
        old, new, (scanned, unchanged), result = self.both(profile_rows())
        self.assertEqual(writes(new), writes(old))
        self.assertEqual(new.tables[STAGING], old.tables[STAGING])
        self.assertEqual((result["scanned"], result["unchanged"], result["updated"]),
                         (scanned, unchanged, len(old.updates)))
        # Every status is tagged, rejected included: 5 statuses x 4 rows that needed it.
        self.assertEqual(len(old.updates), 20)
        for r in new.tables[STAGING]:
            self.assertEqual(r["raw_payload"]["body"], BULK)
            self.assertEqual(r["raw_payload"]["other_bot"], {"keep": "me"})

    def test_writes_are_identical_across_pages(self):
        old, new, _, _ = self.both(profile_rows(), page=3)
        self.assertEqual(writes(new), writes(old))
        self.assertEqual(new.tables[STAGING], old.tables[STAGING])

    def test_payload_is_read_only_for_rows_about_to_be_written(self):
        old, new, _, _ = self.both(profile_rows())
        self.assertEqual(new.heavy_ids("raw_payload"), new.written_ids())
        self.assertGreater(len(old.heavy_ids("raw_payload")), len(new.heavy_ids("raw_payload")))
        scans = [r for r in new.reads if ("gt", "id") in [f[:2] for f in r["filters"]]]
        self.assertTrue(scans)
        for scan in scans:
            self.assertEqual(scan["select"], "id,rp_owner_match:raw_payload->owner_match,"
                                             "rp_padctn_owner_match:raw_payload->padctn_owner_match,"
                                             "rp_asset_profile:raw_payload->asset_profile")
            self.assertEqual([f[:2] for f in scan["filters"]],
                             [("gt", "id"), ("not.is", "property_address"), ("not.is", scan["filters"][2][1])])

    def test_second_run_reads_no_payload_and_writes_nothing(self):
        client = FakeClient(profile_rows())
        run_with(asset_profile_bot, client)
        client.reads.clear(), client.updates.clear()
        result = run_with(asset_profile_bot, client)
        self.assertEqual(client.updates, [])
        self.assertEqual(client.heavy_ids("raw_payload"), [])
        self.assertEqual(result["status"], "all_dupes")

    def test_the_scan_selects_every_key_the_profile_reads(self):
        import inspect
        import re
        from src.bots import _asset_profile
        read = set(re.findall(r'\braw\.get\("(\w+)"\)', inspect.getsource(_asset_profile)))
        self.assertEqual(read - set(asset_profile_bot.SCAN_KEYS), set())

    def test_a_payload_changed_since_the_scan_is_kept(self):
        # Another bot writes a key between the scan and the write: it survives.
        client = FakeClient([matched(1, "pending", {"owner_match": PARCELS})])
        real = asset_profile_bot.full_rows

        def late_write(c, table, columns, ids, batch=100):
            c.row(rid(1))["raw_payload"]["written_meanwhile"] = True
            return real(c, table, columns, ids, batch)

        with mock.patch.object(asset_profile_bot, "full_rows", late_write):
            run_with(asset_profile_bot, client)
        raw = client.row(rid(1))["raw_payload"]
        self.assertTrue(raw["written_meanwhile"])
        self.assertEqual(raw["asset_profile"]["tier"], "land")


if __name__ == "__main__":
    unittest.main()
