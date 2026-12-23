"""How a foreclosure ended: rules, county records and a full run. Invented
people and addresses, no network."""

from __future__ import annotations

import os
import sys
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
os.environ.setdefault("SUPABASE_URL", "http://localhost")
os.environ.setdefault("SUPABASE_SERVICE_ROLE_KEY", "test")

from src.bots import _foreclosure_readers as readers, foreclosure_results_bot as module  # noqa: E402
from src.bots._foreclosure_outcome import (buyer_kind, checked, decide, enrolled, lead_check, next_check,  # noqa: E402
                                           redated, settled)
from src.bots._trustee_list_match import split_address  # noqa: E402
from tests._fake_supabase import FakeClient  # noqa: E402

TODAY = date(2026, 12, 23)
OWNER = "Pat Example"


def deed(**over):
    return {"trustee_deed": True, "buyer": "SAMPLE HOMES LLC", "price": 150000, "deed_date": "2026-12-04",
            "recorded_on": "2026-12-10", "source": "County", "ref": "instrument 1", **over}


def ranked(day="2026-11-10", rank=40, sale="2026-12-03", **over):
    return {"captured_on": day, "rank": rank, "staging_id": "a", "bot_source": "memphis_daily_news", "county": "Shelby",
            "sale_date": sale, "distress_type": "PRE_FORECLOSURE", **over}


class Buyer(unittest.TestCase):
    def test_only_the_printed_name_decides(self):
        for name in ("EXAMPLE BANK NA", "SAMPLE MORTGAGE LLC", "SECRETARY OF HOUSING AND URBAN DEVELOPMENT",
                     "FEDERAL HOME LOAN MORTGAGE CORPORATION", "EXAMPLE CREDIT UNION", "SAMPLE HOMEOWNERS ASSOCIATION INC"):
            self.assertEqual(buyer_kind(name), "lender", name)
        for name in ("SAMPLE HOMES LLC", "EXAMPLE PAT", "BANKS JORDAN"):
            self.assertEqual(buyer_kind(name), "third_party", name)
        for name in ("EXAMPLE CAPITAL TRUST", "SAMPLE FUND II LLC", "", None):
            self.assertEqual(buyer_kind(name), "unclear", name)


class Decide(unittest.TestCase):
    def outcome(self, d, owner=OWNER):
        return (decide(d, "2026-12-03", owner) or {}).get("outcome")

    def test_a_deed_before_the_sale_is_not_a_result(self):
        self.assertIsNone(self.outcome(deed(deed_date="2026-12-02")))
        self.assertIsNone(self.outcome(deed(deed_date=None, recorded_on=None)))

    def test_trustee_deed_by_buyer(self):
        self.assertEqual(self.outcome(deed()), "sold_third_party")
        self.assertEqual(self.outcome(deed(buyer="EXAMPLE BANK NA", price=None)), "sold_lender")
        self.assertEqual(self.outcome(deed(buyer="EXAMPLE CAPITAL TRUST")), "sold_buyer_unclear")

    def test_any_other_transfer_is_ownership_changed_even_to_a_lender(self):
        self.assertEqual(self.outcome(deed(trustee_deed=False, buyer="EXAMPLE BANK NA")), "ownership_changed")
        self.assertIsNone(self.outcome(deed(trustee_deed=False, buyer="EXAMPLE PAT")))
        self.assertIsNone(self.outcome(deed(trustee_deed=False), owner=None))

    def test_a_label_family_trusts_share(self):
        shared = {"label_shared_with_trusts": True}
        self.assertEqual(self.outcome(deed(**shared)), "sold_third_party")
        self.assertEqual(self.outcome(deed(**shared), owner="EXAMPLE FAMILY TRUST"), "ownership_changed")
        self.assertEqual(self.outcome(deed(**shared, price=0)), "ownership_changed")


class Lifecycle(unittest.TestCase):
    def test_enrolling_a_day_twice_changes_nothing(self):
        row = enrolled(None, ranked())
        self.assertEqual(enrolled(row, ranked()), row)
        better = enrolled(row, ranked("2026-11-12", 7))
        self.assertEqual((better["best_rank"], better["first_ranked_on"], better["last_ranked_on"]), (7, "2026-11-10", "2026-11-12"))

    def test_moved_then_unknown_then_final(self):
        row = redated(settled(enrolled(None, ranked()), TODAY), "2027-01-07")
        row = settled(row, TODAY)
        self.assertEqual((row["outcome"], row["moved_count"], row["first_sale_date"]), ("moved", 1, "2026-12-03"))
        row = settled(row, date(2027, 1, 8))
        self.assertEqual((row["outcome"], row["next_check_on"]), ("unknown", "2027-01-17"))
        row = checked(row, {"deed": None}, OWNER, date(2027, 1, 17))
        self.assertEqual((row["reason"], row["next_check_on"], row["open"]), ("no_deed_yet", "2027-01-28", True))
        row = checked(row, {"deed": None}, OWNER, date(2027, 6, 1))
        self.assertEqual((row["outcome"], row["reason"], row["open"]), ("unknown", "no_deed_found", False))
        self.assertEqual(redated(row, "2027-09-01"), row)

    def test_a_failed_read_is_not_a_check(self):
        row = settled(enrolled(None, ranked()), TODAY)
        after = checked(row, {"unread": True}, OWNER, TODAY)
        self.assertEqual((after["checks"], after["next_check_on"], after["reason"]), (0, row["next_check_on"], "source_not_read"))

    def test_the_sale_day_itself_is_still_pending(self):
        self.assertEqual(settled(enrolled(None, ranked(sale="2026-12-23")), TODAY)["outcome"], "pending")
        self.assertEqual(next_check("2026-12-03", TODAY), "2026-12-24")


class Missed(unittest.TestCase):
    def check(self, address="100 Example St, Memphis, TN 38100", staged="2026-11-10", sale="2026-12-03", **over):
        lead = {"id": "a", **split_address(address), "staged_on": staged, "sale_date": sale}
        d = {"identity": split_address("100 Example St, Memphis, TN 38100")["identity"], "zip": "38100",
             "recorded_on": "2026-12-10", "sure": True, **over}
        return lead_check(d, [lead])[0]

    def test_had_missed_unclear(self):
        self.assertEqual(self.check(), "had")
        self.assertEqual(self.check(staged="2026-12-05"), "missed")
        self.assertEqual(self.check("900 Other Rd, Memphis, TN 38100"), "missed")
        self.assertEqual(self.check("900 Other Rd, Memphis, TN 38100", sure=False), "unclear")
        self.assertEqual(self.check("100 Example Station Rd, Memphis, TN 38100"), "unclear")
        self.assertEqual(self.check("100 Example St, Memphis, TN 38100", identity=None), "unclear")


def response(body=None, text="", status=200):
    return SimpleNamespace(status_code=status, text=text, json=lambda: body)


class Bot:
    """Answers fetch from a function and keeps the calls."""
    throttle_seconds = 2.0

    def __init__(self, answer):
        self.answer, self.calls, self.session = answer, [], requests.Session()

    def fetch(self, url, method="GET", **kw):
        self.calls.append((url, method, kw, self.throttle_seconds))
        return self.answer(url, kw)


def ms(y, m, d):
    return int(datetime(y, m, d, tzinfo=timezone.utc).timestamp() * 1000)


class Davidson(unittest.TestCase):
    ROW = {"PropAddr": "100 EXAMPLE ST", "PropSuite": None, "PropZip": "37200", "Owner": "SAMPLE HOMES LLC",
           "OwnDate": ms(2026, 12, 4), "OwnInstr": "TR-20261210 0000001", "SalePrice": 150000, "STANPAR": "00000000100"}
    LEAD = {"id": "a", "address": "100 Example Street, Nashville, TN 37200", "county": "Davidson", "parcel": None,
            "sale_date": "2026-12-03"}

    def read(self, rows, **lead):
        bot = Bot(lambda url, kw: response({"features": [{"attributes": r} for r in rows]}))
        self.bot = bot
        return readers.davidson(bot, [{**self.LEAD, **lead}])["a"]

    def test_the_deed_type_comes_from_the_instrument(self):
        got = self.read([self.ROW])["deed"]
        self.assertTrue(got["trustee_deed"])
        self.assertEqual((got["deed_date"], got["recorded_on"], got["ref"]), ("2026-12-04", "2026-12-10", "TR-20261210 0000001"))
        self.assertFalse(self.read([{**self.ROW, "OwnInstr": "QC-20261210 0000001"}])["deed"]["trustee_deed"])
        self.assertEqual(self.bot.calls[0][1], "POST")      # never an address in a logged URL

    def test_only_one_exact_parcel_answers(self):
        self.assertEqual(self.read([{**self.ROW, "PropZip": "37201"}]), {"hold": "parcel_not_matched"})
        self.assertEqual(self.read([self.ROW, {**self.ROW, "STANPAR": "00000000200"}]), {"hold": "several_parcels"})
        self.assertEqual(self.read([]), {"hold": "parcel_not_matched"})
        self.assertEqual(self.read([self.ROW], address="Lot 4"), {"hold": "no_usable_address"})

    def test_a_refusal_is_unread(self):
        for res in (None, response(status=403), response({"error": {}}), response({"features": [], "exceededTransferLimit": True})):
            self.assertEqual(readers.davidson(Bot(lambda u, k: res), [self.LEAD])["a"], {"unread": True})


def index(*rows):
    head = "<tr><td>#</td><td>Inst #</td><td>Inst Code</td><td>Grantor</td><td>Grantee</td><td>Recorded</td></tr>"
    body = "".join(f"<tr><td>1</td><td>{n}</td><td>STR</td><td>EXAMPLE PAT</td><td>{who}</td><td>{day}</td><td>150,000.00</td>"
                   f"<td></td><td>{num}</td><td>{street}</td><td>MEMPHIS</td><td>TN</td><td>{z}</td>"
                   f"<td><a href='pdetail.php?instnum={n}&year=2026'>v</a></td></tr>" for n, who, day, num, street, z in rows)
    return f"<table>{head}{body}</table>"


class Shelby(unittest.TestCase):
    LEAD = {"id": "a", "address": "100 Example St, Memphis, TN 38100", "county": "Shelby", "parcel": None,
            "sale_date": "2026-12-03", "from": "2026-12-03"}
    HIT = ("26000001", "SAMPLE HOMES LLC S TR", "12/10/2026", "100", "EXAMPLE ST", "38100")

    def read(self, rows, detail=None, lead=None, status=200):
        detail = {"doc_type": "SUB TRUSTEES DEED", "instrument_date": "2026-12-04", "parcel_id": None,
                  "grantees": ["SAMPLE HOMES LLC S TR"], **(detail or {})}

        def answer(url, kw):
            if url.endswith("p2.php"):
                return response(text=index(*rows), status=status)
            return response(text="26000001")
        self.bot = Bot(answer)
        with patch.object(readers, "parse_detail", return_value=detail):
            register = readers.ShelbyDeeds(self.bot, lambda: False)
            return readers.shelby(register, [{**self.LEAD, **(lead or {})}, {**self.LEAD, "id": "b"}], TODAY)

    def test_a_recorded_deed_is_confirmed_on_its_own_page(self):
        got = self.read([self.HIT])["a"]["deed"]
        self.assertEqual((got["buyer"], got["price"], got["ref"]), ("SAMPLE HOMES LLC", 150000.0, "instrument 26000001"))
        self.assertEqual({c[3] for c in self.bot.calls}, {30.0})
        self.assertEqual(self.bot.throttle_seconds, 2.0)
        self.assertEqual(sum(c[0].endswith("p2.php") for c in self.bot.calls), 1)   # both leads share one search

    def test_what_does_not_count(self):
        self.assertEqual(self.read([self.HIT], {"instrument_date": "2026-12-01"})["a"], {"deed": None})
        self.assertEqual(self.read([self.HIT], {"doc_type": "WARRANTY DEED"})["a"], {"deed": None})
        self.assertEqual(self.read([self.HIT], {"parcel_id": "07607700021"}, {"parcel": "07607700022"})["a"], {"deed": None})
        self.assertEqual(self.read([(*self.HIT[:3], "102", *self.HIT[4:])])["a"], {"deed": None})

    def test_a_refusal_or_an_empty_page_is_unread_and_stops(self):
        self.assertEqual(self.read([self.HIT], status=403), {"a": {"unread": True}, "b": {"unread": True}})
        self.assertEqual(len(self.bot.calls), 2)
        self.assertEqual(self.read([])["a"], {"unread": True})


class Store(FakeClient):
    """Keeps upserts by key, as the tables do."""
    KEYS = {"foreclosure_results": ("staging_id",), "trustee_deeds": ("county", "instrument")}

    def table(self, name):
        query = super().table(name)
        if name in self.KEYS:
            rows, keys = self.tables.setdefault(name, []), self.KEYS[name]

            def upsert(new, **_):
                for r in new:
                    rows[:] = [x for x in rows if any(x[k] != r[k] for k in keys)] + [dict(r)]
                return SimpleNamespace(execute=lambda: SimpleNamespace(data=new))
            query.upsert = upsert
        return query


class Run(unittest.TestCase):
    def go(self, client, day=TODAY):
        real = datetime

        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return real(day.year, day.month, day.day, 18, tzinfo=timezone.utc)

        def davidson(bot, leads):
            return {l["id"]: {"deed": deed(ref="TR-1")} for l in leads}
        with patch.object(module, "_supabase", return_value=client), patch.object(module, "datetime", Clock), \
                patch.object(module.ForeclosureResultsBot, "_report_health"), \
                patch.object(readers, "davidson", davidson), \
                patch.object(readers, "davidson_trustee_deeds", return_value=[]), \
                patch.object(readers.ShelbyDeeds, "_get", side_effect=readers.Unread):
            return module.run()

    def client(self):
        staged = [{"id": i, "bot_source": "nashville_ledger", "property_address": "100 Example St, Nashville, TN 37200",
                   "full_name": OWNER, "owner_name_records": None, "trustee_sale_date": sale, "staged_at": "2026-11-03T02:00:00+00:00",
                   "raw_payload": {}, "phone_metadata": {}} for i, sale in (("a", "2026-12-03"), ("b", "2027-02-04"), ("c", "2026-12-04"))]
        client = Store(staged)
        client.tables["lead_opportunities"] = [
            ranked(county="Davidson"), ranked("2026-11-10", 41, staging_id="b", county="Davidson"),
            ranked("2026-11-12", 3, county="Davidson"), ranked("2026-11-12", 60, "2026-12-04", staging_id="c", county="Shelby"),
            ranked("2026-11-12", 90, staging_id="tax", distress_type="TAX_LIEN")]
        return client

    def test_enroll_follow_and_decide(self):
        client = self.client()
        self.assertEqual(self.go(client)["status"], "ok")
        rows = {r["staging_id"]: r for r in client.tables["foreclosure_results"]}
        self.assertEqual(set(rows), {"a", "b", "c"})
        self.assertEqual((rows["a"]["outcome"], rows["a"]["best_rank"], rows["a"]["first_seen_on"]), ("sold_third_party", 3, "2026-11-02"))
        self.assertEqual((rows["b"]["outcome"], rows["b"]["sale_date"]), ("moved", "2027-02-04"))
        self.assertEqual((rows["c"]["outcome"], rows["c"]["reason"]), ("unknown", "source_not_read"))
        self.assertEqual((client.updates, client.rpcs), ([], []))
        self.assertEqual(client.heavy_ids("raw_payload"), [])
        before = {k: {**v, "updated_at": None} for k, v in rows.items()}
        self.go(client)
        self.assertEqual({r["staging_id"]: {**r, "updated_at": None} for r in client.tables["foreclosure_results"]}, before)

    def test_a_house_advertised_again_is_followed_to_its_new_date(self):
        client = self.client()
        client.tables["sale_date_events"] = [{"staging_id": "a", "kind": "moved", "old_date": "2026-12-03", "new_date": "2027-01-07",
                                              "seen_at": "2026-12-05T12:00:00+00:00"}]
        self.go(client)
        row = next(r for r in client.tables["foreclosure_results"] if r["staging_id"] == "a")
        self.assertEqual((row["outcome"], row["sale_date"], row["moved_count"]), ("moved", "2027-01-07", 1))


if __name__ == "__main__":
    unittest.main()
