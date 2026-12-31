import os
import unittest
from unittest import mock

from src.bots import tracerfy_skip_trace_bot as tf
from src.bots._paid import PAID_BOTS, PaidLookupBlocked

QUERY = {"address": "217 Oleander Ln", "city": "Nashville", "state": "TN", "zip": "37211",
         "first_name": "Jane", "last_name": "Doe", "find_owner": False}


def person(**over):
    base = {"first_name": "Jane", "last_name": "Doe", "litigator": False, "deceased": False,
            "phones": [{"number": "6155550111", "type": "Landline", "dnc": False, "tcpa": False, "rank": 1},
                       {"number": "(615) 555-0122", "type": "Mobile", "dnc": False, "tcpa": False, "rank": 2},
                       {"number": "6155550133", "type": "Mobile", "dnc": True, "tcpa": False, "rank": 3}],
            "emails": [{"email": "Jane@Example.com", "rank": 1}]}
    return {**base, **over}


def hit(*people):
    return {"hit": True, "credits_deducted": 5, "persons": list(people)}


def row(rid="a", lane="pre_foreclosure", deadline="2027-01-20", **over):
    base = {"id": rid, "pipeline_lead_key": "slug-" + rid, "phone": None, "email": None,
            "property_address": "217 Oleander Ln, Nashville, TN 37211", "owner_name_records": "DOE JANE",
            "full_name": None, "county": "Davidson", "phone_metadata": None,
            "pilot_review": {"lane": lane, "route": "first_trace_review", "decider": {"name": "DOE JANE"}},
            "pretrace_check": {"queue": "trace_now", "deadline": deadline}}
    return {**base, **over}


class _Query:
    def __init__(self, db, table):
        self.db, self.table, self.change, self.rid = db, table, None, None

    def select(self, *_a, **_k): return self
    def is_(self, *_a): return self
    def order(self, *_a, **_k): return self
    def range(self, *_a): return self

    def eq(self, key, value):
        if key == "id":
            self.rid = value
        return self

    def update(self, change):
        self.change = change
        return self

    def execute(self):
        if self.change is not None:
            if self.db.get("fail_writes"):
                raise RuntimeError("write refused")
            self.db.setdefault("writes", []).append((self.rid, self.change))
            return mock.Mock(data=[])
        return mock.Mock(data=list(self.db["rows"]))


class _Client:
    def __init__(self, db): self.db = db
    def table(self, name): return _Query(self.db, name)


class _Vendor:
    def __init__(self, balance=1000, answers=None, error=None):
        self._balance, self.answers, self.error, self.asked = balance, answers or {}, error, []

    def balance(self): return self._balance

    def lookup(self, query):
        self.asked.append(query)
        if self.error:
            raise tf.TraceBlocked(self.error)
        return self.answers.get(query["address"], {"hit": False, "credits_deducted": 0, "persons": []})


class ParseTests(unittest.TestCase):
    def test_lookup_is_the_decider_at_the_property(self):
        query, reason = tf.lookup_input(row())
        self.assertEqual((query, reason), (QUERY, None))

    def test_a_company_or_an_unreadable_address_is_never_sent(self):
        self.assertEqual(tf.lookup_input(row(pilot_review={"lane": "cre", "decider": {"name": "OAK HOLDINGS LLC"}}))[1],
                         "entity_or_unparsed_owner")
        self.assertEqual(tf.lookup_input(row(property_address="Lot 4 Smith Subdivision"))[1], "unparsed_property_address")
        self.assertEqual(tf.lookup_input(row(owner_name_records=None, pilot_review={"lane": "tax"}))[1], "no_owner_name")


class ReadResultTests(unittest.TestCase):
    def test_clean_numbers_only_with_mobiles_first(self):
        got = tf.read_result(QUERY, hit(person()))
        self.assertEqual(got["outcome"], "clean")
        self.assertEqual([(p["phone"], p["clean"]) for p in got["phones"]],
                         [("6155550122", True), ("6155550133", False), ("6155550111", True)])
        self.assertEqual(got["emails"], ["jane@example.com"])

    def test_unknown_flags_are_not_clean(self):
        unknown = person(phones=[{"number": "6155550111", "type": "Mobile", "rank": 1},
                                 {"number": "6155550122", "type": "Mobile", "dnc": "false", "tcpa": False, "rank": 2}])
        self.assertEqual(tf.read_result(QUERY, hit(unknown))["outcome"], "all_flagged")
        tcpa = person(phones=[{"number": "6155550111", "type": "Mobile", "dnc": False, "tcpa": True, "rank": 1}])
        self.assertEqual(tf.read_result(QUERY, hit(tcpa))["outcome"], "all_flagged")

    def test_litigator_deceased_and_missing_flags_clear_nothing(self):
        for over, outcome in (({"litigator": True}, "litigator"), ({"deceased": True}, "deceased"),
                              ({"litigator": None}, "litigator"), ({"deceased": None}, "deceased")):
            got = tf.read_result(QUERY, hit(person(**over)))
            self.assertEqual(got["outcome"], outcome)
            self.assertFalse(any(p["clean"] for p in got["phones"]))

    def test_someone_else_at_the_address_is_not_the_owner(self):
        got = tf.read_result(QUERY, hit(person(first_name="Robert", last_name="Smith")))
        self.assertEqual((got["outcome"], got["phones"]), ("owner_not_matched", []))
        second = tf.read_result(QUERY, hit(person(first_name="Robert", last_name="Smith"), person(first_name="JANE M")))
        self.assertEqual(second["outcome"], "clean")

    def test_miss_and_empty_hit(self):
        self.assertEqual(tf.read_result(QUERY, {"hit": False, "persons": []})["outcome"], "no_hit")
        self.assertEqual(tf.read_result(QUERY, hit(person(phones=[])))["outcome"], "no_phones")


class ClientTests(unittest.TestCase):
    def test_errors_never_carry_the_key_or_a_body_and_are_not_retried(self):
        session = mock.Mock()
        session.request.return_value = mock.Mock(status_code=402, text="secret body")
        client = tf.Tracerfy("tok_abc", session=session)
        with self.assertRaises(tf.TraceBlocked) as raised:
            client.lookup(QUERY)
        self.assertEqual(str(raised.exception), "Tracerfy HTTP 402; no automatic retry")
        self.assertEqual(session.request.call_count, 1)
        self.assertFalse(session.request.call_args.kwargs["allow_redirects"])
        with self.assertRaises(tf.TraceBlocked):
            tf.Tracerfy("has space")

    def test_unexpected_shapes_are_refused(self):
        session = mock.Mock()
        session.request.return_value = mock.Mock(status_code=200, json=lambda: {"balance": True})
        with self.assertRaises(tf.TraceBlocked):
            tf.Tracerfy("tok", session=session).balance()
        session.request.return_value = mock.Mock(status_code=200, json=lambda: [])
        with self.assertRaises(tf.TraceBlocked):
            tf.Tracerfy("tok", session=session).lookup(QUERY)


class RunTests(unittest.TestCase):
    def go(self, rows, vendor, gate=None, env=None, **db):
        store = {"rows": rows, **db}
        bot = tf.TracerfySkipTraceBot()
        bot._report_health = mock.Mock()
        bot._client = lambda key: vendor
        settings = {"FALCO_PAID_DATA_ENABLED": "1", "FALCO_TRACERFY_API_KEY": "tok", **(env or {})}
        with mock.patch.dict(os.environ, settings), mock.patch.object(tf, "_supabase", return_value=_Client(store)), \
                mock.patch.object(tf, "qualified_trace_input", side_effect=gate or (lambda client, r: r)) as asked:
            result = bot.run()
        return result, store.get("writes", []), asked

    def test_parked_unless_the_spend_switch_is_on(self):
        self.assertIn("tracerfy_skip_trace", PAID_BOTS)
        vendor = _Vendor()
        result, writes, asked = self.go([row()], vendor, env={"FALCO_PAID_DATA_ENABLED": "0"})
        self.assertEqual((result["status"], writes, vendor.asked, asked.call_count), ("parked_paid_data", [], [], 0))

    def test_clean_hit_sets_the_phone_and_keeps_flagged_numbers_out_of_reach(self):
        vendor = _Vendor(answers={"217 Oleander Ln": hit(person())})
        result, writes, _ = self.go([row()], vendor)
        self.assertEqual((result["status"], result["clean"], result["estimated_cost_usd"]), ("ok", 1, 0.1))
        # The lookup is recorded at once; the number goes on after the loop.
        (rid, change), (phone_rid, phones) = writes
        self.assertNotIn("phone", change)
        self.assertEqual((phone_rid, phones), ("a", {"phone": "6155550122", "alternate_phones": ["6155550111"]}))
        stored = change["phone_metadata"]["tracerfy_skip_trace"]
        self.assertEqual((rid, stored["primary_phone"], len(stored["all_phones"])), ("a", "6155550122", 3))
        self.assertNotIn("dnc", change["phone_metadata"])

    def test_numbers_are_written_only_after_every_lookup(self):
        # Setting a phone makes every other clearance stale in the database,
        # so a number written mid-run would hold the rest of the run.
        vendor = _Vendor(answers={"217 Oleander Ln": hit(person())})
        result, writes, asked = self.go([row("a"), row("b"), row("c")], vendor)
        self.assertEqual((result["clean"], asked.call_count, len(vendor.asked)), (3, 3, 3))
        kinds = ["phone" if "phone" in change else "record" for _, change in writes]
        self.assertEqual(kinds, ["record"] * 3 + ["phone"] * 3)

    def test_second_record_of_an_owner_traced_this_run_waits(self):
        card = {"lane": "pre_foreclosure", "route": "first_trace_review", "owner_group_key": "g1"}
        rows = [row("a", pilot_review=card), row("b", pilot_review=card)]
        vendor = _Vendor(answers={"217 Oleander Ln": hit(person())})
        result, _, _ = self.go(rows, vendor)
        self.assertEqual((result["clean"], result["held"], len(vendor.asked)), (1, 1, 1))

    def test_a_miss_is_recorded_so_it_is_never_bought_twice(self):
        result, writes, _ = self.go([row()], _Vendor())
        self.assertEqual((result["status"], result["no_hit"], result["estimated_cost_usd"]), ("all_dupes", 1, 0.0))
        self.assertEqual(writes[0][1]["phone_metadata"]["tracerfy_skip_trace"]["outcome"], "no_hit")
        self.assertNotIn("phone", writes[0][1])
        again = row(phone_metadata={"tracerfy_skip_trace": {"outcome": "no_hit"}})
        vendor = _Vendor()
        self.assertEqual((self.go([again], vendor)[0]["status"], vendor.asked), ("zero_yield", []))

    def test_litigator_writes_no_phone_and_flags_the_lead(self):
        vendor = _Vendor(answers={"217 Oleander Ln": hit(person(litigator=True))})
        _, writes, _ = self.go([row()], vendor)
        change = writes[0][1]
        self.assertNotIn("phone", change)
        self.assertNotIn("alternate_phones", change)
        self.assertIs(change["phone_metadata"]["dnc"], True)

    def test_the_database_decides_each_request_last(self):
        def gate(client, r):
            if r["id"] == "a":
                raise PaidLookupBlocked("qualification_denied")
            return r
        vendor = _Vendor()
        result, writes, asked = self.go([row("a"), row("b")], vendor, gate=gate)
        self.assertEqual((result["held"], result["attempted"], len(vendor.asked), [w[0] for w in writes]), (1, 1, 1, ["b"]))
        self.assertEqual(asked.call_count, 2)

    def test_only_the_chosen_lanes_soonest_deadline_first_within_the_cap(self):
        rows = [row("late", deadline="2027-03-01"), row("soon", deadline="2027-01-05"), row("cre", lane="cre"),
                row("mail", email="x@example.com")]
        vendor = _Vendor()
        result, writes, _ = self.go(rows, vendor, env={"FALCO_MAX_TRACERFY_PER_RUN": "1"})
        self.assertEqual(([w[0] for w in writes], result["attempted"]), (["soon"], 1))

    def test_short_balance_spends_nothing(self):
        vendor = _Vendor(balance=9)
        result, writes, asked = self.go([row("a"), row("b")], vendor)
        self.assertEqual((result["status"], vendor.asked, writes, asked.call_count), ("failed", [], [], 0))
        self.assertIn("credit balance", result["error"])

    def test_a_vendor_error_or_a_failed_write_stops_the_run(self):
        vendor = _Vendor(error="Tracerfy HTTP 503; no automatic retry")
        result, writes, _ = self.go([row("a"), row("b")], vendor)
        self.assertEqual((result["status"], len(vendor.asked), writes), ("failed", 1, []))
        vendor = _Vendor(answers={"217 Oleander Ln": hit(person())})
        result, _, _ = self.go([row("a"), row("b")], vendor, fail_writes=True)
        self.assertEqual((result["status"], len(vendor.asked)), ("failed", 1))

    def test_no_key_fails_closed(self):
        vendor = _Vendor()
        result, _, _ = self.go([row()], vendor, env={"FALCO_TRACERFY_API_KEY": ""})
        self.assertEqual((result["status"], vendor.asked), ("failed", []))


if __name__ == "__main__":
    unittest.main()
