import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock

from src.enrichment.tracerfy_benchmark import (
    TraceBlocked, Tracerfy, build_plan, funnel, match_key, parse_address, parse_person, run,
)


def staged(n, lane="cre", owner="MILLER CHARLES REED", mailing="5128 HIXSON PIKE, HIXSON TN 37343",
           address="4700 Dodds Ave, Chattanooga, TN", owner_type="person"):
    return {"id": str(n), "raw_payload": {
        "property_lane": {"mailing": mailing, "owner_type": owner_type},
        "pilot_review": {"lane": lane, "decider": {"name": owner}, "asset": {"address": address}}}}


def cohort(rows):
    return [{"id": r["id"], "county": "hamilton", "lane": r["raw_payload"]["pilot_review"]["lane"],
             "route": "research_hold", "ours": {"phone": False}} for r in rows]


def reply(body, status=200):
    res = Mock(status_code=status)
    res.json.return_value = body
    return res


class ParseTests(unittest.TestCase):
    def test_addresses_as_the_county_sources_print_them(self):
        self.assertEqual(parse_address("3584 BENNETT RD, CHATTANOOGA TN 37412"),
                         {"address": "3584 BENNETT RD", "city": "CHATTANOOGA", "state": "TN", "zip": "37412"})
        self.assertEqual(parse_address("3313 HARPETH SPRINGS DR Nashville, TN 37221")["city"], "Nashville")
        self.assertEqual(parse_address("5880 NOLENSVILLE PIKE, NASHVILLE, 37211")["state"], "TN")
        self.assertEqual(parse_address("PO BOX 805, LEBANON TN 37088-0805")["zip"], "37088")
        self.assertEqual(parse_address("340 WHITE EAGLE TRL, RINGGOLD GA 30736")["state"], "GA")
        self.assertEqual(parse_address("1208 E PARKWAY S MEMPHIS TN 38114-6727"),
                         {"address": "1208 E PARKWAY S", "city": "MEMPHIS", "state": "TN", "zip": "38114"})
        for bad in ("6253 RIVER GROVE, Shelby County, TN", "876 Chambliss Rd", "MANSKER DRIVE 1003",
                    "BEARDS CHAPEL RD, Robertson County, TN", None):
            self.assertIsNone(parse_address(bad), bad)

    def test_names_by_source_order_and_entities(self):
        self.assertEqual(parse_person("RHODEN JONATHAN T"), {"first_name": "Jonathan", "last_name": "Rhoden"})
        self.assertEqual(parse_person("BRINK, ARTHUR C. & DONNA")["first_name"], "Arthur")
        self.assertEqual(parse_person("Mc Graw Jeremy")["last_name"], "Mc Graw")
        self.assertEqual(parse_person("Bolt William Franklin Iii")["first_name"], "William")
        self.assertEqual(parse_person("Danielle M. Woods", True), {"first_name": "Danielle", "last_name": "Woods"})
        for entity in ("GOOD HORSE, LLC", "J. O. R. PROPERTIES", "CHANCEY WILLIAM H SR (ESTATE OF)"):
            self.assertIsNone(parse_person(entity), entity)


class PlanTests(unittest.TestCase):
    def test_only_leads_with_a_person_and_an_address_of_their_own_are_traced(self):
        rows = [staged(1), staged(2, owner="GOOD HORSE, LLC"),
                staged(3, lane="probate", owner="Danielle M. Woods", mailing=None),
                staged(4, lane="tax", mailing=None),
                staged(5, lane="pre_foreclosure", owner="TURNER, ZONTA", mailing=None,
                       address="1305 Blairfield Dr, Antioch, TN 37013")]
        plan = build_plan(cohort(rows), rows)
        self.assertEqual([lead["skip"] for lead in plan],
                         [None, "entity_owner_needs_signer", "no_address_for_representative",
                          "no_mailing_address", None])
        self.assertFalse(plan[0]["trace"]["mailing_assumed_from_property"])
        self.assertEqual(plan[0]["trace"]["mail_city"], "HIXSON")
        self.assertTrue(plan[4]["trace"]["mailing_assumed_from_property"])


    def test_route_filter_keeps_uncleared_leads_out_of_the_batch(self):
        rows = [staged(1), staged(2)]
        leads = cohort(rows)
        leads[0]["route"] = "first_trace_review"
        plan = build_plan(leads, rows, ["first_trace_review"])
        self.assertIsNotNone(plan[0]["trace"])
        self.assertEqual((plan[1]["trace"], plan[1]["skip"]), (None, "route_not_cleared_for_trace"))


class RunTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.out = Path(self.temp.name)
        rows = [staged(1), staged(2, owner="LAMPLEY NINA", address="2410 Lyndon Ave, Chattanooga, TN")]
        self.plan = build_plan(cohort(rows), rows)
        (self.out / "tracerfy-plan.json").write_text(json.dumps(self.plan), encoding="utf-8")
        self.session = Mock()
        self.client = Tracerfy("key-123", session=self.session)

    def hit(self, lead, **phones):
        return {**{k: lead["trace"][k] for k in ("address", "last_name")}, **phones}

    def test_submits_once_matches_by_identity_and_reports_counts_only(self):
        stranger = {"address": "1 Other St", "last_name": "Nobody", "primary_phone": "5550000000"}
        self.session.request.side_effect = [
            reply({"balance": 100}), reply({"queue_id": 7}), reply([{"id": 7, "pending": False}]),
            reply([self.hit(self.plan[0], primary_phone="5551112222", mobile_1="5551112222"), stranger]),
            reply({"balance": 99})]
        state = run(self.client, self.out, wait=lambda s: None)
        self.assertEqual((state["queue_id"], state["balance_before"] - state["balance_after"]), (7, 1))
        sent = self.session.request.call_args_list[1]
        self.assertEqual(sent.args[:2], ("POST", "https://tracerfy.com/v1/api/trace/"))
        self.assertEqual(sent.kwargs["files"]["trace_type"], (None, "normal"))
        self.assertEqual(sent.kwargs["files"]["mailing_zip_column"], (None, "mailing_zip"))
        self.assertNotIn("mailing_assumed_from_property", sent.kwargs["files"]["json_data"][1])
        self.assertEqual(len(json.loads((self.out / "tracerfy-results.json").read_text())), 1)
        summary = funnel(self.out)
        self.assertEqual((summary["overall"]["traceable"], summary["overall"]["phone"],
                          summary["overall"]["mobile"]), (2, 1, 1))
        self.assertNotIn("5551112222", json.dumps(summary))
        # A second run collects the same queue and never submits again.
        self.session.request.side_effect = [reply([{"id": 7, "pending": False}]), reply([]),
                                            reply({"balance": 99})]
        run(self.client, self.out, wait=lambda s: None)
        self.assertEqual([c.args[0] for c in self.session.request.call_args_list].count("POST"), 1)

    def test_job_missing_from_the_queue_list_is_collected_directly(self):
        self.session.request.side_effect = [
            reply({"balance": 100}), reply({"queue_id": 7}), reply([{"id": 3, "pending": False}]),
            reply([self.hit(self.plan[0], primary_phone="5551112222")]), reply({"balance": 99})]
        run(self.client, self.out, wait=lambda s: None)
        self.assertEqual(funnel(self.out)["overall"]["phone"], 1)

    def test_refuses_without_a_credit_for_every_row(self):
        self.session.request.side_effect = [reply({"balance": 1})]
        with self.assertRaises(TraceBlocked):
            run(self.client, self.out, wait=lambda s: None)
        self.assertEqual(self.session.request.call_count, 1)
        self.assertFalse((self.out / "tracerfy-state.json").exists())

    def test_interrupted_submit_is_never_sent_twice(self):
        self.session.request.side_effect = [reply({"balance": 100}), reply({}, 500)]
        with self.assertRaises(TraceBlocked):
            run(self.client, self.out, wait=lambda s: None)
        with self.assertRaises(TraceBlocked):
            run(self.client, self.out, wait=lambda s: None)
        self.assertEqual(self.session.request.call_count, 2)

    def test_key_is_required_and_identity_key_ignores_formatting(self):
        with self.assertRaises(TraceBlocked):
            Tracerfy("")
        self.assertEqual(match_key({"address": "4700 Dodds Ave", "last_name": "Miller"}),
                         match_key({"address": "4700 DODDS AVE.", "last_name": "MILLER"}))


if __name__ == "__main__":
    unittest.main()
