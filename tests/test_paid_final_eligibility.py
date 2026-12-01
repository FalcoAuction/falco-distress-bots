"""Provider-boundary regressions. No credentials, database, or provider network I/O."""
import os
import unittest
from contextlib import ExitStack
from types import SimpleNamespace
from unittest.mock import Mock, patch

from src.bots import _paid, _twilio_lookup
from src.bots import batchdata_skip_trace_bot as batch
from src.bots import enformion_skip_trace_bot as enformion
from src.bots import middle_tn_twilio_lookup_bot as twilio
from src.bots.boat_owner_skiptrace_bot import BoatOwnerSkiptraceBot
from src.bots.middle_tn_skiptrace_bot import MiddleTnSkipTraceBot


def candidate():
    return {
        "id": "00000000-0000-0000-0000-000000000001",
        "__table__": "homeowner_requests_staging", "pipeline_lead_key": "test:owner",
        "owner_name_records": "Jane Doe", "full_name": "Jane Doe",
        "property_address": "1 Main St, Nashville, TN 37201", "phone": None, "email": None,
        "pretrace_generation": 7,
        "_marina_address": "9120 Saundersville Road in Mount Juliet, TN 37122",
    }


def clearance(row=None):
    row = row or candidate()
    return {"ok": True, "staging_id": row["id"], "generation": row["pretrace_generation"]}


def database(verdict=None):
    client = Mock()
    client.rpc.return_value.execute.return_value = SimpleNamespace(data=verdict or clearance())
    client.table.return_value.select.return_value.eq.return_value.in_.return_value.limit.return_value.execute.return_value = SimpleNamespace(data=[candidate()])
    return client


class PaidFinalEligibilityTests(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.stack.enter_context(patch.dict(os.environ, {"FALCO_PAID_DATA_ENABLED": "1"}))
        self.stack.enter_context(patch("socket.socket.connect", side_effect=AssertionError("network forbidden")))
        self.stack.enter_context(patch("requests.sessions.Session.request", side_effect=AssertionError("network forbidden")))

    def test_current_clearance_is_read_by_exact_slug_without_caching(self):
        row, client = candidate(), database()
        for _ in range(2):
            self.assertEqual(_paid.qualified_trace_input(client, row)["full_name"], "Jane Doe")
        self.assertEqual(client.rpc.call_count, 2)
        client.rpc.assert_called_with("paid_trace_eligibility", {"p_slug": "test:owner"})

    def test_every_db_denial_prevents_all_contact_provider_calls(self):
        for reason in ("paid_data_disabled", "missing", "ambiguous", "rejected", "existing_contact",
                       "owner_hold", "stale_date", "stale_version", "context_changed", "review_changed"):
            for cls in (batch.BatchDataSkipTraceBot, MiddleTnSkipTraceBot,
                        enformion.EnformionSkipTraceBot, BoatOwnerSkiptraceBot):
                with self.subTest(reason=reason, bot=cls.name), patch("requests.post") as post:
                    bot, row = cls(), candidate()
                    client = database({"ok": False, "reason": reason})
                    with self.assertRaises(_paid.PaidLookupBlocked):
                        if isinstance(bot, batch.BatchDataSkipTraceBot):
                            bot._post("unused", {}, "Jane Doe", client=client, row=row)
                        else:
                            bot._enrich("unused", "unused", {}, {}, client=client, row=row)
                    post.assert_not_called()

    def test_missing_context_existing_contact_and_disabled_flag_do_not_query(self):
        invalid = [None, {}, {**candidate(), "pipeline_lead_key": " "},
                   {**candidate(), "__table__": "unknown"}, {**candidate(), "id": None},
                   {**candidate(), "phone": "6155550100"}, {**candidate(), "email": "test@example.test"}]
        for row in invalid:
            with self.subTest(row=row):
                client = database()
                with self.assertRaises(_paid.PaidLookupBlocked):
                    _paid.qualified_trace_input(client, row)
                client.rpc.assert_not_called()
        with patch.dict(os.environ, {"FALCO_PAID_DATA_ENABLED": "0"}):
            client = database()
            with self.assertRaises(_paid.PaidLookupBlocked):
                _paid.qualified_trace_input(client, candidate())
            client.rpc.assert_not_called()

    def test_rpc_error_malformed_or_incomplete_result_is_denied(self):
        bad = [None, [], True, {"ok": "true"}, {"ok": True},
               {**clearance(), "staging_id": "other"},
               {**clearance(), "generation": 8}, {**clearance(), "generation": None},
               {**clearance(), "generation": "7"}, {**clearance(), "generation": True}]
        for result in bad:
            with self.subTest(result=result):
                client = database()
                client.rpc.return_value.execute.return_value.data = result
                with self.assertRaises(_paid.PaidLookupBlocked):
                    _paid.qualified_trace_input(client, candidate())
        client = database()
        client.rpc.return_value.execute.side_effect = RuntimeError("database error with secrets")
        with self.assertRaisesRegex(_paid.PaidLookupBlocked, "^qualification_unavailable$"):
            _paid.qualified_trace_input(client, candidate())

    def test_staging_read_missing_ambiguous_or_unreadable_never_reaches_rpc(self):
        for rows in (None, [], [candidate(), candidate()], [None],
                     [{**candidate(), "pretrace_generation": None}],
                     [{**candidate(), "pipeline_lead_key": "different"}],
                     [{**candidate(), "phone": "6155550100"}]):
            with self.subTest(rows=rows):
                client = database()
                client.table.return_value.select.return_value.eq.return_value.in_.return_value.limit.return_value.execute.return_value.data = rows
                with self.assertRaises(_paid.PaidLookupBlocked):
                    _paid.qualified_trace_input(client, candidate())
                client.rpc.assert_not_called()
        client = database()
        client.table.side_effect = RuntimeError("unavailable")
        with self.assertRaises(_paid.PaidLookupBlocked):
            _paid.qualified_trace_input(client, candidate())
        client.rpc.assert_not_called()

    def test_generation_changed_after_read_prevents_provider_request(self):
        client = database({**clearance(), "generation": 8})
        with patch("requests.post") as post:
            with self.assertRaisesRegex(_paid.PaidLookupBlocked, "staging_identity_changed"):
                batch.BatchDataSkipTraceBot()._post("unused", {}, "Jane Doe", client=client, row=candidate())
            post.assert_not_called()

    def test_rpc_is_last_database_operation_before_provider_request(self):
        events, client = [], database()
        def read():
            events.append("identity_read")
            return SimpleNamespace(data=[candidate()])
        def rpc():
            events.append("clearance_rpc")
            return SimpleNamespace(data=clearance())
        def provider(*args, **kwargs):
            events.append("provider")
            response = Mock()
            response.json.return_value = {}
            return response
        client.table.return_value.select.return_value.eq.return_value.in_.return_value.limit.return_value.execute.side_effect = read
        client.rpc.return_value.execute.side_effect = rpc
        with patch("requests.post", side_effect=provider):
            batch.BatchDataSkipTraceBot()._post("unused", {}, "Jane Doe", client=client, row=candidate())
        self.assertEqual(events, ["identity_read", "clearance_rpc", "provider"])

    def test_identity_changes_even_from_null_are_not_authorized(self):
        for key in ("owner_name_records", "full_name", "property_address", "_marina_address"):
            for old in ("stale", None):
                # A missing marina address is allowed for non-boat selectors.
                if key == "_marina_address" and old is None:
                    continue
                with self.subTest(key=key, old=old):
                    with self.assertRaises(_paid.PaidLookupBlocked):
                        _paid.qualified_trace_input(database(), {**candidate(), key: old})

    def test_live_copy_must_match_current_staging_provider_identity(self):
        live = {**candidate(), "__table__": "homeowner_requests", "id": "live-id"}
        self.assertEqual(_paid.qualified_trace_input(database(), live)["full_name"], "Jane Doe")
        with self.assertRaises(_paid.PaidLookupBlocked):
            _paid.qualified_trace_input(database(), {**live, "full_name": "Old Owner"})

    def test_switch_revocation_during_rpc_blocks_request(self):
        client = database()
        def revoke():
            os.environ["FALCO_PAID_DATA_ENABLED"] = "0"
            return SimpleNamespace(data=clearance())
        client.rpc.return_value.execute.side_effect = revoke
        with patch("requests.post") as post, self.assertRaises(_paid.PaidLookupBlocked):
            batch.BatchDataSkipTraceBot()._post("unused", {}, "Jane Doe", client=client, row=candidate())
        post.assert_not_called()

    def test_provider_payloads_use_the_generation_matched_staging_identity(self):
        for cls in (batch.BatchDataSkipTraceBot, MiddleTnSkipTraceBot,
                    enformion.EnformionSkipTraceBot, BoatOwnerSkiptraceBot):
            with self.subTest(bot=cls.name), patch("requests.post") as post:
                post.return_value.json.return_value = {}
                client, bot, row = database(), cls(), candidate()
                if isinstance(bot, batch.BatchDataSkipTraceBot):
                    bot._post("unused", {"street": "WRONG"}, "WRONG", client=client, row=row)
                    payload = post.call_args.kwargs["json"]["requests"][0]
                    self.assertEqual(payload["ownerName"], "Jane Doe")
                    self.assertEqual(payload["propertyAddress"]["street"], "1 Main St")
                else:
                    bot._enrich("unused", "unused", {"FirstName": "WRONG"}, {}, client=client, row=row)
                    payload = post.call_args.kwargs["json"]
                    self.assertEqual(payload["FirstName"], "Jane")
                    self.assertEqual(payload["LastName"], "Doe")
                    expected = "Mount Juliet, TN 37122" if cls is BoatOwnerSkiptraceBot else "Nashville, TN 37201"
                    self.assertEqual(payload["Address"]["addressLine2"], expected)
                self.assertEqual(client.rpc.call_count, 1)
                self.assertEqual(post.call_count, 1)

    def test_batch_fallback_requires_a_second_current_clearance(self):
        for allowed in (True, False):
            with self.subTest(second_allowed=allowed), patch("requests.post") as post, \
                    patch.dict(os.environ, {"FALCO_SKIPTRACE_ADDRESS_FALLBACK": "1"}):
                post.return_value.json.return_value = {}
                client = database()
                client.rpc.return_value.execute.side_effect = [SimpleNamespace(data=clearance()),
                    SimpleNamespace(data=clearance() if allowed else {"ok": False})]
                self.assertEqual(batch.BatchDataSkipTraceBot()._skip_trace_one(
                    "unused", {}, "Jane Doe", client=client, row=candidate()), [])
                self.assertEqual(client.rpc.call_count, 2)
                self.assertEqual(post.call_count, 2 if allowed else 1)

    def test_direct_provider_methods_without_context_cannot_spend(self):
        with patch("requests.post") as post:
            with self.assertRaises(_paid.PaidLookupBlocked):
                batch.BatchDataSkipTraceBot()._post("unused", {}, "Jane Doe")
            with self.assertRaises(_paid.PaidLookupBlocked):
                enformion.EnformionSkipTraceBot()._enrich("unused", "unused", {}, {})
            post.assert_not_called()

    def test_denied_runs_do_not_write_failure_or_research_metadata(self):
        for cls, module in ((batch.BatchDataSkipTraceBot, batch), (MiddleTnSkipTraceBot, batch),
                            (enformion.EnformionSkipTraceBot, enformion), (BoatOwnerSkiptraceBot, enformion)):
            with self.subTest(bot=cls.name), ExitStack() as stack:
                client, bot = database({"ok": False, "reason": "stale"}), cls()
                stack.enter_context(patch.dict(os.environ, {
                    "FALCO_BATCHDATA_API_KEY": "unused", "FALCO_ENFORMION_AP_NAME": "unused",
                    "FALCO_ENFORMION_AP_PASSWORD": "unused"}))
                stack.enter_context(patch.object(module, "_supabase", return_value=client))
                stack.enter_context(patch.object(bot, "_report_health"))
                stack.enter_context(patch.object(bot, "_candidates", return_value=[candidate()]))
                post = stack.enter_context(patch("requests.post"))
                result = bot.run()
                self.assertEqual(result["attempted"], 0)
                self.assertEqual(result["api_errors"], 0)
                self.assertEqual(result["staged"], 0)
                client.table.return_value.update.assert_not_called()
                client.table.return_value.insert.assert_not_called()
                post.assert_not_called()

    def test_known_phone_validation_remains_held_without_poisoning_cache(self):
        row, provider, client = {**candidate(), "phone": "6155550100"}, Mock(), database()
        with self.assertRaises(_paid.PaidLookupBlocked):
            _twilio_lookup.lookup_phone_safe(provider, "+16155550100", database=client, row=row)
        provider.lookups.v2.phone_numbers.assert_not_called()
        bot = twilio.MiddleTnTwilioLookupBot()
        with patch.dict(os.environ, {"TWILIO_ACCOUNT_SID": "unused", "TWILIO_AUTH_TOKEN": "unused"}), \
                patch.object(twilio, "_supabase", return_value=client), \
                patch.object(twilio, "TwilioClient", return_value=provider), \
                patch.object(bot, "_report_health"), patch.object(bot, "_candidates", return_value=[row]), \
                patch.object(bot, "_write_lookup") as write, patch.object(bot, "_write_lookup_failure") as failure:
            result = bot.run()
            self.assertEqual(result["fetched"], 0)
            write.assert_not_called()
            failure.assert_not_called()
        provider.lookups.v2.phone_numbers.assert_not_called()
        client.rpc.assert_not_called()

    def test_missing_phone_cannot_bypass_validation_hold(self):
        provider = Mock()
        with self.assertRaises(_paid.PaidLookupBlocked):
            _twilio_lookup.lookup_phone_safe(provider, None, database=database(), row=candidate())
        provider.lookups.v2.phone_numbers.assert_not_called()

    def test_enformion_never_repurchases_existing_phone_or_email(self):
        for contact in ({"phone": "6155550100"}, {"email": "test@example.test"}):
            with self.subTest(contact=contact), patch("requests.post") as post:
                with self.assertRaises(_paid.PaidLookupBlocked):
                    enformion.EnformionSkipTraceBot()._enrich("unused", "unused", {}, {},
                        client=database(), row={**candidate(), **contact})
                post.assert_not_called()


if __name__ == "__main__":
    unittest.main()
