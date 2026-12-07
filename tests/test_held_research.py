"""Held research policy, free transport and in-memory worker replay. No network."""
from __future__ import annotations

import copy
import hashlib
import io
import os
import sys
import unittest
import zipfile
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

os.environ["NEXT_PUBLIC_SUPABASE_URL"] = ""
os.environ["SUPABASE_SERVICE_ROLE_KEY"] = ""
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import requests
from src.bots import _held_research as policy
from src.bots import _held_research_sources as sources
from src.bots import held_research_worker as worker
from tests.test_cre_review import hamilton_row, bills, evidence

TODAY = date(2026, 11, 30)


def row(rid="a", lane="cre", **over):
    result = hamilton_row()
    result.update(id=rid, staging_status="pending", pretrace_generation=3,
                  pipeline_lead_key="synthetic-" + rid, phone_metadata={})
    result["raw_payload"]["pilot_review"] = {
        "lane": lane, "route": "research_hold", "reviewed_by": "cre_review_bot",
        "route_reason": "County evidence needed", "verify_next": "Check the parcel"}
    result.update(over)
    return result


class OfflineTest(unittest.TestCase):
    def setUp(self):
        self.addCleanup(mock.patch.stopall)
        mock.patch.object(worker.GapReaders, 'run', return_value=([], {})).start()
        mock.patch.object(worker.GapReaders, 'applicable', return_value=[]).start()
        mock.patch("requests.sessions.Session.request",
                   side_effect=AssertionError("Unexpected network request")).start()
        mock.patch.object(worker, "_supabase",
                          side_effect=AssertionError("Unexpected real database")).start()


class PolicyTests(OfflineTest):
    def test_urgent_deadline_beats_contact_lane_and_value(self):
        urgent = row(lane="probate", trustee_sale_date="2026-12-01")
        valuable = row(phone="5550100", property_value=99000000)
        self.assertLess(policy.priority(urgent, TODAY), policy.priority(valuable, TODAY))

    def test_deadline_boundaries_and_expired_disposition_order(self):
        scores = {d: policy.priority(row(trustee_sale_date=(TODAY + timedelta(days=d)).isoformat()), TODAY)
                  for d in (-1, 0, 14, 15)}
        self.assertEqual(scores[0], scores[14])
        self.assertLess(scores[14], scores[-1])
        self.assertLess(scores[-1], scores[15])

    def test_economics_deadline_overrides_row_date(self):
        r = row(trustee_sale_date="2027-01-01")
        r["raw_payload"]["pilot_review"]["economics"] = {"deadline": {"date": "2026-12-01"}}
        self.assertEqual(policy.priority(r, TODAY), policy.priority(row(trustee_sale_date="2026-12-01"), TODAY))

    def test_contacts_then_cre_then_land_then_other_lanes(self):
        ordered = [row(lane="cre", phone="5550100"), row(lane="land", email="test@example.test"),
                   row(lane="probate", phone="5550100"), row(lane="cre"), row(lane="land"), row(lane="probate")]
        scores = [policy.priority(r, TODAY) for r in ordered]
        self.assertEqual(scores, sorted(set(scores)))

    def test_invalid_deadline_is_same_as_missing(self):
        self.assertEqual(policy.priority(row(trustee_sale_date="unknown"), TODAY), policy.priority(row(), TODAY))

    def test_value_only_breaks_ties_within_priority_class(self):
        self.assertLess(policy.priority(row(property_value=900000), TODAY), policy.priority(row(property_value=100000), TODAY))

    def test_fingerprint_ignores_own_reviews_and_timestamps(self):
        original = row()
        changed = copy.deepcopy(original)
        changed.update(pretrace_generation=99, staged_at="2026-12-01", updated_at="later")
        changed["raw_payload"].update(cre_review={"result": "replayed"}, held_research={"attempt": 2},
                                      pretrace_check={"queue": "verify_first"}, fetched_at="later")
        changed["raw_payload"]["pilot_review"].update(reviewed_at="later", route_reason="replayed")
        self.assertEqual(policy.fingerprint(original), policy.fingerprint(changed))

    def test_fingerprint_changes_on_meaningful_evidence(self):
        original = row()
        for key, value in (("parcel", "DIFFERENT"), ("signer_lookup", {"name": "Jane Doe"}),
                           ("cumulative_owed", 9999), ("publication_date", "2026-11-29")):
            with self.subTest(key=key):
                changed = copy.deepcopy(original)
                changed["raw_payload"][key] = value
                self.assertNotEqual(policy.fingerprint(original), policy.fingerprint(changed))
        for key, value in (("phone", "5550100"), ("property_value", 400000), ("staging_status", "rejected")):
            with self.subTest(column=key):
                changed = {**original, key: value}
                self.assertNotEqual(policy.fingerprint(original), policy.fingerprint(changed))

    def test_manual_change_and_source_change_invalidate_fingerprint(self):
        r = row()
        before = policy.fingerprint(r)
        r["raw_payload"]["pilot_review"]["manual"] = True
        self.assertNotEqual(before, policy.fingerprint(r))
        self.assertNotEqual(policy.fingerprint(r, "old"), policy.fingerprint(r, "new"))

    def test_new_stored_evidence_and_lane_reopen_parked_research(self):
        original = row()
        for change in ("phone_metadata", "county_review", "lane"):
            with self.subTest(change=change):
                updated = copy.deepcopy(original)
                if change == "phone_metadata":
                    updated[change] = {"county_record": {"owner": "New owner", "parcel": "123"}}
                elif change == "county_review":
                    updated["raw_payload"][change] = {"recorded_deed": "1234"}
                else:
                    updated["raw_payload"]["pilot_review"]["lane"] = "land"
                self.assertNotEqual(policy.fingerprint(original), policy.fingerprint(updated))

    def test_fingerprint_is_independent_of_mapping_order(self):
        r = row()
        self.assertEqual(policy.fingerprint(r), policy.fingerprint(dict(reversed(list(r.items())))))

    def test_tennessee_personal_property_card_requires_unresolved_unique_asset(self):
        r = row()
        r["raw_payload"] = {"personal_property": {"region": "TN", "routable": False,
                            "next_action": "Verify inventory", "deadline": "2026-12-01"}}
        self.assertTrue(policy.eligible(r))
        self.assertEqual(policy.card_for(r)["lane"], "personal_property")
        self.assertEqual(policy.next_question(r), "Verify inventory")
        for key, value in (("region", "KY"), ("routable", True), ("duplicate_of", "another")):
            with self.subTest(key=key):
                other = copy.deepcopy(r)
                other["raw_payload"]["personal_property"][key] = value
                self.assertFalse(policy.eligible(other))
        r["staging_status"] = "rejected"
        self.assertFalse(policy.eligible(r))

    def test_manual_rejected_and_other_routes_are_excluded(self):
        for route in ("research_hold", "first_trace_review", "removed", "contact_ready", None):
            for manual in (False, True):
                for status in ("pending", "rejected"):
                    with self.subTest(route=route, manual=manual, status=status):
                        r = row(staging_status=status)
                        r["raw_payload"]["pilot_review"].update(route=route, manual=manual)
                        self.assertEqual(policy.eligible(r), route in {"research_hold", "first_trace_review"}
                                         and not manual and status != "rejected")


def county_archive(csv_text=None):
    csv_text = csv_text if csv_text is not None else (
        "Map,Group,Parcel,Bill Year,Owner Name 1,Current County Owed,Current Mun Owed,Current Stw Owed,E and R Pickup Owed,Grand Totals\n"
        "168O,A,013,2023,MILLER CHARLES,100000,0,0,0,100000\n")
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("county.csv", csv_text)
    return buffer.getvalue()


def response(status=200, body=None, **headers):
    result = requests.Response()
    result.status_code, result._content = status, county_archive() if body is None else body
    result._content_consumed = True
    result.headers.update(headers)
    result.close = mock.Mock()
    return result


class TransportTests(OfflineTest):
    def transport(self, *responses):
        session = mock.Mock(spec=requests.Session)
        session.get.side_effect = responses
        return sources.FreeCountySources(TODAY, session=session, sleep=mock.Mock(), clock=lambda: 100), session

    def test_success_caches_bytes_and_receipts_with_safe_transport_options(self):
        robot, doc = response(body=b"User-agent: *\nAllow: /"), response(**{"Last-Modified": "Mon, 30 Nov 2026 00:00:00 GMT"})
        transport, session = self.transport(robot, doc)
        url = sources.HAMILTON_TRUSTEE_URL
        self.assertIs(transport.fetch(url), doc)
        self.assertIs(transport.fetch(url), doc)
        self.assertEqual(session.get.call_count, 2)
        self.assertEqual(len(transport.receipts), 2)
        receipt = transport.receipts[-1]
        self.assertEqual(receipt["sha256"], hashlib.sha256(doc.content).hexdigest())
        self.assertEqual(receipt["document_date"], doc.headers["Last-Modified"])
        for call in session.get.call_args_list:
            self.assertFalse(call.kwargs["allow_redirects"])
            self.assertTrue(call.kwargs["stream"])
            self.assertEqual(call.kwargs["timeout"], (10, 60))
            self.assertEqual(call.kwargs["headers"]["User-Agent"], sources.FALCO_USER_AGENT)
        robot.close.assert_called_once()
        doc.close.assert_called_once()

    def test_no_paid_hosts_or_unenumerated_urls(self):
        transport, session = self.transport()
        for url in ("https://api.batchdata.com/api/v1/property/search", "https://api.gateway.attomdata.com/property",
                    "https://example.test/lead-url", sources.HAMILTON_TRUSTEE_URL + "?alternate=1"):
            with self.subTest(url=url), self.assertRaisesRegex(sources.SourceUnavailable, "source_not_allowlisted"):
                transport.fetch(url)
        session.get.assert_not_called()

    def test_invalid_or_empty_county_archive_is_not_absence_evidence(self):
        for body in (b"not an archive", county_archive("Error\nUnavailable\n"),
                     county_archive("Map,Group,Parcel,Bill Year\n"),
                     county_archive("Map,Group,Parcel,Bill Year,Owner Name 1,Current County Owed,Current Mun Owed,Current Stw Owed,E and R Pickup Owed,Grand Totals\n")):
            with self.subTest(body=body[:20]):
                transport, _ = self.transport(response(404), response(body=body))
                with self.assertRaises(sources.SourceUnavailable):
                    transport.fetch(sources.HAMILTON_TRUSTEE_URL)
                self.assertFalse(transport.cache)

    def test_assessor_schema_cannot_be_replaced_by_a_tax_roll(self):
        transport, _ = self.transport(response(404), response())
        with self.assertRaises(sources.SourceUnavailable):
            transport.fetch(sources.HAMILTON_ASSESSOR_URL)

    def test_valid_assessor_archive_is_accepted(self):
        body = county_archive("MAP,GROUP,PARCEL,OWNER_NAME_1,APPRAISED_VALUE\n168O,A,013,MILLER CHARLES,207600\n")
        transport, _ = self.transport(response(404), response(body=body))
        self.assertEqual(transport.fetch(sources.HAMILTON_ASSESSOR_URL).content, body)

    def test_robots_failure_stops_before_document_and_cools_down(self):
        for status in (301, 302, 401, 403, 429, 500):
            with self.subTest(status=status):
                transport, session = self.transport(response(status))
                with self.assertRaises(sources.SourceUnavailable):
                    transport.fetch(sources.HAMILTON_TRUSTEE_URL)
                with self.assertRaisesRegex(sources.SourceUnavailable, "cooldown"):
                    transport.fetch(sources.HAMILTON_TRUSTEE_URL)
                self.assertEqual(session.get.call_count, 1)
                self.assertFalse(transport.cache)

    def test_robots_disallow_never_fetches_document(self):
        transport, session = self.transport(response(body=b"User-agent: *\nDisallow: /"))
        with self.assertRaises(sources.SourceUnavailable):
            transport.fetch(sources.HAMILTON_TRUSTEE_URL)
        self.assertEqual(session.get.call_count, 1)
        self.assertEqual(transport.receipts[-1]["result"], "robots_disallowed")

    def test_robots_200_challenge_prevents_document_get(self):
        for body in (b"<HTML>Challenge</HTML>", b"<!DOCTYPE html>", b"CAPTCHA",
                     b"Access Denied", b"Just a moment"):
            with self.subTest(body=body):
                robot = response(body=body)
                transport, session = self.transport(robot)
                with self.assertRaises(sources.SourceUnavailable):
                    transport.fetch(sources.HAMILTON_TRUSTEE_URL)
                self.assertEqual(session.get.call_count, 1)
                self.assertTrue(session.get.call_args.args[0].endswith("/robots.txt"))
                self.assertEqual(transport.receipts[-1]["result"], "robots_access_challenge")
                self.assertFalse(transport.cache)
                self.assertFalse(transport.robots)
                robot.close.assert_called_once()
                with self.assertRaisesRegex(sources.SourceUnavailable, "cooldown"):
                    transport.fetch(sources.HAMILTON_TRUSTEE_URL)
                self.assertEqual(session.get.call_count, 1)

    def test_robots_404_allows_document(self):
        transport, session = self.transport(response(404), response())
        self.assertEqual(transport.fetch(sources.HAMILTON_TRUSTEE_URL).status_code, 200)
        self.assertEqual(session.get.call_count, 2)

    def test_document_errors_and_redirects_are_not_cached_or_followed(self):
        for status in (301, 302, 307, 401, 403, 429, 500):
            with self.subTest(status=status):
                transport, session = self.transport(response(404), response(status, Location="https://api.batchdata.com/"))
                with self.assertRaises(sources.SourceUnavailable):
                    transport.fetch(sources.HAMILTON_TRUSTEE_URL)
                self.assertEqual(session.get.call_count, 2)
                self.assertFalse(transport.cache)
                self.assertEqual(transport.receipts[-1]["result"], f"http_{status}")

    def test_access_challenges_are_failures_not_evidence(self):
        for body in (b"CAPTCHA", b"Access Denied", b"Just a moment"):
            with self.subTest(body=body):
                transport, _ = self.transport(response(404), response(body=body))
                with self.assertRaises(sources.SourceUnavailable):
                    transport.fetch(sources.HAMILTON_TRUSTEE_URL)
                self.assertEqual(transport.receipts[-1]["result"], "access_challenge")
                self.assertFalse(transport.cache)

    def test_timeout_cools_down_without_leaking_exception_text(self):
        transport, session = self.transport(requests.Timeout("sensitive response text"))
        with self.assertRaises(sources.SourceUnavailable):
            transport.fetch(sources.HAMILTON_TRUSTEE_URL)
        self.assertEqual(transport.receipts[-1]["result"], "Timeout")
        with self.assertRaises(sources.SourceUnavailable):
            transport.fetch(sources.HAMILTON_TRUSTEE_URL)
        self.assertEqual(session.get.call_count, 1)

    def test_missing_document_is_cached_as_404_not_success(self):
        transport, session = self.transport(response(404), response(404))
        for _ in range(2):
            self.assertEqual(transport.fetch(sources.HAMILTON_TRUSTEE_URL).status_code, 404)
        self.assertEqual(session.get.call_count, 2)

    def test_stream_size_limit_closes_response(self):
        doc = response()
        doc.iter_content = mock.Mock(return_value=iter([b"x" * (1024 * 1024)] * 81))
        transport, _ = self.transport(response(404), doc)
        with self.assertRaises(sources.SourceUnavailable):
            transport.fetch(sources.HAMILTON_TRUSTEE_URL)
        doc.close.assert_called_once()
        self.assertEqual(transport.receipts[-1]["result"], "source_size_limit")

    def test_crawl_delay_is_respected(self):
        transport, _ = self.transport(response(body=b"User-agent: *\nCrawl-delay: 7\nAllow: /"), response())
        from urllib.parse import urlsplit
        transport.last[urlsplit(sources.HAMILTON_TRUSTEE_URL).netloc] = 99
        transport.fetch(sources.HAMILTON_TRUSTEE_URL)
        transport.sleep.assert_called_once_with(7)

    def test_minimum_gap_applies_after_robots(self):
        transport, _ = self.transport(response(404), response())
        transport.fetch(sources.HAMILTON_TRUSTEE_URL)
        transport.sleep.assert_called_once_with(2)

    def test_request_rate_can_require_longer_gap_than_crawl_delay(self):
        transport, _ = self.transport(response(body=b"User-agent: *\nCrawl-delay: 3\nRequest-rate: 1/10\nAllow: /"), response())
        transport.fetch(sources.HAMILTON_TRUSTEE_URL)
        transport.sleep.assert_called_once_with(10)


class FakeQuery:
    def __init__(self, db, table):
        self.db, self.name, self.filters = db, table, []
        self.columns, self.bounds = "*", (0, 100000)

    def select(self, columns):
        self.columns = columns
        return self

    def eq(self, key, value):
        self.filters.append((key, lambda x: x == value))
        return self

    def neq(self, key, value):
        self.filters.append((key, lambda x: x != value))
        return self

    @property
    def not_(self):
        return self

    def is_(self, key, value):
        if value != "null":
            raise AssertionError(value)
        self.filters.append((key, lambda x: x is not None))
        return self

    def gt(self, key, value):
        self.filters.append((key, lambda x: x is not None and x > value))
        return self

    def in_(self, key, values):
        self.filters.append((key, lambda x: x in values))
        return self

    def order(self, key):
        return self

    def range(self, start, end):
        self.bounds = (start, end + 1)
        return self

    def limit(self, count):
        self.bounds = (0, count)
        return self

    def execute(self):
        def field(r, key):
            for part in key.replace("->>", "->").split("->"):
                r = (r or {}).get(part)
            return r
        rows = copy.deepcopy(self.db.tables[self.name])
        rows = [r for r in rows if all(test(field(r, key)) for key, test in self.filters)]
        if "pilot_review:raw_payload->pilot_review" in self.columns:
            rows = [{"id": r["id"], "county": r.get("county"), "pipeline_lead_key": r.get("pipeline_lead_key"),
                     "pilot_review": r["raw_payload"]["pilot_review"]} for r in rows]
        elif "pp:raw_payload->personal_property" in self.columns:
            rows = [{"id": r["id"], "pp": r["raw_payload"].get("personal_property")} for r in rows]
        return SimpleNamespace(data=rows[slice(*self.bounds)])


class FakeDB:
    """Only the worker's known reads and RPCs exist; unexpected writes fail."""
    def __init__(self, rows):
        self.tables = {worker.TABLE: copy.deepcopy(rows), "pretrace_context_state": [{"singleton": True, "generation": 1}],
                       **{name: [] for name in ("dialer_lead_workflow", "dialer_activities", "sms_outreach_state",
                                               "homeowner_requests", "outreach_suppressions", "held_research_tasks")}}
        self.calls, self.pending, self.saved = [], [], {}

    def table(self, name):
        if name not in self.tables:
            raise AssertionError(name)
        return FakeQuery(self, name)

    def rpc(self, name, params):
        self.calls.append((name, copy.deepcopy(params)))
        def execute():
            if name == "enqueue_held_research":
                self.pending = [{**t, "lease_token": "synthetic-lease"} for t in sorted(params["p_tasks"], key=lambda t: t["priority"])]
                data = True
            elif name == "claim_held_research_scoped":
                data = [self.pending.pop(0)] if self.pending else []
            elif name == "finish_held_research":
                r = next(r for r in self.tables[worker.TABLE] if r["id"] == params["p_lead_id"])
                self.saved[r["id"]] = copy.deepcopy(params)
                r["raw_payload"].update(copy.deepcopy(params["p_patch"]))
                r["pretrace_generation"] += 1
                data = {"ok": True, "status": params["p_status"],
                        "reason": params["p_result"]["reason"], "patched": bool(params["p_patch"])}
            elif name == "write_pretrace_check":
                r = next(r for r in self.tables[worker.TABLE] if r["id"] == params["p_id"])
                if params["p_expected"] != r:
                    raise AssertionError("Qualification did not read the saved research card")
                r["raw_payload"]["pretrace_check"] = copy.deepcopy(params["p_result"])
                data = True
            else:
                raise AssertionError(name)
            return SimpleNamespace(data=data)
        return SimpleNamespace(execute=execute)


class WorkerTests(OfflineTest):
    def county_sources(self):
        result = mock.Mock()
        result.allowed = {sources.HAMILTON_TRUSTEE_URL}
        result.fetch.return_value = response()
        result.receipts = [{"url": sources.HAMILTON_TRUSTEE_URL, "status": 200,
                            "sha256": "synthetic-file-hash", "document_date": TODAY.isoformat()}]
        return result

    def test_discovery_excludes_manual_rejected_and_removed(self):
        manual, rejected, removed = row("manual"), row("rejected", staging_status="rejected"), row("removed")
        manual["raw_payload"]["pilot_review"]["manual"] = True
        removed["raw_payload"]["pilot_review"]["route"] = "removed"
        db = FakeDB([row(), manual, rejected, removed])
        self.assertEqual([r["id"] for r in worker.discover(db)], ["a"])

    def test_discovery_includes_personal_property_without_pilot_card(self):
        r = row("asset")
        r["raw_payload"] = {"personal_property": {"region": "TN", "routable": False}}
        duplicate = copy.deepcopy(r)
        duplicate["id"] = "duplicate"
        duplicate["raw_payload"]["personal_property"]["duplicate_of"] = "asset"
        self.assertEqual([r["id"] for r in worker.discover(FakeDB([r, duplicate]))], ["asset"])

    def test_source_version_reuses_same_batch_and_changes_only_with_document(self):
        r, free = row(), self.county_sources()
        researcher = worker.Researcher(FakeDB([r]), TODAY, sources=free)
        initial = researcher.source_version(r)
        self.assertTrue(initial)
        self.assertEqual(researcher.source_version(r), initial)
        free.fetch.assert_called_once()
        same = worker.Researcher(FakeDB([r]), TODAY, sources=free).source_version(r)
        self.assertEqual(initial, same)
        free.fetch.return_value = response(body=b"changed county evidence")
        changed = worker.Researcher(FakeDB([r]), TODAY, sources=free).source_version(r)
        self.assertNotEqual(initial, changed)
        self.assertNotEqual(policy.fingerprint(r, initial), policy.fingerprint(r, changed))
        replay = copy.deepcopy(r)
        replay["raw_payload"]["held_research"] = {"checked_at": "later"}
        replay["raw_payload"]["cre_review"] = {"checked_at": "later"}
        self.assertEqual(policy.fingerprint(r, initial), policy.fingerprint(replay, same))

    def test_source_version_failure_is_unknown_and_cached_for_batch(self):
        r, free = row(), self.county_sources()
        free.fetch.side_effect = sources.SourceUnavailable("refused")
        researcher = worker.Researcher(FakeDB([r]), TODAY, sources=free)
        self.assertIsNone(researcher.source_version(r))
        self.assertIsNone(researcher.source_version(r))
        free.fetch.assert_called_once()

    def test_source_outage_never_consumes_claims_or_relabels_partial_evidence(self):
        r, free = row(), self.county_sources()
        db = FakeDB([r])
        previous = policy.fingerprint(r, "prior-document-hash")
        db.tables["held_research_tasks"] = [{"lead_id": "a", "fingerprint": previous}]
        free.fetch.side_effect = sources.SourceUnavailable("refused")
        with mock.patch.object(worker, "FreeCountySources", return_value=free), \
                mock.patch.object(worker.CreReviewBot, "hamilton_evidence", side_effect=sources.SourceUnavailable("refused")):
            report = worker.run(db, write=True, limit=1, today=TODAY)
        self.assertFalse(db.saved)
        self.assertFalse(any(name in {"enqueue_held_research", "claim_held_research_scoped"} for name, _ in db.calls))
        self.assertEqual(db.tables["held_research_tasks"][0]["fingerprint"], previous)
        self.assertEqual(report["source_unavailable"], ["a"])
        self.assertTrue(report["needs_attention"])

    def test_source_date_change_reopens_unchanged_document_bytes(self):
        r, free = row(), self.county_sources()
        first = worker.Researcher(FakeDB([r]), TODAY, sources=free).source_version(r)
        free.fetch.return_value.headers["Last-Modified"] = "Mon, 30 Nov 2026 00:00:00 GMT"
        second = worker.Researcher(FakeDB([r]), TODAY, sources=free).source_version(r)
        self.assertNotEqual(first, second)

    def test_claim_for_an_older_source_version_never_runs_research(self):
        r, free, db = row(), self.county_sources(), FakeDB([row()])
        real_rpc = db.rpc

        def rpc(name, params):
            if name == "claim_held_research_scoped":
                db.pending[0]["fingerprint"] = policy.fingerprint(r, "older-document")
            return real_rpc(name, params)

        with mock.patch.object(worker, "FreeCountySources", return_value=free), \
                mock.patch.object(db, "rpc", side_effect=rpc), \
                mock.patch.object(worker.Researcher, "research") as research:
            worker.run(db, write=True, limit=1, today=TODAY)
        research.assert_not_called()
        self.assertEqual(db.saved["a"]["p_status"], "retry")
        self.assertEqual(db.saved["a"]["p_patch"], {})

    def test_later_claimed_parcel_is_loaded_before_absence_means_withdrawal(self):
        first, later, free = row("a"), row("b"), self.county_sources()
        later["raw_payload"]["parcel"] = "999-A-001"
        researcher = worker.Researcher(FakeDB([first, later]), TODAY, sources=free, rows=[first])
        loaded = []

        def county(parcels):
            loaded.append(set(parcels))
            return {"parcels": set(parcels)}

        def plan(peers, _lookup, _today):
            route = "first_trace_review" if peers[0]["raw_payload"]["parcel"] in loaded[-1] else "removed"
            return [{"id": peers[0]["id"], "patch": {"pilot_review": {"route": route}}, "facts": {}}]

        with mock.patch.object(worker.CreReviewBot, "hamilton_evidence", side_effect=county), \
                mock.patch.object(worker, "plan_rows", side_effect=plan):
            researcher.research(first)
            result = researcher.research(later)
        self.assertEqual(result["after"]["route"], "first_trace_review")
        self.assertIn("999-A-001", loaded[-1])

    def test_new_independent_land_event_reopens_parked_task(self):
        from tests.test_land_review import hamilton_row as land_row
        r, free = land_row(), self.county_sources()
        r["raw_payload"]["pilot_review"] = {"lane": "land", "route": "research_hold"}
        identity = tuple(worker.tract(r)["identity"])
        with mock.patch.object(worker.LandReviewBot, "load_events", return_value={}) as events:
            first = worker.Researcher(FakeDB([r]), TODAY, sources=free).source_version(r)
            events.return_value = {identity: [{"staging_id": "new-event", "kind": "partition", "status": "active"}]}
            second = worker.Researcher(FakeDB([r]), TODAY, sources=free).source_version(r)
        self.assertNotEqual(first, second)

    def test_manual_decision_after_enqueue_is_preserved_without_source_reads(self):
        r, free, db = row(bot_source="other_county"), self.county_sources(), FakeDB([row(bot_source="other_county")])
        real_rpc = db.rpc

        def rpc(name, params):
            if name == "claim_held_research_scoped":
                db.tables[worker.TABLE][0]["raw_payload"]["pilot_review"].update(manual=True, route="removed")
            return real_rpc(name, params)

        with mock.patch.object(worker, "FreeCountySources", return_value=free), mock.patch.object(db, "rpc", side_effect=rpc):
            report = worker.run(db, write=True, limit=1, today=TODAY)
        self.assertEqual(db.saved["a"]["p_patch"], {})
        self.assertEqual(report["results"][0]["reason"], "manual_or_ineligible_preserved")
        free.fetch.assert_not_called()

    def test_preview_never_fetches_or_writes(self):
        free = self.county_sources()
        with mock.patch.object(worker, "FreeCountySources", return_value=free):
            db = FakeDB([row()])
            report = worker.run(db, today=TODAY)
        self.assertEqual(report["discovered"], 1)
        self.assertFalse(report["write"])
        self.assertEqual(db.calls, [])
        free.fetch.assert_not_called()

    def test_research_preserves_manual_and_rejected_rows(self):
        for r in (row(staging_status="rejected"), row()):
            if r["staging_status"] != "rejected":
                r["raw_payload"]["pilot_review"]["manual"] = True
            before = copy.deepcopy(r)
            free = self.county_sources()
            result = worker.Researcher(FakeDB([r]), TODAY, sources=free).research(r)
            self.assertEqual(result["reason"], "manual_or_ineligible_preserved")
            self.assertEqual(result["patch"], {})
            self.assertEqual(r, before)
            free.fetch.assert_not_called()

    def test_unsupported_adapter_retains_hold_and_requests_human(self):
        r = row(bot_source="other_county")
        before = copy.deepcopy(r)
        free = self.county_sources()
        result = worker.Researcher(FakeDB([r]), TODAY, sources=free).research(r)
        self.assertEqual(result["status"], "human_required")
        self.assertEqual(result["reason"], "no_permitted_automatic_adapter")
        self.assertEqual(result["patch"], {})
        self.assertEqual(result["evidence"][0]["kind"], "stored_evidence_only")
        self.assertIn("No new source read", result["evidence"][0]["note"])
        self.assertEqual(result["before"]["route"], "research_hold")
        self.assertEqual(r, before)
        free.fetch.assert_not_called()

    def test_unsupported_source_run_parks_with_coverage_gap_without_clearance(self):
        r, free = row(bot_source="other_county"), self.county_sources()
        db = FakeDB([r])
        with mock.patch.object(worker, "FreeCountySources", return_value=free):
            report = worker.run(db, write=True, limit=1, today=TODAY)
        saved = db.saved["a"]
        self.assertEqual(saved["p_status"], "human_required")
        self.assertEqual(saved["p_result"]["reason"], "no_permitted_automatic_adapter")
        self.assertEqual(saved["p_patch"], {})
        self.assertEqual(db.tables[worker.TABLE][0]["raw_payload"], r["raw_payload"])
        self.assertEqual(report["qualification"]["written"], [])
        self.assertFalse(report["needs_attention"])
        self.assertNotIn("write_pretrace_check", [name for name, _ in db.calls])
        free.fetch.assert_not_called()

    def test_source_failure_retries_without_withdrawal_or_patch(self):
        r, free = row(), self.county_sources()
        with mock.patch.object(worker.CreReviewBot, "hamilton_evidence", side_effect=sources.SourceUnavailable("refused")):
            result = worker.Researcher(FakeDB([r]), TODAY, sources=free).research(r)
        self.assertEqual(result["status"], "retry")
        self.assertEqual(result["reason"], "source_unavailable_not_withdrawn")
        self.assertEqual(result["patch"], {})
        self.assertEqual(result["evidence"], free.receipts)

    def test_fake_database_run_saves_evidence_then_real_qualification(self):
        r, free = row(), self.county_sources()
        ev = evidence(roll_date=TODAY.isoformat(), assessor_date=TODAY.isoformat())
        parcel = r["raw_payload"]["parcel"]
        county = {"bills": {parcel: bills(2023, 2024, 2025)}, "assessor": {parcel: ev["assessor"]},
                  "duplicates": set(), **{k: ev[k] for k in ("roll_date", "assessor_date", "sale_list", "sale_list_year", "sale_list_url")}}
        db = FakeDB([r])
        with mock.patch.object(worker, "FreeCountySources", return_value=free), \
                mock.patch.object(worker.CreReviewBot, "hamilton_evidence", return_value=county):
            report = worker.run(db, write=True, limit=1, today=TODAY)
        saved = db.saved["a"]
        self.assertEqual(saved["p_status"], "done", saved["p_result"])
        self.assertEqual(saved["p_result"]["evidence"], free.receipts)
        self.assertEqual(saved["p_token"], "synthetic-lease")
        self.assertEqual(saved["p_expected_generation"], 3)
        self.assertEqual(saved["p_patch"]["pilot_review"]["route"], "first_trace_review")
        self.assertIn("cre_review", saved["p_patch"])
        self.assertEqual(report["qualification"]["written"], ["a"])
        self.assertEqual(report["unread"], [])
        self.assertFalse(report["needs_attention"])
        self.assertTrue(report["results"][0]["finish"]["ok"])
        self.assertTrue(report["results"][0]["finish"]["patched"])
        self.assertEqual(report["results"][0]["status"], "done")
        persisted = db.tables[worker.TABLE][0]["raw_payload"]
        self.assertIn("pretrace_check", persisted)
        self.assertIn("listing", " ".join(persisted["pretrace_check"]["codes"]))
        names = [name for name, _ in db.calls]
        self.assertLess(names.index("finish_held_research"), names.index("write_pretrace_check"))

    def test_failed_or_conflicted_qualification_needs_attention(self):
        for category in ("failed", "conflict", "written", "unchanged"):
            with self.subTest(category=category):
                db, free = FakeDB([row(bot_source="other_county")]), self.county_sources()
                qualification = {key: (["a"] if key == category else [])
                                 for key in ("failed", "conflict", "written", "unchanged")}
                with mock.patch.object(worker, "FreeCountySources", return_value=free), \
                        mock.patch.object(worker, "write_results", return_value=qualification):
                    report = worker.run(db, write=True, limit=1, today=TODAY)
                self.assertEqual(report["needs_attention"], category in {"failed", "conflict"})

    def test_failed_or_malformed_finish_needs_attention_and_fails_closed(self):
        for finish in ({"ok": False, "status": "retry", "reason": "generation_conflict", "patched": False},
                       None, False, True, [], "unexpected"):
            with self.subTest(finish=finish):
                db, free = FakeDB([row(bot_source="other_county")]), self.county_sources()
                real_rpc = db.rpc

                def rpc(name, params):
                    if name == "finish_held_research":
                        return SimpleNamespace(execute=lambda: SimpleNamespace(data=finish))
                    return real_rpc(name, params)

                with mock.patch.object(worker, "FreeCountySources", return_value=free), \
                        mock.patch.object(db, "rpc", side_effect=rpc):
                    report = worker.run(db, write=True, limit=1, today=TODAY)
                self.assertTrue(report["needs_attention"])
                self.assertEqual(report["results"][0]["status"], "retry")
                self.assertEqual(report["results"][0]["finish"], finish)
                self.assertFalse(db.saved)

    def test_unread_qualification_context_needs_attention(self):
        db, free = FakeDB([row(bot_source="other_county")]), self.county_sources()
        db.tables["pretrace_context_state"] = []
        with mock.patch.object(worker, "FreeCountySources", return_value=free):
            report = worker.run(db, write=True, limit=1, today=TODAY)
        self.assertTrue(report["needs_attention"])
        self.assertIn("pretrace_context_state", report["unread"])


if __name__ == "__main__":
    unittest.main()
