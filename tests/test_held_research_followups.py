"""Free follow-ups: permission boundaries, five public-baseline controls, replay."""
import copy
import json
import sqlite3
import tempfile
import unittest
from datetime import date, timedelta
from unittest import mock
from types import SimpleNamespace
from pathlib import Path

from src.bots import _held_research_followups as follow
from src.bots import _signer_lookup as signer
from src.bots import held_research_worker as worker
from src.bots import _held_research_sources as transport
from src.bots._held_research_parcels import CachedParcels
from src.bots._comptroller import SCHEMA
from tests.test_held_research import row, FakeDB, OfflineTest, response

TODAY = date(2026, 12, 7)


class PlanTests(OfflineTest):
    def test_eight_research_facts_and_two_direct_confirmation_facts(self):
        plan = follow.followups(row(), TODAY)
        self.assertEqual(len(plan), 10)
        self.assertEqual({p['fact'] for p in plan if p['status'] == 'direct_confirmation'}, {'payoff', 'willingness'})
        self.assertTrue(all(not p['production_clearance'] for p in plan))

    def test_no_date_churn_or_self_generated_reopen(self):
        a = follow.followups(row(), TODAY)
        self.assertEqual(a, follow.followups(row(), TODAY + timedelta(days=1)))
        self.assertEqual(len({p['id'] for p in a}), 10)

    def test_deadline_passed_is_question_not_assertion_of_sale(self):
        r = row(trustee_sale_date='2026-12-04')
        outcome = next(p for p in follow.followups(r, TODAY) if p['fact'] == 'event_outcome')
        self.assertIn('actual outcome', outcome['question'])
        self.assertEqual(outcome['status'], 'unresolved')

    def test_existing_contact_and_owner_do_not_prove_authority_or_contact_match(self):
        r = row(phone='5550100', owner_name_records='TEST LLC')
        plan = follow.followups(r, TODAY)
        self.assertTrue(all(p['status'] == 'unresolved' for p in plan if p['fact'] in {'signing_authority', 'public_contact'}))

    def test_original_loan_tax_and_payoff_are_not_combined(self):
        r = row(mortgage_balance=100000)
        r['raw_payload']['pilot_review']['economics'] = {'known_debt': [
            {'kind': 'mortgage_original', 'amount': 200000}, {'kind': 'delinquent_tax', 'amount': 1000}]}
        p = {p['fact']: p for p in follow.followups(r, TODAY)}
        self.assertEqual(p['tax_balance']['stored_evidence'], [{'kind': 'delinquent_tax', 'amount': 1000}])
        self.assertIsNone(p['payoff']['stored_evidence'])

    def test_checks_attached_only_to_relevant_facts(self):
        check = {'source': 'county', 'facts': ['value'], 'record': {'amount': 100}}
        p = {p['fact']: p for p in follow.followups(row(), TODAY, checks=[check])}
        self.assertEqual(p['value']['checks'], [check])
        self.assertEqual(p['signing_authority']['checks'], [])

    def test_five_public_baseline_controls(self):
        # Minimal public facts only. No DataTree evaluation responses or PDFs.
        controls = [
            ('stuart', 'cre', '127M-A-007', 'first_trace_review', 'promoted'),
            ('khanlarian', 'tax', '081101 00011', 'removed', 'rejected'),
            ('stanley', 'cre', '119 03103 000', 'research_hold', 'pending'),
            ('easton', 'land', '118H-F-029.01', 'research_hold', 'verified'),
            ('main', 'cre', '146P-H-002', 'first_trace_review', 'verified'),
        ]
        for name, lane, parcel, route, status in controls:
            with self.subTest(name=name):
                r = row(name, lane=lane, staging_status=status)
                r['raw_payload']['pilot_review'].update(route=route, asset={'parcel': parcel})
                before = copy.deepcopy(r)
                plan = follow.followups(r, TODAY)
                self.assertEqual(len(plan), 0 if name == 'khanlarian' else 10)
                if plan:
                    self.assertEqual(plan[0]['stored_evidence']['asset']['parcel'], parcel)
                self.assertEqual(r, before)

    def test_manual_decisions_get_no_jobs(self):
        r = row()
        r['raw_payload']['pilot_review']['manual'] = True
        self.assertEqual(follow.followups(r, TODAY), [])

    def test_scoped_write_keeps_rejected_rows_untouched(self):
        from tests.test_held_research import FakeDB, row
        r = row(staging_status='rejected')
        db = FakeDB([r])
        report = worker.run(db, write=True, ids=[r['id']], today=TODAY)
        self.assertFalse(db.saved)
        self.assertFalse(any(name == 'claim_held_research_scoped' for name, _ in db.calls))

    def sources(self, robot, answer):
        session = mock.Mock()
        session.get.return_value, session.post.return_value = robot, answer
        return transport.FreeCountySources(TODAY, session=session, sleep=mock.Mock(), clock=lambda: 100), session

    def test_post_is_fixed_endpoint_with_honest_agent_and_cache(self):
        free, session = self.sources(response(404), response(body=b'Business Close Date No Records Found'))
        self.assertEqual(free.clerk('EXAMPLE LLC'), free.clerk('EXAMPLE LLC'))
        session.post.assert_called_once()
        self.assertEqual(session.post.call_args.args, (signer.CLERK_URL,))
        self.assertEqual(session.post.call_args.kwargs['data'], signer.clerk_form('EXAMPLE'))
        self.assertFalse(session.post.call_args.kwargs['allow_redirects'])
        self.assertEqual(session.post.call_args.kwargs['headers']['User-Agent'], transport.FALCO_USER_AGENT)
        free.sleep.assert_called_once_with(6.0)

    def test_robots_denial_never_posts(self):
        free, session = self.sources(response(body=b'User-agent: *\nDisallow: /'), response())
        with self.assertRaises(transport.SourceUnavailable):
            free.clerk('EXAMPLE LLC')
        session.post.assert_not_called()

    def test_refusals_redirects_and_challenges_are_not_empty_matches(self):
        for status, body in [(302, b''), (403, b''), (429, b''), (200, b'captcha')]:
            with self.subTest(status=status, body=body):
                free, session = self.sources(response(404), response(status, body=body))
                with self.assertRaises(transport.SourceUnavailable):
                    free.clerk('EXAMPLE LLC')
                with self.assertRaises(transport.SourceUnavailable):
                    free.clerk('OTHER LLC')
                session.post.assert_called_once()
                self.assertEqual(free.clerk_cache, {})

    def test_request_rate_overrides_minimum_delay(self):
        free, _ = self.sources(response(body=b'User-agent: *\nRequest-rate: 1/15'), response(body=b'empty'))
        free.clerk('EXAMPLE LLC')
        free.sleep.assert_called_once_with(15)


class LookupTests(OfflineTest):
    def company(self):
        return row(owner_name_records='EXAMPLE LLC', county='Hamilton')

    def test_recent_empty_result_is_reused_without_network(self):
        r = self.company()
        stored = signer.clerk_result('EXAMPLE LLC', 'EXAMPLE', 'Business Close Date No Records Found', TODAY)
        r['raw_payload']['signer_lookup'] = {signer.CLERK_KEY: stored}
        free = mock.Mock()
        researcher = worker.Researcher(mock.Mock(), TODAY, sources=free)
        result = researcher.company_lookup(r)
        self.assertEqual(result['status'], 'cached')
        self.assertEqual(result['record']['records'], [])
        free.clerk.assert_not_called()

    def test_immutable_attempt_reuses_dead_end_after_material_row_change(self):
        r = self.company()
        stored = signer.clerk_result('EXAMPLE LLC', 'EXAMPLE', 'Business Close Date No Records Found', TODAY)
        client = mock.Mock()
        client.table.return_value.select.return_value.eq.return_value.order.return_value.limit.return_value.execute.return_value = SimpleNamespace(data=[
            {'result': {'free_source_checks': [{'source': signer.CLERK_KEY, 'record': stored}]}}])
        free = mock.Mock()
        result = worker.Researcher(client, TODAY, sources=free).company_lookup(r)
        self.assertEqual(result['status'], 'cached')
        free.clerk.assert_not_called()

    def test_wrong_entity_cached_result_is_not_reused(self):
        r = self.company()
        r['raw_payload']['signer_lookup'] = {signer.CLERK_KEY: signer.clerk_result('OTHER LLC', 'OTHER', 'Business Close Date No Records Found', TODAY)}
        client = mock.Mock()
        client.table.return_value.select.return_value.eq.return_value.order.return_value.limit.return_value.execute.return_value = SimpleNamespace(data=[])
        free = mock.Mock()
        free.clerk.return_value = 'Business Close Date No Records Found'
        researcher = worker.Researcher(client, TODAY, sources=free)
        self.assertEqual(researcher.company_lookup(r)['status'], 'read')
        self.assertEqual(researcher.company_lookup(r)['status'], 'read')
        free.clerk.assert_called_once_with('EXAMPLE LLC')

    def test_non_hamilton_company_never_calls_clerk(self):
        r, free = self.company(), mock.Mock()
        r['county'] = 'Dickson'
        self.assertIsNone(worker.Researcher(mock.Mock(), TODAY, sources=free).company_lookup(r))
        free.clerk.assert_not_called()

    def test_unreadable_page_is_retry_not_no_match(self):
        r, client, free = self.company(), mock.Mock(), mock.Mock()
        client.table.return_value.select.return_value.eq.return_value.order.return_value.limit.return_value.execute.return_value = SimpleNamespace(data=[])
        free.clerk.return_value = '<html>Something changed</html>'
        with self.assertRaises(transport.SourceUnavailable):
            worker.Researcher(client, TODAY, sources=free).company_lookup(r)


class ParcelCacheTests(OfflineTest):
    def setUp(self):
        super().setUp()
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name)
        (self.path / 'refresh_state.json').write_text(json.dumps({'Dickson': 'Sat, 05 Dec 2026 06:02:02 GMT'}))
        self.con = sqlite3.connect(self.path / 'index.sqlite')
        self.addCleanup(self.con.close)
        self.con.executescript(SCHEMA)
        self.add('dickson', '119    03103 000', '100 HENRY DR')
        self.r = row(county='Dickson', property_address='100 Henry Dr')
        self.r['raw_payload'] = {'parcel': '119 03103 000', 'pilot_review': {'lane': 'cre', 'route': 'research_hold'}}

    def add(self, county, parcel, address):
        self.con.execute('INSERT INTO parcels(county,parcelid,address,owner,appraisal) VALUES (?,?,?,?,?)',
                         (county.upper(), parcel, address, 'EXAMPLE LLC', 250000))
        self.con.commit()

    def test_exact_parcel_retains_real_source_date_and_basis(self):
        got = CachedParcels(TODAY, self.path).lookup(self.r)
        self.assertEqual(got['status'], 'matched')
        self.assertEqual(got['record']['as_of'], '2026-12-05')
        self.assertEqual(got['record']['appraisal'], 250000)
        self.assertIn('not market value', got['basis'])

    def test_wrong_parcel_same_address_not_used(self):
        self.r['raw_payload']['parcel'] = 'D0242N E00083'
        self.assertEqual(CachedParcels(TODAY, self.path).lookup(self.r)['status'], 'no_exact_parcel')

    def test_trailing_parcel_digits_not_dropped(self):
        self.r['raw_payload']['parcel'] = '119 03103'
        self.assertEqual(CachedParcels(TODAY, self.path).lookup(self.r)['status'], 'no_exact_parcel')

    def test_wrong_county_not_used(self):
        self.r['county'] = 'Shelby'
        self.assertEqual(CachedParcels(TODAY, self.path).lookup(self.r)['status'], 'county_cache_unavailable')

    def test_conflicting_identifiers_do_not_pick_a_winner(self):
        self.r['raw_payload']['pilot_review']['asset'] = {'parcel': 'different'}
        self.assertEqual(CachedParcels(TODAY, self.path).lookup(self.r)['status'], 'identity_missing_or_conflicting')

    def test_multiple_records_never_pick_first(self):
        self.add('dickson', '119 03103 000', '100 HENRY DR')
        self.assertEqual(CachedParcels(TODAY, self.path).lookup(self.r)['status'], 'parcel_not_unique')

    def test_unit_conflict_held(self):
        self.r['property_address'] += ' Unit 2'
        self.assertEqual(CachedParcels(TODAY, self.path).lookup(self.r)['status'], 'unit_conflict')

    def test_stale_future_and_undated_files_do_not_verify(self):
        for stamp, expected in [('2026-10-01', 'county_cache_stale'), ('2027-01-01', 'county_cache_stale'), ('unknown', 'county_cache_undated')]:
            (self.path / 'refresh_state.json').write_text(json.dumps({'Dickson': stamp}))
            self.assertEqual(CachedParcels(TODAY, self.path).lookup(self.r)['status'], expected)

    def test_new_file_date_reopens_unchanged_dead_end_but_clock_does_not(self):
        initial = CachedParcels(TODAY, self.path).version(self.r)
        self.assertEqual(initial, CachedParcels(TODAY + timedelta(days=1), self.path).version(self.r))
        (self.path / 'refresh_state.json').write_text(json.dumps({'Dickson': '2026-12-06'}))
        self.assertNotEqual(initial, CachedParcels(TODAY, self.path).version(self.r))


if __name__ == '__main__':
    unittest.main()
