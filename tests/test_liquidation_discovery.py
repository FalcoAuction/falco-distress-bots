import copy
import json
import unittest
from datetime import date
from unittest.mock import patch, MagicMock

from src.automation import liquidation_discovery as liq


PROFILE = {'names': ['Example Company'], 'home': 'https://example.com/', 'asset_url': 'https://example.com/',
           'feeds': ['nashville_closures'], 'identity_pattern': 'Example Company', 'location_pattern': 'Nashville',
           'status': 'enabled', 'reviewed_on': '2026-12-04'}
CARD = '<div><p class="h3"><a href="mailto:jane@example.com">Jane Smith</a></p><h5>President / Owner</h5></div>'
CANDIDATE = {'key': 'one', 'name': 'Example Company', 'feed': 'nashville_closures', 'gate': '',
             'reference': 'https://news.example/closure', 'when': 'Dec 2026', 'area': 'Nashville', 'signal': 'Closure report'}


class LiquidationTests(unittest.TestCase):
    def test_named_role_and_contact_must_share_person_card(self):
        found = liq.card_contacts(CARD, 'https://example.com/team', PROFILE['home'])
        self.assertEqual([(c['name'], c['email']) for c in found], [('Jane Smith', 'jane@example.com')])
        wrong = CARD.replace('President / Owner', 'Sales Manager')
        wrong += '<div><h2>Bob Smith</h2><h5>President</h5></div>'
        self.assertEqual(liq.card_contacts(wrong, PROFILE['home'], PROFILE['home']), [])
        self.assertEqual(liq.card_contacts('<div>' + wrong + '</div>', PROFILE['home'], PROFILE['home']), [])

    def test_generic_third_party_hr_and_former_roles_do_not_qualify(self):
        for html in [CARD.replace('jane@', 'info@'), CARD.replace('@example.com', '@agency.com'),
                     CARD.replace('President / Owner', 'Former President'),
                     CARD.replace('President / Owner', 'Vice President Human Resources'),
                     CARD.replace('<h5>President / Owner</h5>', '<p>I used to work for an owner.</p>')]:
            self.assertEqual(liq.card_contacts(html, PROFILE['home'], PROFILE['home']), [])

    def test_contact_name_phone_requires_person_attribution(self):
        found = liq.card_contacts(CARD.replace('mailto:jane@example.com', 'tel:+16155550111'), PROFILE['home'], PROFILE['home'])
        self.assertEqual(found[0]['phone'], '+16155550111')
        self.assertEqual(liq.card_contacts(CARD.replace('Jane Smith', 'Contact Us'), PROFILE['home'], PROFILE['home']), [])

    def test_bounded_same_host_link_discovery_and_identity(self):
        client = MagicMock(); client.allowed_host.side_effect = lambda u: u.startswith('https://example.com/')
        home = '<h1>Example Company Nashville</h1><a href="/team">People</a><a href="https://evil.example/team">Team</a>'
        client.request.side_effect = lambda u: home if u == PROFILE['home'] else CARD
        contacts = liq.discover_contacts(PROFILE, '2026-12-04', float('inf'), lambda p: client)
        self.assertEqual(len(contacts), 1)
        self.assertNotIn('https://evil.example/team', [call.args[0] for call in client.request.call_args_list])
        client.request.return_value = ''; client.request.side_effect = lambda u: 'Wrong Company'
        with self.assertRaisesRegex(ValueError, 'identity'):
            liq.discover_contacts(PROFILE, '2026-12-04', float('inf'), lambda p: client)

    def test_warn_gate_requires_reviewed_current_single_worksite_closure(self):
        review = {'verification': 'verified', 'event_type': 'permanent_closure', 'checked_on': '2026-12-04',
                  'worksite': '123 Main Street Nashville TN', 'worksites': ['123 Main Street Nashville TN'],
                  'employment_window': {'letter_dates': ['2026-12-31']}}
        row = {'id': 'id', 'raw_payload': {'warn': {'company': 'Example'}, 'warn_review': review}}
        self.assertEqual(liq.warn_candidates([row], date(2026,12,4))[0]['gate'], '')
        for changes, expected in [({'verification': 'identity_review'}, 'warn_identity_or_event_review'),
                                  ({'event_type': 'permanent_layoff'}, 'not_permanent_closure'),
                                  ({'checked_on': '2026-11-01'}, 'warn_review_stale'),
                                  ({'worksites': ['A', 'B']}, 'worksite_identity_review'),
                                  ({'employment_window': {'letter_dates': ['2027-12-17']}}, 'outside_current_closure_window')]:
            changed = copy.deepcopy(row); changed['raw_payload']['warn_review'].update(changes)
            self.assertEqual(liq.warn_candidates([changed], date(2026,12,4))[0]['gate'], expected)

    def test_unknown_candidates_persist_and_can_be_resolved_on_later_run(self):
        registry = {'companies': []}
        with patch.object(liq, 'closure_candidates', return_value=([CANDIDATE.copy()], 1)):
            state, rows, report = liq.collect({}, [], '2026-12-04', {}, registry)
            self.assertEqual(rows, [])
            self.assertEqual(state['candidates']['one']['status'], 'company_domain_needs_review')
            contacts = liq.card_contacts(CARD, PROFILE['home'], PROFILE['home'])
            with patch.object(liq, 'discover_contacts', return_value=contacts):
                updated, rows, report = liq.collect(state, [], '2026-12-05', {}, {'companies': [PROFILE]})
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]['first_seen_date'], '2026-12-04')
            self.assertIn('sale authority', rows[0]['notes'])
            self.assertEqual(updated['candidates']['one']['contacts'], contacts)

    def test_blocked_source_is_never_fetched(self):
        with patch.object(liq, 'closure_candidates', return_value=([CANDIDATE.copy()], 1)), patch.object(liq, 'discover_contacts') as crawl:
            state, rows, report = liq.collect({}, [], '2026-12-04', {}, {
                'companies': [PROFILE], 'blocked_companies': [{'name': 'Example Company', 'reason': 'permission_required'}]})
            crawl.assert_not_called(); self.assertEqual(rows, [])
            self.assertEqual(state['candidates']['one']['status'], 'permission_required')

    def test_budget_keeps_queue_due_without_importing_stale_contact(self):
        with patch.object(liq, 'closure_candidates', return_value=([CANDIDATE.copy()], 1)):
            state, rows, report = liq.collect({}, [], '2026-12-04', {}, {'companies': [PROFILE]}, budget=0)
        self.assertEqual(rows, []); self.assertEqual(report['remaining_for_today'], 1)
        self.assertEqual(report['status'], 'partial')

    def test_contact_source_failure_keeps_reason_and_never_exports_old_evidence(self):
        with patch.object(liq, 'closure_candidates', return_value=([CANDIDATE.copy()], 1)), \
                patch.object(liq, 'discover_contacts', side_effect=liq.shared.SourceUnavailable('HTTP 503; not read, not sold')):
            state, rows, report = liq.collect({}, [], '2026-12-04', {}, {'companies': [PROFILE]})
        self.assertEqual(rows, [])
        self.assertEqual(report['status'], 'partial')
        self.assertIn('HTTP 503', state['candidates']['one']['hold_detail'])
        self.assertEqual(state['candidates']['one']['contact_source'], PROFILE['home'])

    def test_disappeared_signal_cannot_reexport_old_contact(self):
        with patch.object(liq, 'closure_candidates', return_value=([], 1)):
            state, rows, report = liq.collect({'candidates': {'one': dict(CANDIDATE, last_seen='2026-12-03', contacts=[{'name': 'Old'}])}}, [], '2026-12-04', {}, {'companies': []})
        self.assertEqual(rows, [])
        self.assertEqual(state['candidates']['one']['status'], 'not_in_current_feed')


if __name__ == '__main__':
    unittest.main()
