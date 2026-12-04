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
    def test_regional_reports_require_fresh_article_and_keep_owner_attribution(self):
        source = {'home': 'https://news.example/', 'id': 'regional', 'city': 'Example', 'body_selector': '.article-body'}
        article = '<h1>Example Cafe Is Closing Soon</h1><time datetime="2026-12-03"></time><div class="article-body">Cafe owner report. Owner Jane Smith told the paper.</div>'
        client = MagicMock(); client.allowed_host.return_value = True
        client.request.side_effect = ['<a href="/closure">Cafe closing</a>', article]
        records = liq.regional_candidates(source, '2026-12-04', float('inf'), lambda s: client)
        self.assertEqual(records[0]['name'], 'Example Cafe')
        self.assertEqual(records[0]['reported_owner'], 'Jane Smith')
        self.assertEqual(records[0]['when'], 'Closure report published 2026-12-03')
        for text in (article.replace('2026-12-03', '2026-08-01'), article.replace('Cafe owner report.', 'Cafe will remain open.')):
            client.request.side_effect = ['<a href="/closure">Cafe closing</a>', text]
            self.assertEqual(liq.regional_candidates(source, '2026-12-04', float('inf'), lambda s: client), [])

    def test_public_business_route_is_explicitly_not_personal_and_rejects_ambiguity(self):
        candidate = dict(CANDIDATE, reported_owner='Jane Smith')
        html = '<p>Example Company Nashville 615-555-0101 info@example.com</p>'
        client = MagicMock(); client.request.return_value = html
        contacts = liq.business_route(PROFILE, candidate, '2026-12-04', float('inf'), lambda s: client)
        self.assertEqual(contacts[0]['verification'], 'published_company_route_reported_owner')
        self.assertIn('Not a personal direct', contacts[0]['contact_scope'])
        client.request.return_value += '<p>615-555-0102</p>'
        self.assertEqual(liq.business_route(PROFILE, candidate, '2026-12-04', float('inf'), lambda s: client), [])
        self.assertEqual(liq.business_route(PROFILE, CANDIDATE, '2026-12-04', float('inf'), lambda s: client), [])

    def test_square_only_visible_rich_text_is_used(self):
        payload = {'siteData': {'content': {'quill': {'ops': [{'insert': 'Visible 615-555-0101'}]}}},
                   'privateData': {'quill': {'ops': [{'insert': 'Hidden 615-555-9999'}]}}}
        html = '<script>window.__BOOTSTRAP_STATE__ = ' + json.dumps(payload) + ';</script><script>"secret@example.com"</script>'
        text = liq.visible_contact_text(html)
        self.assertIn('Visible', text); self.assertNotIn('Hidden', text); self.assertNotIn('secret', text)

    def test_market_state_is_checkpointed_and_partial_market_keeps_job_due(self):
        with patch.object(liq, 'closure_candidates', return_value=([], 0)), \
                patch.object(liq.market, 'collect', return_value=({'listings': {'one': {}}}, [{'seller_name': 'Jane Smith'}],
                    {'errors': 0, 'remaining_for_today': 2})) as collect:
            state, rows, report = liq.collect({'markets': {'market': {'old': True}}}, [], '2026-12-04', {},
                                              {'companies': [], 'market_sources': [{'id': 'market'}]})
        self.assertEqual(collect.call_args.args[1], {'old': True})
        self.assertEqual(state['markets']['market'], {'listings': {'one': {}}})
        self.assertEqual(report['status'], 'partial'); self.assertEqual(len(rows), 1)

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
        with patch.object(liq, 'closure_candidates', return_value=([CANDIDATE.copy()], 1)), \
                patch.object(liq, 'automatic_report', side_effect=ValueError('owner_missing')) as automatic:
            state, rows, report = liq.collect({}, [], '2026-12-04', {}, registry)
            self.assertEqual(rows, [])
            self.assertEqual(state['candidates']['one']['status'], 'automatic_retry')
            with patch.object(liq, 'automatic_report', return_value={'seller_name':'Jane Smith'}):
                updated, rows, report = liq.collect(state, [], '2026-12-05', {}, registry)
            self.assertEqual(len(rows), 1)
            self.assertEqual(updated['candidates']['one']['first_seen'], '2026-12-04')
            self.assertTrue(updated['candidates']['one']['automatic'])
            self.assertEqual(report['automatic_legacy_qualified'], 1)

    def test_automatic_legacy_overflow_resumes_without_manual_review(self):
        records = [dict(CANDIDATE, key=str(n), name='Example '+str(n)) for n in range(5)]
        with patch.object(liq, 'closure_candidates', side_effect=lambda *a: ([r.copy() for r in records], 5)), \
                patch.object(liq, 'automatic_report', return_value={'seller_name':'Jane Smith'}) as automatic:
            state, rows, report = liq.collect({}, [], '2026-12-04', {}, {'companies': []})
            self.assertEqual(len(rows), 4); self.assertEqual(report['remaining_for_today'], 1)
            state, rows, report = liq.collect(state, [], '2026-12-04', {}, {'companies': []})
            self.assertEqual(len(rows), 1); self.assertEqual(report['remaining_for_today'], 0)
            self.assertEqual(automatic.call_count, 5)

    def test_automatic_legacy_does_not_bypass_warn_or_permission_gates(self):
        records = [dict(CANDIDATE, feed='tn_warn', gate='worksite_identity_review')]
        with patch.object(liq, 'closure_candidates', return_value=(records, 1)), patch.object(liq, 'automatic_report') as automatic:
            _, rows, _ = liq.collect({}, [], '2026-12-04', {}, {'companies': []})
            automatic.assert_not_called(); self.assertEqual(rows, [])

    def test_warn_that_passed_authority_gate_uses_automatic_owner_verification(self):
        records = [dict(CANDIDATE, feed='tn_warn', gate='')]
        with patch.object(liq, 'closure_candidates', return_value=(records, 1)), \
                patch.object(liq, 'automatic_report', return_value={'seller_name':'Jane Smith'}) as automatic:
            _, rows, report = liq.collect({}, [], '2026-12-04', {}, {'companies': []})
            automatic.assert_called_once(); self.assertEqual(len(rows), 1)
            self.assertEqual(report['automatic_legacy_qualified'], 1)
        with patch.object(liq, 'closure_candidates', return_value=([CANDIDATE.copy()], 1)), patch.object(liq, 'automatic_report') as automatic:
            _, rows, _ = liq.collect({}, [], '2026-12-04', {}, {'companies': [], 'blocked_companies':[{'name':CANDIDATE['name'],'reason':'permission_required'}]})
            automatic.assert_not_called(); self.assertEqual(rows, [])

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
