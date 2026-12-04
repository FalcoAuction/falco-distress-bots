import time
import unittest
from unittest.mock import MagicMock

from src.automation import business_exit_discovery as exits


SOURCE = {'id': 'news', 'home': 'https://news.example/', 'body_selector': 'article'}
CASE = {'source': 'news', 'name': 'Example Shop', 'city': 'Akron', 'state': 'OH',
        'event_date': '2026-12-24', 'exit_type': 'owner retirement', 'reference': 'https://news.example/exit',
        'identity_pattern': 'Example Shop', 'signal_pattern': 'retiring', 'date_pattern': 'December 24',
        'asset_pattern': 'equipment', 'owner_name': 'Jane Smith', 'owner_url': 'https://shop.example/',
        'owner_pattern': 'Jane Smith, owner', 'equipment_basis': 'Equipment availability unconfirmed',
        'qualification': 'Confirm sale plans.', 'contact': {'home': 'https://shop.example/',
        'asset_url': 'https://shop.example/', 'identity_pattern': 'Example Shop', 'location_pattern': 'Akron'}}
ARTICLE = '<article>Example Shop equipment. Jane Smith, owner, retiring December 24.</article>'
HOME = '<body>Example Shop Akron. Jane Smith, owner. 330-555-0101 info@shop.example</body>'


class BusinessExitTests(unittest.TestCase):
    def run_source(self, article=ARTICLE, home=HOME, case=None, deadline=None, old=None):
        def factory(source):
            client = MagicMock()
            client.request.return_value = article if source['home'] == SOURCE['home'] else home
            return client
        return exits.source_run(SOURCE, [case or CASE], old or {}, '2026-12-04',
                                deadline or time.monotonic()+100, factory)

    def test_published_owner_route_has_stable_identity_and_actual_geography(self):
        state, rows, report = self.run_source()
        self.assertEqual(report['exported'], 1)
        self.assertEqual(rows[0]['location_state'], 'OH')
        self.assertEqual(rows[0]['out_of_region'], 'yes')
        self.assertEqual(rows[0]['seller_phone'], '+13305550101')
        self.assertEqual(rows[0]['post_url'], CASE['contact']['home'])
        self.assertEqual(rows[0]['price'], '')
        self.assertIn('BUSINESS', rows[0]['contact_source'])
        self.assertIn('not phone/email deliverability', rows[0]['notes'])
        _, repeat, _ = self.run_source(old=state)
        self.assertEqual(rows, repeat)

    def test_changed_event_identity_date_equipment_or_owner_is_held(self):
        for token in ('Example Shop', 'retiring', 'December 24', 'equipment'):
            with self.subTest(token=token):
                self.assertEqual(self.run_source(article=ARTICLE.replace(token, 'missing'))[1], [])
        for token in ('Example Shop', 'Akron', 'Jane Smith, owner'):
            with self.subTest(token=token):
                self.assertEqual(self.run_source(home=HOME.replace(token, 'missing'))[1], [])

    def test_disposition_and_continuity_are_held(self):
        for signal in ('auction scheduled', 'auctioneer', 'business has been sold', 'will remain open', 'no longer closing'):
            self.assertEqual(self.run_source(article=ARTICLE.replace('</article>', signal+'</article>'))[1], [])

    def test_old_or_far_future_event_is_not_exported(self):
        for when in ('2026-01-01', '2027-12-01'):
            case = dict(CASE, event_date=when)
            self.assertEqual(self.run_source(case=case)[1], [])

    def test_ambiguous_routes_and_script_only_contacts_are_held(self):
        for addition in ('330-555-0102', 'another@shop.example'):
            self.assertEqual(self.run_source(home=HOME.replace('</body>', ' '+addition+'</body>'))[1], [])
        self.assertEqual(self.run_source(home=HOME.replace('330-555-0101', '<script>330-555-0101</script>'))[1], [])

    def test_reported_owner_requires_report_evidence_and_business_identity(self):
        case = dict(CASE, reported_owner_pattern='Jane Smith, owner')
        home = HOME.replace('Jane Smith, owner.', '')
        rows = self.run_source(home=home, case=case)[1]
        self.assertEqual(len(rows), 1)
        self.assertIn('attributed to the exit report', rows[0]['contact_source'])
        self.assertEqual(self.run_source(article=ARTICLE.replace('Jane Smith, owner', ''), home=home, case=case)[1], [])

    def test_personal_email_must_be_present_in_owner_context(self):
        case = dict(CASE, personal_email_pattern=r'Contact Jane: (?P<email>[\w.+-]+@[\w.-]+\.[A-Za-z]{2,})')
        home = HOME.replace('</body>', 'Contact Jane: jane@shop.example</body>')
        self.assertEqual(self.run_source(home=home, case=case)[1][0]['seller_email'], 'jane@shop.example')
        self.assertEqual(self.run_source(case=case)[1][0]['seller_email'], '')

    def test_deadline_does_not_replay_old_contact_rows(self):
        old, _, _ = self.run_source()
        state, rows, report = self.run_source(deadline=time.monotonic()+5, old=old)
        self.assertEqual(rows, [])
        self.assertEqual(report['remaining_for_today'], 1)

    def test_rss_requires_current_exit_and_business_headline_same_host(self):
        def feed(title='Repair shop retiring', when='Thu, 03 Dec 2026 10:00:00 GMT', link='https://news.example/new'):
            return f'<rss><channel><item><title>{title}</title><pubDate>{when}</pubDate><link>{link}</link></item></channel></rss>'
        self.assertEqual(len(exits.feed_items(feed(), SOURCE, '2026-12-04')), 1)
        for args in ({'title':'New restaurant opens'}, {'when':'Thu, 01 Jan 2026 10:00:00 GMT'},
                     {'when':'Sun, 06 Dec 2026 10:00:00 GMT'}, {'when':'bad'}, {'link':'https://other.example/new'},
                     {'link':'https://user:password@news.example/new'}):
            self.assertEqual(exits.feed_items(feed(**args), SOURCE, '2026-12-04'), [])
        with self.assertRaises(ValueError):
            exits.feed_items('<!DOCTYPE rss>'+feed(), SOURCE, '2026-12-04')

    def test_no_exit_config_preserves_legacy_collectors(self):
        state, rows, report = exits.collect({}, {}, '2026-12-04', time.monotonic()+2)
        self.assertEqual(state, {})
        self.assertEqual(rows, [])
        self.assertEqual(report['errors'], 0)


if __name__ == '__main__':
    unittest.main()
