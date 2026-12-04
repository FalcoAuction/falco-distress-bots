import copy
import json
import tempfile
import unittest
from datetime import date
from contextlib import closing
from pathlib import Path
from unittest.mock import patch
from urllib.robotparser import RobotFileParser

from src.automation import asset_discovery as shared, closure_discovery as closure

SOURCE = next(s for s in json.loads(shared.CONFIG.read_text())['sources'] if s['id'] == 'closures')


def feed(name='51 North Taproom (opened 2017)', when='Dec 13, 2026', status='announced closure', notes=''):
    cells = [name, 'Food and drink', 'The Nations', when, status, 'Lease ending', notes,
             '<a href="https://news.example/closure">News</a>']
    return '<table><tr>' + ''.join('<th>' + v + '</th>' for v in
        ['Business', 'Type', 'Where', 'When', 'Status', 'Reported reason', 'Notes', 'Source']) + '</tr><tr>' + ''.join('<td>' + v + '</td>' for v in cells) + '</tr></table>'


def business(profile):
    return '<h1>' + profile['name'] + '</h1>Jamy Borda and Will Shuff' + ''.join(
        '<a href="' + prefix + profile[key] + '">Contact</a>' for prefix, key in [('mailto:', 'email'), ('tel:', 'phone')] if profile.get(key))


def opened(client, observed_on):
    if client.source['status'] != 'enabled':
        raise shared.SourceUnavailable('not enabled')
    if (date.fromisoformat(observed_on) - date.fromisoformat(client.source['reviewed_on'])).days > 30:
        raise shared.SourceUnavailable('review expired')
    client.robots = RobotFileParser(); client.robots.parse(['User-agent: *', 'Allow: /'])


class ClosureTests(unittest.TestCase):
    def test_date_precision_and_eligibility(self):
        self.assertEqual(closure.date_bounds('Apr 2027'), (date(2027,4,1), date(2027,4,30)))
        self.assertIsNone(closure.date_bounds('2026 (date not established)'))
        for changes in [dict(when='Sep 1, 2026'), dict(when='Dec 2027'), dict(status='reopened'),
                        dict(notes='Already at auction'), dict(notes='Sold to another operator')]:
            self.assertEqual(closure.candidates(feed(**changes), '2026-12-04')[0], [])
        self.assertEqual(len(closure.candidates(feed(when='Apr 2027'), '2026-12-04')[0]), 1)
        with self.assertRaises(ValueError): closure.candidates('<html>Changed markup</html>', '2026-12-04')

    def test_unknown_business_is_not_enriched_from_publisher_contacts(self):
        c = shared.PublicClient(SOURCE); c.observed_on = '2026-12-04'
        with patch.object(c, 'request', return_value=feed(name='Unknown Company') + '<a href="mailto:editor@example.org">Editor</a>'):
            urls, stats = closure.discover(c)
        self.assertEqual(urls, [])
        self.assertEqual(stats['unmapped_candidates'], 1)
        self.assertTrue(stats['valid_empty'])
        c.session.close()

    def test_named_owner_and_company_contact_are_distinct(self):
        for p in SOURCE['contact_profiles']:
            record = closure.candidates(feed(name=p['name']), '2026-12-04')[0][0]
            payload = json.dumps({'record':record, 'pages':{u:business(p) for u in p['pages']}})
            parsed = closure.parse_listing(SOURCE, p['home'], payload)
            row = parsed['row']
            self.assertEqual(row['seller_name'], p.get('owner_name', ''))
            self.assertEqual(row['seller_email'], p.get('email', ''))
            self.assertEqual(row['price'], '')
            self.assertEqual(row['post_url'], p['home'])
            self.assertIn('not a confirmed asset sale', row['notes'])
            if p.get('email'):
                with self.assertRaises(ValueError):
                    closure.parse_listing(SOURCE, p['home'], payload.replace(p['email'], 'other@example.org'))
        p = SOURCE['contact_profiles'][0]
        payload = json.dumps({'record':closure.candidates(feed(), '2026-12-04')[0][0], 'pages':{u:business(p).replace('Will Shuff','Somebody Else') for u in p['pages']}})
        with self.assertRaises(ValueError): closure.parse_listing(SOURCE, p['home'], payload)

    def test_collect_repeat_keeps_identity_and_failures_are_not_exported(self):
        requested = []
        def request(c, url, check_robots=True):
            requested.append(url)
            if url == SOURCE['indexes'][0]: return feed()
            return business(c.source)
        with tempfile.TemporaryDirectory() as temp, patch.object(shared.PublicClient, 'open', opened), patch.object(shared.PublicClient, 'request', request):
            first = shared.collect(SOURCE, Path(temp), '2026-12-04', 100000)
            self.assertEqual((first['status'], first['exported']), ('ok', 1))
            original = Path(first['csv']).read_bytes()
            second = shared.collect(SOURCE, Path(temp), '2026-12-04', 100000)
            self.assertEqual(original, Path(second['csv']).read_bytes())
            self.assertNotIn('https://news.example/closure', requested)
            with closing(shared.database(Path(temp) / 'history.sqlite3')) as db:
                self.assertEqual(db.execute('select count(*) from listing_state').fetchone()[0], 1)
            def blocked(c, url, check_robots=True):
                if c.source['home'] != SOURCE['home']: raise shared.SourceUnavailable('robots disallow')
                return feed()
            with patch.object(shared.PublicClient, 'request', blocked):
                failed = shared.collect(SOURCE, Path(temp), '2026-12-05', 100000)
                self.assertEqual((failed['status'], failed['exported']), ('partial', 0))
                self.assertNotIn('csv', failed)

    def test_empty_eligible_set_is_success_but_expired_contact_review_is_partial(self):
        with tempfile.TemporaryDirectory() as temp, patch.object(shared.PublicClient, 'open', opened):
            with patch.object(shared.PublicClient, 'request', return_value=feed(name='Unknown')):
                result = shared.collect(SOURCE, Path(temp), '2026-12-04', 100000)
                self.assertEqual((result['status'], result['exported']), ('ok', 0))
            expired = copy.deepcopy(SOURCE)
            expired['contact_profiles'][0]['reviewed_on'] = '2026-10-01'
            with patch.object(shared.PublicClient, 'request', return_value=feed()):
                result = shared.collect(expired, Path(temp), '2026-12-04', 100000)
                self.assertEqual((result['status'], result['exported']), ('partial', 0))


if __name__ == '__main__':
    unittest.main()
