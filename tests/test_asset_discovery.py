import copy
import json
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch
from urllib.robotparser import RobotFileParser

from src.automation.asset_discovery import (CONFIG, PublicClient, SourceUnavailable, contacts,
                                          database, discover, observe, parse_listing)
from bs4 import BeautifulSoup

SOURCES = {s['id']: s for s in json.loads(CONFIG.read_text())['sources']}


class ParsingTests(unittest.TestCase):
    def test_stowers_listing_contact_and_serial(self):
        html = '''<body><h3>2019 Cat 326 LR</h3><table>
          <tr><td>Price:</td><td>$145,000</td></tr><tr><td>Serial Num:</td><td>0FBR21015</td></tr>
          <tr><td>Contact:</td><td>Ashton Bayse</td></tr><tr><td>Phone:</td><td>865-546-1414</td></tr>
          <tr><td>Location:</td><td>East Knoxville, TN</td></tr></table>
          <a href="mailto:?subject=Share">Email</a></body>'''
        row = parse_listing(SOURCES['stowers'], 'https://www.stowerscat.com/used-equipment/excavators/test/', html)['row']
        self.assertEqual((row['price'], row['seller_name'], row['seller_phone'], row['identifier']),
                         ('145000', 'Ashton Bayse', '+18655461414', '0FBR21015'))
        self.assertEqual(row['seller_email'], '')
        self.assertEqual(row['location_city'], 'East Knoxville')

    def test_share_addresses_and_multiple_contacts(self):
        soup = BeautifulSoup('<a href="mailto:someone@example.com?Subject=x">share</a><a href="mailto:owner@example.org">demo</a><a href="mailto:one@actual.test">one</a><a href="mailto:two@actual.test">two</a>', 'html.parser')
        self.assertEqual(contacts(soup)[0], ['one@actual.test', 'two@actual.test'])

    def test_asset_location_is_not_dealer_hq(self):
        html = '''<main><h1>2022 R44 Raven 2</h1><div class="summary"><p class="price">$425,000</p>
          Located in Texas. Call or text Jimmy at 865-719-6478</div></main><footer>Sevierville, TN
          <a href="tel:8657196478">call</a><a href="mailto:jimgmc@hotmail.com">email</a></footer>'''
        parsed = parse_listing(SOURCES['tj'], 'https://www.tjhelicopters.com/product/test/', html)
        self.assertEqual(parsed['row']['location_state'], 'TX')
        self.assertEqual(parsed['row']['seller_name'], 'Jimmy')
        self.assertEqual(parsed['row']['seller_email'], 'jimgmc@hotmail.com')

    def test_sold_and_leases_are_not_sale_opportunities(self):
        html = '<main><h1>R44 for lease</h1><div class="summary"><p class="price">$110</p><p>Sold</p></div></main>'
        self.assertEqual(parse_listing(SOURCES['tj'], 'https://www.tjhelicopters.com/product/test/', html)['status'], 'lease')
        html = html.replace('for lease', 'Raven').replace('$110', '$250,000')
        self.assertEqual(parse_listing(SOURCES['tj'], 'https://www.tjhelicopters.com/product/test/', html)['status'], 'inactive')

    def test_hbg_contact_and_source_claim_not_numeric_drop(self):
        html = '<article><h2 class="banner-head">2019 Palm Beach GT50</h2><h3 class="logo-clr">$949,000</h3><p class="logo-clr fw-500">Nashville, TN</p><p>Seller highly motivated. Price reduced.</p><a href="mailto: colin@hbgyachts.com">email</a></article>'
        parsed = parse_listing(SOURCES['hbg'], 'https://hbgyachts.com/yacht-listing/test/', html)
        self.assertEqual(parsed['row']['price'], '949000')
        self.assertEqual(parsed['row']['location_state'], 'TN')
        self.assertEqual(parsed['row']['seller_email'], 'colin@hbgyachts.com')
        self.assertTrue(any('prior amount unverified' in s for s in parsed['signals']))
        self.assertEqual(parsed['row']['previous_price'], '')

    def test_similar_listing_flags_do_not_leak(self):
        html = '<main><h1>2001 Sea Ray Sundancer 380</h1><li class="item-price">$111,000</li><p>Jamestown, KY</p><h2>Similar Listings</h2>Sold! Reduced Price!</main>'
        parsed = parse_listing(SOURCES['elite'], 'https://eliteboatsales.net/boat/test/', html)
        self.assertEqual(parsed['status'], 'listed')
        self.assertEqual(parsed['signals'], [])
        self.assertEqual(parsed['row']['asset_class'], 'yacht')


class HistoryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(); self.addCleanup(self.temp.cleanup)
        self.db = database(Path(self.temp.name) / 'history.sqlite3'); self.addCleanup(self.db.close)

    def parsed(self, price='200000'):
        html = f'<main><h1>2022 R44 Raven 2</h1><div class="summary"><p class="price">${price}</p></div></main>'
        return parse_listing(SOURCES['tj'], 'https://www.tjhelicopters.com/product/test/', html)

    def test_observed_drop_and_same_day_replay(self):
        observe(self.db, self.parsed(), '2026-12-01')
        row = observe(self.db, self.parsed('180000'), '2026-12-03')
        self.assertIn('Observed price cut', row['signals'])
        self.assertEqual(row['days_on_market'], '2')
        repeated = observe(self.db, self.parsed('180000'), '2026-12-03')
        self.assertEqual(row, repeated)
        self.assertEqual(self.db.execute('select count(*) from listing_snapshots').fetchone()[0], 2)

    def test_rounding_and_price_increase_do_not_create_drop(self):
        observe(self.db, self.parsed(), '2026-12-01')
        row = observe(self.db, self.parsed('199999'), '2026-12-02')
        self.assertNotIn('Observed price cut', row['signals'])
        row = observe(self.db, self.parsed('210000'), '2026-12-03')
        self.assertNotIn('Observed price cut', row['signals'])

    def test_old_observation_cannot_regress_history(self):
        observe(self.db, self.parsed(), '2026-12-03')
        with self.assertRaises(ValueError):
            observe(self.db, self.parsed('100000'), '2026-12-01')
        self.assertEqual(self.db.execute('select last_price from listing_state').fetchone()[0], '200000')

    def test_discovery_age_is_not_claimed_as_listing_age(self):
        observe(self.db, self.parsed(), '2026-08-01')
        row = observe(self.db, self.parsed(), '2026-12-03')
        self.assertEqual(row['days_basis'], 'first_seen')
        self.assertIn('actual listing start unverified', row['signals'])


class AccessTests(unittest.TestCase):
    def test_restricted_and_expired_sources_stop_before_network(self):
        for source, when in [(SOURCES['aerista'], '2026-12-03'), (SOURCES['hbg'], '2027-02-01')]:
            client = PublicClient(source)
            with patch.object(client.session, 'get') as get:
                with self.assertRaises(SourceUnavailable):
                    client.open(when)
                get.assert_not_called()

    def test_external_urls_and_robots_denials_stop_before_network(self):
        client = PublicClient(SOURCES['hbg'])
        client.robots = RobotFileParser(); client.robots.parse(['User-agent: *', 'Disallow: /private/'])
        for url in ['https://evil.test/x', 'https://hbgyachts.com/private/x', 'http://hbgyachts.com/x']:
            with patch.object(client.session, 'get') as get:
                with self.assertRaises(SourceUnavailable):
                    client.request(url)
                get.assert_not_called()

    def test_discovery_filters_external_and_non_listing_links(self):
        client = PublicClient(SOURCES['tj'])
        with patch.object(client, 'request', return_value='<a href="/product/test/">ship</a><a href="https://evil.test/product/fake/">bad</a><a href="/contact/">contact</a>'):
            urls, _ = discover(client)
        self.assertEqual(urls, ['https://www.tjhelicopters.com/product/test/'])


if __name__ == '__main__':
    unittest.main()
