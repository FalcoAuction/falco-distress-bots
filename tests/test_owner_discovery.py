import copy
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.robotparser import RobotFileParser

from src.automation import asset_discovery as shared, owner_discovery as owner

SOURCES = {s['id']: s for s in json.loads(shared.CONFIG.read_text())['sources']}
URL = 'https://www.tworld.com/locations/tennessee/knoxvillechattanooga/listings/asset-sale'


def listing(description='Asset sale of a restaurant no longer operating; landlord is highly motivated.', price='125000', availability='InStock', contact=True):
    product = {'@type':'Product', 'url':URL, 'name':'Restaurant', 'description':description,
               'offers':{'price':price, 'priceCurrency':'USD', 'availability':'https://schema.org/' + availability},
               'additionalProperty':[{'name':'Furniture, Fixtures, and Equipment','value':'105500'},
                                     {'name':'Location','value':'Knoxville, Knox County, Tennessee'}]}
    person = {'@type':'Person','jobTitle':'Business Broker','name':'Listing Broker',
              'email':'broker@business.test','telephone':'865-555-0101','worksFor':{'name':'Brokerage'}}
    html = '<script type="application/ld+json" data-hid="listing-product-json-ld">' + json.dumps(product) + '</script>'
    if contact:
        html += '<script type="application/ld+json" data-hid="listing-person-json-ld">' + json.dumps(person) + '</script>'
    return html + '<footer><a href="tel:6155559999">Office</a></footer><h3>Similar Listings</h3>Retirement'


class OwnerTests(unittest.TestCase):
    def test_closed_business_is_not_sold_listing_and_landlord_is_not_seller(self):
        p = owner.parse_listing(SOURCES['tworld'], URL, listing())
        self.assertEqual(p['status'], 'listed')
        self.assertEqual(p['row']['price'], '125000')
        self.assertIn('$105,500', p['row']['notes'])
        self.assertTrue(any('closure' in s for s in p['signals']))
        self.assertFalse(any('seller motivation' in s or 'retirement' in s for s in p['signals']))
        self.assertEqual((p['row']['seller_phone'], p['row']['seller_type']), ('+18655550101', 'broker'))
        self.assertEqual(owner.parse_listing(SOURCES['tworld'], URL, listing(availability='SoldOut'))['status'], 'inactive')

    def test_no_office_contact_substitution_and_identity_guard(self):
        p = owner.parse_listing(SOURCES['tworld'], URL, listing(contact=False))
        p['row']['signals'] = '; '.join(p['signals'])
        self.assertEqual(p['row']['seller_phone'], '')
        self.assertEqual(owner.hold_reason(p), 'no_verified_public_contact')
        with self.assertRaises(ValueError):
            owner.parse_listing(SOURCES['tworld'], URL + '-wrong', listing())
        with self.assertRaises(ValueError):
            owner.parse_listing(SOURCES['tworld'], URL, listing(price='NaN'))

    def test_sitemap_encoded_unicode_matches_published_listing_url(self):
        encoded = URL + '-%E2%80%93-sale'
        html = listing().replace(URL, URL + '-\u2013-sale')
        self.assertEqual(owner.parse_listing(SOURCES['tworld'], encoded, html)['status'], 'listed')

    def test_price_withheld_observation_is_held_without_guessing_price_or_availability(self):
        breadcrumb = {'@type':'BreadcrumbList','itemListElement':[{'item':URL}]}
        html = '<script type="application/ld+json" data-hid="listing-post-breadcrumb-json-ld">' + json.dumps(breadcrumb) + '</script>'
        html += '<h1>Business</h1><div><h2>Listing Details</h2>Price: --<ul><li>Sales: <span>$1,171,382</span></li><li>Furniture, Fixtures, and Equipment: <span>$370,664</span></li><li>Reason for Selling: <span>Retirement</span></li></ul></div><div class="listing-description">Training business.</div>'
        p = owner.parse_listing(SOURCES['tworld'], URL, html)
        self.assertEqual(p['row']['price'], '')
        self.assertEqual(p['status'], 'availability_unverified')
        self.assertIn('$370,664', p['row']['notes'])
        with self.assertRaises(ValueError):
            owner.parse_listing(SOURCES['tworld'], URL, html.replace('Price: --', 'Price: $123,000'))

    def test_price_cut_and_staleness_qualify_only_from_durable_observations(self):
        with tempfile.TemporaryDirectory() as folder:
            db = shared.database(Path(folder) / 'history.sqlite3')
            try:
                p = owner.parse_listing(SOURCES['tworld'], URL, listing(description='Equipment included.', price='150000'))
                shared.observe(db, p, '2026-09-01')
                self.assertEqual(owner.hold_reason(p), 'no_motivation_signal')
                p = owner.parse_listing(SOURCES['tworld'], URL, listing(description='Equipment included.'))
                shared.observe(db, p, '2026-12-03')
                self.assertIsNone(owner.hold_reason(p))
                self.assertIn('Observed price cut', p['row']['signals'])
                self.assertIn('actual listing start unverified', p['row']['signals'])
                self.assertEqual(p['row']['days_basis'], 'first_seen')
            finally:
                db.close()

    def test_new_urls_discovered_but_other_states_excluded(self):
        class Client:
            source = SOURCES['tworld']
            def request(self, url):
                return '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">' + ''.join('<url><loc>' + u + '</loc></url>' for u in [URL, URL, URL.replace('/tennessee/', '/florida/')]) + '</urlset>'
            def allowed_host(self, url): return True
        self.assertEqual(owner.discover(Client())[0], [URL])

    def test_loch_closed_and_leased_index_cards_excluded(self):
        class Client:
            source = SOURCES['loch']
            def request(self, url):
                return ''.join(f'<div class="property-card"><h2><a href="/property-slug/{i}/">Asset</a></h2>{status}</div>' for i, status in enumerate(['For Sale','Closed For Sale','For Lease']))
            def allowed_host(self, url): return True
        self.assertEqual(owner.discover(Client())[0], ['https://lochcompany.com/property-slug/0/'])

    def test_loch_price_and_contacts_do_not_come_from_related_properties(self):
        html = '''<h1></h1><h1>Manufacturing business<div>For Sale</div></h1>
          <p>Price: $625,000</p><div class="right-area"><div class="text-holder">
          <a href="mailto:broker@business.test">Contact</a><a href="tel:6155550101">Call</a></div></div>
          <div class="left-area-top">Asset sale includes machinery. Annual revenue $1,450,000.</div>
          Details Sale status: Open Sale / lease: For Sale
          <div class="right-area"><h4>More Listings</h4>Price $9,999,999 Closed
          <a href="mailto:unrelated@business.test">Unrelated</a></div>'''
        p = owner.parse_listing(SOURCES['loch'], 'https://lochcompany.com/property-slug/manufacturing/', html)
        self.assertEqual((p['status'], p['row']['price'], p['row']['seller_email']), ('listed','625000','broker@business.test'))
        self.assertEqual(p['row']['seller_name'], '')
        self.assertTrue(p['tangible_assets'])
        self.assertEqual(owner.parse_listing(SOURCES['loch'], 'https://lochcompany.com/property-slug/manufacturing/', html.replace('Sale status: Open','Sale status: Closed'))['status'], 'inactive')

    def test_owner_email_tied_to_owner_block_and_closure_not_product_discount(self):
        class Client:
            def request(self, url):
                return '<div class="prose"><a href="mailto:owner@retail.test">Published Owner</a>President / 5th Generation Owner</div><a href="mailto:other@retail.test">Staff</a>'
        html = "Levy's Clothier is closing its doors in December 2026. Product sale $105.00"
        p = owner.parse_listing(SOURCES['levys'], SOURCES['levys']['home'], html, Client())
        self.assertEqual((p['row']['seller_name'], p['row']['seller_email'], p['row']['price']), ('Published Owner','owner@retail.test',''))
        with self.assertRaises(ValueError):
            owner.parse_listing(SOURCES['levys'], SOURCES['levys']['home'], 'Product sale $105.00', Client())

    def test_capped_daily_run_rotates_and_reports_remaining(self):
        source = copy.deepcopy(SOURCES['tworld']); source['max_details'] = 1
        urls = [URL, URL + '2']
        with tempfile.TemporaryDirectory() as folder, patch.object(shared.PublicClient, 'open'), patch.object(shared.PublicClient, 'request', return_value='page'), patch.object(owner, 'discover', return_value=(urls, {})):
            def parse(source, url, html, client):
                return owner_original(source, url, listing().replace(URL, url))
            owner_original = owner.parse_listing
            with patch.object(owner, 'parse_listing', side_effect=parse):
                first = shared.collect(source, Path(folder), '2026-12-03', 100000)
                second = shared.collect(source, Path(folder), '2026-12-03', 100000)
            self.assertEqual((first['remaining_for_today'], second['remaining_for_today']), (1, 0))
            self.assertEqual((first['exported'], second['exported']), (1, 1))

    def test_crawl_delay_honored(self):
        client = shared.PublicClient(SOURCES['tworld'])
        client.robots = RobotFileParser(); client.robots.parse(['User-agent: *','Crawl-delay: 10','Allow: /'])
        client.last_request = 100
        with patch.object(shared.time, 'monotonic', return_value=101), patch.object(shared.time, 'sleep') as sleep, patch.object(client.session, 'get', side_effect=ValueError('stop')):
            with self.assertRaises(ValueError): client.request(URL)
            sleep.assert_called_once_with(9)
        client.session.close()


if __name__ == '__main__': unittest.main()
