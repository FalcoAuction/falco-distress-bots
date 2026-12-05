import time
import unittest
from unittest.mock import MagicMock, patch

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
AUTO_ARTICLE = '''<html><head><meta property="article:published_time" content="2026-12-03T10:00:00Z"></head>
<h1>Example Repair Shop Closing December 24</h1><article>
<p><a href="https://shop.example/">Example Repair Shop</a> at 123 Main Street in Akron is closing December 24.
Owner Jane Smith said the repair shop equipment will be sold.</p></article></html>'''
AUTO_HOME = '''<html><head><title>Example Repair Shop</title>
<script type="application/ld+json">{"@type":"LocalBusiness","name":"Example Repair Shop",
"address":{"streetAddress":"123 Main Street","addressLocality":"Akron","addressRegion":"OH"}}</script></head>
<body><h1>Example Repair Shop</h1><p>Akron. Owner Jane Smith welcomes you. 330-555-0101 info@shop.example</p></body></html>'''
PLAIN_ARTICLE = AUTO_ARTICLE.replace('123 Main Street in Akron', '(123 N. Main), in Akron').replace(
    'equipment will be sold.', 'equipment will be sold. Call 330-555-0101.')
PLAIN_HOME = '''<html><head><title>Example Repair Shop</title></head><body>
<h1>Example Repair Shop</h1><p>123 North Main Road, Akron, OH 44301</p>
<a href="/our-story">Our Story</a><a href="/our-mission">Our Mission</a><a href="/visit">Visit</a>
<a href="/contact-us.html">Contact Us</a></body></html>'''
PLAIN_CONTACT = '''<html><body><h1>Contact Example Repair Shop</h1><p>123 N. Main Rd. Akron, OH 44301</p>
<a href="tel:3305550101">Call us</a><a href="mailto:info@shop.example?subject=Inquiry">Email us</a></body></html>'''


class AutomaticQualificationTests(unittest.TestCase):
    def plain_qualify(self, article=PLAIN_ARTICLE, contact=PLAIN_CONTACT, home=PLAIN_HOME):
        client = MagicMock()
        client.request.side_effect = lambda url: contact if 'contact-us' in url else home
        return exits.automatic_row(SOURCE, {'url':'https://news.example/new'}, article,
                                   '2026-12-04', time.monotonic()+100, lambda p: client)

    def test_visible_postal_address_and_linked_contact_page_qualify_reported_owner(self):
        row = self.plain_qualify()
        self.assertEqual(row['seller_name'], 'Jane Smith')
        self.assertEqual(row['seller_phone'], '+13305550101')
        self.assertEqual(row['seller_email'], 'info@shop.example')
        self.assertEqual(row['location_city'], 'Akron')
        self.assertIn('/contact-us.html', row['contact_source'])
        self.assertIn('Owner named in current exit report', row['contact_source'])
        self.assertIn('abbreviated street', row['notes'])

    def test_short_address_needs_independent_city_and_matching_article_phone(self):
        for article in (PLAIN_ARTICLE.replace('330-555-0101','330-555-0199'),
                        PLAIN_ARTICLE.replace('Call 330-555-0101.', ''),
                        PLAIN_ARTICLE.replace('in Akron', 'in Columbus'),
                        PLAIN_ARTICLE.replace('123 N. Main', '124 N. Main'),
                        PLAIN_ARTICLE.replace('123 N. Main', '123 S. Main'),
                        PLAIN_ARTICLE.replace('123 N. Main', '123 N. Main Street'),
                        PLAIN_ARTICLE.replace('123 N. Main', '123 N. Main Industrial')):
            with self.subTest(article=article), self.assertRaises(ValueError):
                self.plain_qualify(article=article)

    def test_reported_owner_must_be_bound_to_business_and_not_contradicted(self):
        article = PLAIN_ARTICLE.replace('Owner Jane Smith', '</p><p>Other Company owner Jane Smith')
        with self.assertRaisesRegex(ValueError, 'owner_not_confirmed'):
            self.plain_qualify(article=article)
        for evidence in ('Owner John Smith', 'Former owner Jane Smith', 'Jane Smith, former owner'):
            with self.subTest(evidence=evidence), self.assertRaisesRegex(ValueError, 'owner_not_confirmed'):
                self.plain_qualify(contact=PLAIN_CONTACT.replace('</body>', '<p>'+evidence+'</p></body>'))

    def test_multiple_real_addresses_are_not_collapsed_to_force_match(self):
        contact = PLAIN_CONTACT.replace('</body>', '<p>456 South Main Road, Akron, OH 44301</p></body>')
        with self.assertRaisesRegex(ValueError, 'address'):
            self.plain_qualify(contact=contact)

    def test_mailing_city_alias_requires_identical_street_state_and_zip(self):
        home = AUTO_HOME.replace('"addressRegion":"OH"', '"addressRegion":"OH","postalCode":"44301"')
        home = home.replace('</body>', '<p>123 Main Street, Mailing City, OH 44301</p></body>')
        self.assertEqual(self.qualify(home=home)['location_city'], 'Akron')
        with self.assertRaisesRegex(ValueError, 'address'):
            self.qualify(home=home.replace('Mailing City, OH 44301', 'Mailing City, OH 99999'))

    def test_phone_digits_before_address_are_not_part_of_street(self):
        home = PLAIN_HOME.replace('123 North Main Road', '330-555-9912 Location 123 North Main Road')
        addresses = exits.company_addresses([('url', home, exits.company_page(home)[1])], 'Example Repair Shop')
        self.assertEqual(addresses, {('123 n main rd', 'Akron', 'OH')})

    def test_scripts_forms_and_foreign_email_links_are_not_contact_evidence(self):
        contact = PLAIN_CONTACT.replace('info@shop.example', 'designer@agency.example')
        contact = contact.replace('</body>', '<script>hidden@shop.example 330-555-0199</script><form>330-555-0188</form></body>')
        row = self.plain_qualify(contact=contact)
        self.assertEqual(row['seller_email'], '')
        self.assertEqual(row['seller_phone'], '+13305550101')

    def test_cafe_accents_and_owner_after_name_are_normalized_without_fuzzy_identity(self):
        self.assertEqual(exits.normalized('The Bakery Caf\u00e9'), exits.normalized('The Bakery Cafe'))
        row = self.qualify(home=AUTO_HOME.replace('Owner Jane Smith', 'Jane Smith, owner'))
        self.assertEqual(row['seller_name'], 'Jane Smith')

    def qualify(self, article=AUTO_ARTICLE, home=AUTO_HOME):
        factory = MagicMock(); factory.return_value.request.return_value = home
        return exits.automatic_row(SOURCE, {'url':'https://news.example/new'}, article,
                                   '2026-12-04', time.monotonic()+100, factory)

    def test_never_registered_business_qualifies_from_published_evidence(self):
        row = self.qualify()
        self.assertEqual(row['seller_company'], 'Example Repair Shop')
        self.assertEqual(row['seller_name'], 'Jane Smith')
        self.assertEqual(row['seller_phone'], '+13305550101')
        self.assertEqual(row['seller_email'], 'info@shop.example')
        self.assertEqual(row['location_state'], 'OH')
        self.assertIn('2026-12-24', row['signals'])
        self.assertIn('not a personal direct line', row['contact_source'])

    def test_wrong_location_owner_business_or_phone_does_not_qualify(self):
        for home in (AUTO_HOME.replace('123 Main Street','789 Main Street'),
                     AUTO_HOME.replace('Akron','Columbus'), AUTO_HOME.replace('Example Repair Shop','Another Shop'),
                     AUTO_HOME.replace('Owner Jane Smith','Owner John Smith'),
                     AUTO_HOME.replace('Owner Jane Smith','Former owner Jane Smith'),
                     AUTO_HOME.replace('330-555-0101','330-555-0101 330-555-0102')):
            with self.assertRaises(ValueError):
                self.qualify(home=home)
        with self.assertRaisesRegex(ValueError, 'conflicting'):
            self.qualify(article=AUTO_ARTICLE.replace('equipment','330-555-0102 equipment'))

    def test_unrelated_footer_contacts_and_unseen_domain_are_not_guessed(self):
        for article in (AUTO_ARTICLE.replace('Owner Jane Smith','Reporter Jane Smith'),
                        AUTO_ARTICLE.replace('https://shop.example/','https://facebook.com/shop'),
                        AUTO_ARTICLE.replace('href="https://shop.example/"',''),
                        AUTO_ARTICLE.replace('Owner Jane Smith','Owner Jane Smith and owner John Smith')):
            with self.assertRaises(ValueError):
                self.qualify(article=article)

    def test_disposition_staleness_ambiguous_dates_and_missing_equipment_are_rejected(self):
        for text in ('will remain open', 'auctioneer assigned', 'temporarily closed', 'relocating', 'new owner', 'reopening',
                     'following the death of its owner', 'the owner Jane Smith passed away'):
            with self.assertRaises(ValueError):
                self.qualify(article=AUTO_ARTICLE.replace('</p>',text+'</p>'))
        for article in (AUTO_ARTICLE.replace('2026-12-03','2026-01-03'),
                        AUTO_ARTICLE.replace('2026-12-03','2026-12-06'),
                        AUTO_ARTICLE.replace('closing December 24','closing December 24 or December 31'),
                        AUTO_ARTICLE.replace('closing December 24','closing someday')):
            with self.assertRaises(ValueError):
                self.qualify(article=article)

    def test_multiple_emails_allow_verified_phone_but_never_guess_email(self):
        row = self.qualify(home=AUTO_HOME.replace('info@shop.example','info@shop.example jane@shop.example'))
        self.assertEqual(row['seller_email'], '')
        self.assertEqual(row['seller_phone'], '+13305550101')

    def test_related_article_dates_do_not_override_main_publication(self):
        row = self.qualify(article=AUTO_ARTICLE.replace('</html>','<aside><time datetime="2025-01-01"></time></aside></html>'))
        self.assertEqual(row['seller_name'], 'Jane Smith')

    def test_generic_headline_can_use_unique_linked_business_in_exit_lead(self):
        article = AUTO_ARTICLE.replace('<h1>Example Repair Shop Closing December 24</h1>', '<h1>Local Shop Closing December 24</h1>')
        self.assertEqual(self.qualify(article=article)['seller_company'], 'Example Repair Shop')

    def test_verified_retirement_does_not_claim_business_closure(self):
        article = AUTO_ARTICLE.replace('Closing', 'Owner Retiring').replace('closing', 'retiring')
        article = article.replace('</p>', 'The future is unclear.</p>')
        row = self.qualify(article=article)
        self.assertTrue(row['signals'].startswith('retirement;'))
        self.assertIn('availability unconfirmed', row['notes'])

    def test_schema_name_objects_do_not_crash_collector(self):
        home = AUTO_HOME.replace('<body>', '<script type="application/ld+json">{"@type":"Organization","name":{"bad":"shape"},"address":{}}</script><body>')
        self.assertEqual(self.qualify(home=home)['seller_name'], 'Jane Smith')

    def test_cross_year_exit_uses_publication_window(self):
        row = self.qualify(article=AUTO_ARTICLE.replace('December 24','January 24'))
        self.assertIn('2027-01-24', row['signals'])

    def test_missing_company_permission_is_retried_not_bypassed(self):
        factory = MagicMock(); factory.return_value.open.side_effect = exits.shared.SourceUnavailable('New terms link requires review')
        with self.assertRaises(exits.shared.SourceUnavailable):
            exits.automatic_row(SOURCE, {'url':'https://news.example/new'}, AUTO_ARTICLE,
                                '2026-12-04', time.monotonic()+100, factory)
        factory.return_value.request.assert_not_called()
        factory.return_value.session.close.assert_called_once()

    def test_private_literal_and_external_redirect_targets_are_refused(self):
        client = exits.AutomaticClient({'home':'https://shop.example/'})
        try:
            for ip in ('127.0.0.1','10.0.0.1','169.254.169.254','::1'):
                with patch.object(exits.socket, 'getaddrinfo', return_value=[(2,1,6,'',(ip,443))]):
                    self.assertFalse(client.allowed_host('https://shop.example/'))
            with patch.object(exits.socket, 'getaddrinfo', return_value=[(2,1,6,'',('8.8.8.8',443))]):
                self.assertTrue(client.allowed_host('https://shop.example/'))
                for url in ('http://shop.example/','https://shop.example:1234/','https://other.example/', 'https://user:pass@shop.example/'):
                    self.assertFalse(client.allowed_host(url))
        finally:
            client.session.close()

    def test_live_queue_admits_unregistered_business_and_retries_without_operator(self):
        source = dict(SOURCE, feed='https://news.example/feed')
        feed = '<rss><channel><item><title>Repair shop closing</title><link>https://news.example/new</link><pubDate>Thu, 03 Dec 2026 10:00:00 GMT</pubDate></item></channel></rss>'
        def factory(profile):
            c = MagicMock(); c.request.side_effect = lambda url: feed if url.endswith('/feed') else AUTO_ARTICLE if url.endswith('/new') else '<html></html>'
            return c
        company = MagicMock(); company.return_value.request.return_value = AUTO_HOME.replace('Owner Jane Smith','Jane Smith')
        state, rows, report = exits.source_run(source, [], {}, '2026-12-04', time.monotonic()+100, factory, company)
        self.assertEqual(rows, []); self.assertEqual(report['automatic_attempted'], 1)
        company.return_value.request.return_value = AUTO_HOME
        state, rows, report = exits.source_run(source, [], state, '2026-12-05', time.monotonic()+100, factory, company)
        self.assertEqual(len(rows), 1); self.assertEqual(report['automatic_qualified'], 1)
        self.assertEqual(rows[0]['first_seen_date'], '2026-12-04')
        _, rows, report = exits.source_run(source, [], state, '2026-12-05', time.monotonic()+100, factory, company)
        self.assertEqual(rows, []); self.assertEqual(report['automatic_attempted'], 0)
        for item in state['queue'].values():
            item['attempted_revision'] = exits.MATCH_REVISION-1
        _, rows, report = exits.source_run(source, [], state, '2026-12-05', time.monotonic()+100, factory, company)
        self.assertEqual(len(rows), 1); self.assertEqual(report['automatic_attempted'], 1)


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
