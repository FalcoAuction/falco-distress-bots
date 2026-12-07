"""Executable adapter boundaries, evidence retention and retry behavior."""
import copy
import unittest
from datetime import date, timedelta
from types import SimpleNamespace
from unittest.mock import Mock, patch
from src.bots._held_research_http import ResearchHTTP, permitted, HAMILTON_COURT, TBA
from src.bots._held_research_readers import GapReaders, same_street, tba_rows
from src.bots._held_research_sources import SourceUnavailable
from src.bots.held_research_worker import Researcher
from src.bots._held_research import eligible

TODAY = date(2026, 12, 7)
def row():
    return {'id':'test', 'county':'Hamilton', 'bot_source':'hamilton_tax_delinquent',
        'property_address':'3358 Easton Ave', 'staging_status':'pending', 'raw_payload':
        {'parcel':'118H-F-029.01', 'pilot_review':{'lane':'land','route':'research_hold'}}}
def response(text='', status=200, headers=None):
    return SimpleNamespace(text=text, status_code=status, headers=headers or {})

class ReaderTests(unittest.TestCase):
    def test_allowlist_blocks_private_paid_images_and_auth(self):
        for url in ['http://tnbankers.org/TBA/Foreclosure/Home-Public.aspx',
                    'https://127.0.0.1/', 'https://user:pass@tnbankers.org/TBA/Foreclosure/Home-Public.aspx',
                    'https://search.register.shelby.tn.us/imgView.php',
                    'https://ecf.tnmb.uscourts.gov/doc1/123',
                    'https://www.memphisdailynews.com/Search/Details/ViewNotice.aspx',
                    'https://api.attomdata.com/propertyapi',
                    HAMILTON_COURT+'?redirect=https://example.org']:
            self.assertFalse(permitted(url), url)
        self.assertTrue(permitted(HAMILTON_COURT, 'POST'))
        self.assertTrue(permitted('https://ecf.tnmb.uscourts.gov/cgi-bin/rss_outside.pl'))

    def test_robots_refusal_and_host_cooldown(self):
        http=ResearchHTTP(sleep=lambda _:None)
        from requests import Response
        res=Response(); res.status_code=200; res._content=b'User-agent: *\nDisallow: /'
        with patch.object(http, '_read', return_value=res) as read:
            for expected in ['robots_disallowed','host_cooldown']:
                with self.assertRaisesRegex(SourceUnavailable, expected): http.fetch(TBA)
            self.assertEqual(read.call_count, 1)

    def test_redirect_to_login_never_followed(self):
        http=ResearchHTTP(sleep=lambda _:None)
        from requests import Response
        robots=Response(); robots.status_code=404; robots._content=b''
        redirect=Response(); redirect.status_code=302; redirect._content=b''; redirect.headers['Location']='/login'
        with patch.object(http, '_read', side_effect=[robots,redirect]) as read:
            with self.assertRaisesRegex(SourceUnavailable,'http_302'): http.fetch(TBA)
            self.assertEqual(read.call_count,2)

    def test_exact_street_requires_unit_direction_and_suffix(self):
        self.assertTrue(same_street('100 Henry Drive, Burns, TN', '100 Henry Dr'))
        for other in ['100 Henry Ct','100 N Henry Dr','100 Henry Dr Unit 2','101 Henry Dr']:
            self.assertFalse(same_street('100 Henry Dr', other))

    def test_empty_or_changed_index_is_not_withdrawal(self):
        with self.assertRaises(SourceUnavailable): tba_rows('<html>maintenance</html>')
        reader=GapReaders(TODAY, Mock(receipts=[]));reader.index=[]
        result,patches=reader.foreclosure_publication(row())
        self.assertEqual(result['status'],'no_unique_match');self.assertEqual(patches,{})

    def test_duplicate_publication_does_not_pick_first(self):
        reader=GapReaders(TODAY, Mock(receipts=[]))
        reader.index=[{'county':'Hamilton','address':'3358 Easton Ave'}]*2
        result,_=reader.foreclosure_publication(row())
        self.assertEqual(result['status'],'no_unique_match');reader.http.fetch.assert_not_called()

    def test_court_requires_exact_parcel_not_partial(self):
        for grid,expected in [('118H F 029.01','matched_court_tax_record'),('118H F 029.010','parcel_not_confirmed')]:
            http=Mock(receipts=[])
            http.fetch.side_effect=[response(),response(),response('<span id="ctl00_MainContent_lblStateGrid">'+grid+'</span>No Delinquent Tax Bills found.')]
            result,_=GapReaders(TODAY,http).hamilton_court_tax(row())
            self.assertEqual(result['status'],expected)
            if expected.startswith('matched'): self.assertTrue(result['record']['no_delinquent_court_bills'])

    def test_failed_read_saved_and_not_repeated_until_due(self):
        r=row(); reader=GapReaders(TODAY,Mock(receipts=[]))
        with patch.object(reader,'hamilton_court_tax',side_effect=SourceUnavailable('http_403')) as fetch:
            checks,patches=reader.run(r)
            r['raw_payload'].update(patches)
            repeated,patches=reader.run(r)
            self.assertEqual(fetch.call_count,1);self.assertEqual(patches,{})
            self.assertTrue(repeated[0]['reused'])
            self.assertEqual(checks[0]['next_check'],'2027-01-06')

    def test_success_evidence_saved_and_rechecked_when_due(self):
        r=row(); reader=GapReaders(TODAY,Mock(receipts=[]))
        with patch.object(reader,'hamilton_court_tax',return_value=({'status':'matched_court_tax_record','record':{'parcel':'118H F 029.01'}},{})) as fetch:
            checks,patches=reader.run(r);r['raw_payload'].update(patches)
            reader.run(r);self.assertEqual(fetch.call_count,1)
            reader.today += timedelta(days=7);reader.run(r);self.assertEqual(fetch.call_count,2)

    def test_wake_changes_on_due_day(self):
        r=row();r['raw_payload']['free_research']={'hamilton_court_tax':{'next_check':'2026-12-08'}}
        researcher=object.__new__(Researcher);researcher.gap_readers=GapReaders(TODAY);researcher.today=TODAY
        before=researcher.wake_version(r);researcher.today+=timedelta(days=1)
        self.assertNotEqual(before,researcher.wake_version(r))

    def test_outside_tennessee_not_claimed(self):
        for source in ['fl_tax','co_foreclosure']:
            r=row();r['bot_source']=source;self.assertFalse(eligible(r))

    def test_register_conflicting_prior_parcel_never_fetched(self):
        r=row();r['county']='Shelby';r['raw_payload']['shelby_chain']={'parcel_id':'OTHER'}
        http=Mock(receipts=[]);reader=GapReaders(TODAY,http)
        result,patches=reader.shelby_register(r)
        self.assertEqual(result['status'],'parcel_conflict');http.fetch.assert_not_called();self.assertEqual(patches,{})

    def test_publication_retains_facts_not_notice_content(self):
        http=Mock(receipts=[]);reader=GapReaders(TODAY,http)
        reader.index=[{'county':'Hamilton','address':'3358 Easton Ave','sale_date':'2026-12-04',
                       'continued_date':'2026-12-22','url':'https://tnbankers.org/Foreclosure/Foreclosure-Listing.aspx?submissionID=1'}]
        result,patches=reader.foreclosure_publication(row())
        self.assertEqual(result['record']['continued_date'],'2026-12-22')
        self.assertNotIn('excerpt',result);self.assertEqual(patches,{})
        http.fetch.assert_not_called()

    def test_county_legacy_handshake_keeps_certificate_verification(self):
        import ssl
        http=ResearchHTTP()
        adapter=http.session.get_adapter('https://apps2.shelbycountytrustee.com/Parcel')
        ctx=adapter.poolmanager.connection_pool_kw['ssl_context']
        self.assertEqual(ctx.verify_mode,ssl.CERT_REQUIRED)
        self.assertTrue(ctx.check_hostname)
        self.assertTrue(permitted('https://search.register.shelby.tn.us/index.php'))
        self.assertNotEqual(type(adapter),type(http.session.get_adapter('https://example.org/')))
