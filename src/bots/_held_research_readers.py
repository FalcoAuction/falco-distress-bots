"""Executable free research adapters. Evidence, never an outreach action."""
import copy
import re
from datetime import timedelta
from urllib.parse import urljoin

from bs4 import BeautifulSoup

from ._held_research import card_for, digest
from ._held_research_http import ResearchHTTP, TBA, HAMILTON_COURT
from ._held_research_sources import SourceUnavailable
from ._held_research_parcels import identity, parcel_key
from ._trustee_list_match import street_identity
from ._court_rss import parse_feed, case_key

VERSION = 2


def hidden(html):
    return {x['name']: x.get('value', '') for x in BeautifulSoup(html, 'html.parser').select('input[type=hidden][name]')}


def day(value):
    from datetime import datetime
    return datetime.strptime(value.strip(), '%m/%d/%Y').date().isoformat() if value.strip() else None


def tba_rows(html):
    page = BeautifulSoup(html, 'html.parser')
    out = []
    for a in page.select('a[href*="Foreclosure-Listing.aspx?submissionID="]'):
        tr = a.find_parent('tr')
        cells = tr.find_all('td', recursive=False) if tr else []
        if len(cells) < 8:
            raise SourceUnavailable('foreclosure_table_changed')
        text = [c.get_text(' ', strip=True) for c in cells]
        out.append({'sale_date': day(text[0]), 'continued_date': day(text[1]), 'city': text[2],
                    'address': text[3], 'zip': text[4], 'county': text[5], 'trustee': text[6],
                    'url': urljoin(TBA, a['href'])})
    if not out:
        raise SourceUnavailable('foreclosure_table_empty_or_changed')
    return out


def same_street(a, b):
    a, b = street_identity(str(a or '').split(',')[0]), street_identity(str(b or '').split(',')[0])
    return bool(a and b and a == b)


def exact_case(value):
    return case_key(value) or re.sub(r'\s+', '', str(value or '')).upper()


class GapReaders:
    def __init__(self, today, http=None):
        self.today = today
        self.http = http or ResearchHTTP()
        self.index = None

    @staticmethod
    def applicable(row):
        raw = row.get('raw_payload') or {}
        county, parcel = identity(row)
        lane = card_for(row).get('lane')
        readers = []
        if row.get('trustee_sale_date') and row.get('property_address'):
            readers.append('foreclosure_publication')
        if county == 'SHELBY' and parcel:
            readers += ['shelby_bill', 'shelby_register']
        if county == 'HAMILTON' and parcel:
            readers.append('hamilton_court_tax')
        if raw.get('court_id') in {'tnmb','tneb','tnwb','tnmd','tned','tnwd'} and (raw.get('case_number') or raw.get('docket_number')):
            readers.append('court_rss')
        if row.get('bot_source') == 'court_notices' and str(row.get('county') or '').lower() == 'shelby':
            readers.append('court_publications')
        return readers

    def run(self, row):
        raw = row.get('raw_payload') or {}
        prior = raw.get('free_research') or {}
        state, patches, checks = copy.deepcopy(prior), {}, []
        key = digest([identity(row), row.get('property_address'), row.get('owner_name_records'),
                      raw.get('case_number'), raw.get('docket_number'), VERSION])
        for name in self.applicable(row):
            old = prior.get(name) or {}
            if old.get('input_key') == key and old.get('next_check', '') > self.today.isoformat():
                checks.append({**old, 'reused': True})
                continue
            start = len(self.http.receipts)
            try:
                result, patch = getattr(self, name)(row)
                patches.update(patch)
                days = 1 if name in ('foreclosure_publication', 'court_rss', 'court_publications') or result.get('status') == 'pending' else 7
            except SourceUnavailable as exc:
                result, days = {'status': 'source_unavailable', 'reason': str(exc)}, 1
                if str(exc) in ('robots_disallowed','access_challenge','http_401','http_403','endpoint_not_permitted'):
                    days = 30
            except (ValueError, KeyError, TypeError) as exc:
                result, days = {'status': 'source_unavailable', 'reason': 'schema_' + type(exc).__name__}, 1
            result.update(source=name, input_key=key, checked_on=self.today.isoformat(),
                          next_check=(self.today + timedelta(days=days)).isoformat(),
                          receipts=self.http.receipts[start:])
            state[name] = result
            checks.append(result)
        if state != prior:
            patches['free_research'] = state
        return checks, patches

    def foreclosure_publication(self, row):
        if self.index is None:
            res = self.http.fetch(TBA)
            page = BeautifulSoup(res.text, 'html.parser')
            all_link = next((a for a in page.select('a[href]') if re.fullmatch(r'Show all \d+', a.get_text(strip=True))), None)
            if all_link:
                m = re.fullmatch(r"javascript:__doPostBack\('([^']+)',''\)", all_link['href'])
                if not m or not m[1].endswith('$ShowAll'):
                    raise SourceUnavailable('foreclosure_pager_changed')
                res = self.http.fetch(TBA, method='POST', data={**hidden(res.text), '__EVENTTARGET': m[1], '__EVENTARGUMENT': ''})
            self.index = tba_rows(res.text)
        county = str(row.get('county') or '').casefold().replace(' county','')
        matches = [r for r in self.index if r['county'].casefold() == county and same_street(r['address'], row.get('property_address'))]
        if len(matches) != 1:
            return {'status': 'no_unique_match', 'matches': matches,
                    'facts': ['event_outcome','listing_contract'], 'limitation': 'Absence is not withdrawal or proof of an available assignment.'}, {}
        hit = matches[0]
        # Site permits informational searching/downloading but restricts reuse
        # of notice content. Keep factual index observations and a citation only.
        # No notice text/PDF is copied into the CRM or used as authority proof.
        return {'status': 'matched_publication', 'facts': ['event_outcome'],
                'record': hit, 'source_url': hit['url'],
                'limitation': 'Address/county publication match only. Borrower, parcel, sale completion, payoff and authority remain unverified.'}, {}

    def shelby_bill(self, row):
        from ._shelby_trustee_value import lookup
        county, parcel = identity(row)
        scoped = {**row, 'pipeline_lead_key': row.get('pipeline_lead_key') or row['id'],
                  'raw_payload': {'extracted': {'parcel': parcel}}}
        result = lookup(self.http, scoped, as_of=self.today)
        if result.get('status') == 'source_unavailable':
            raise SourceUnavailable('county_bill_unavailable')
        return {'status': result.get('status'), 'facts': ['parcel_owner','value','tax_balance'], 'record': result}, {}

    def shelby_register(self, row):
        from .shelby_free_chain_bot import ShelbyFreeChainBot
        from ._shelby_register import BASE
        # Only exact parcel search; no historical borrower used as current owner.
        bot = ShelbyFreeChainBot(write=False, max_fetches=3)
        bot.fetch = self.http.fetch
        original = row.get('raw_payload') or {}
        raw = {k: copy.deepcopy(original[k]) for k in ('shelby_chain','lien_check') if k in original}
        raw['parcel_id'] = identity(row)[1]
        # Any persisted continuation must belong to this same exact tract.
        if raw.get('shelby_chain') and parcel_key(raw['shelby_chain'].get('parcel_id')) != raw['parcel_id']:
            return {'status': 'parcel_conflict', 'facts': ['recorded_debt']}, {}
        self.http.fetch(BASE + '/index.php')
        changed = bot.enrich({**row, 'raw_payload': raw})
        after = changed.get('raw_payload', raw)
        chain, lien = after.get('shelby_chain') or {}, after.get('lien_check') or {}
        patch = {k: after[k] for k in ('shelby_chain','lien_check') if k in after and after[k] != (row.get('raw_payload') or {}).get(k)}
        return {'status': chain.get('status', 'cached'), 'facts': ['recorded_debt','event_outcome','value'],
                'record': {'chain': chain, 'lien_check': lien},
                'limitation': 'Partial public index. Recorded principal and linked releases, not a payoff or title opinion.'}, patch

    def court_rss(self, row):
        raw = row['raw_payload']
        court = raw['court_id']
        wanted = exact_case(raw.get('case_number') or raw.get('docket_number'))
        url = f'https://ecf.{court}.uscourts.gov/cgi-bin/rss_outside.pl'
        r = self.http.fetch(url)
        if '<rss' not in r.text.lower() and '<rdf' not in r.text.lower():
            raise SourceUnavailable('court_feed_schema_changed')
        entries = [e for e in parse_feed(r.text) if exact_case(e.get('case_number')) == wanted]
        return {'status': 'entries_found' if entries else 'no_recent_entry', 'facts': ['event_outcome','signing_authority'],
                'source_url': url, 'entries': entries,
                'limitation': 'Recent public docket descriptions only. No PACER documents requested; an order title does not prove asset sale authority.'}, {}

    def court_publications(self, row):
        from ._court_notices import parse_court_rows
        raw = row['raw_payload']
        wanted = str(raw.get('case_number') or raw.get('docket') or (raw.get('court_notice') or {}).get('case_number') or '').strip()
        if not wanted:
            return {'status': 'case_identifier_required', 'facts': ['event_outcome','signing_authority']}, {}
        url = f'https://www.memphisdailynews.com/notices/{self.today.year}/{self.today.strftime("%b")}/{self.today.day}/'
        r = self.http.fetch(url)
        notices = parse_court_rows(r.text)
        matches = [n for n in notices if re.search(r'(?<![A-Z0-9])'+re.escape(wanted)+r'(?![A-Z0-9])', str(n), re.I)]
        return {'status': 'publication_found' if matches else 'no_current_publication',
                'facts': ['event_outcome','signing_authority','listing_contract'], 'source_url': url, 'records': matches,
                'limitation': 'Published notice, not a court order or proof of current authority.'}, {}

    def hamilton_court_tax(self, row):
        raw = row.get('raw_payload') or {}
        parcel = (card_for(row).get('asset') or {}).get('parcel') or raw.get('parcel')
        m = re.fullmatch(r'(\d{3}[A-Z]?)-([A-Z]?)-(\d{3}(?:\.\d+)?)', str(parcel or '').upper())
        if not m:
            return {'status': 'exact_court_parcel_format_required', 'facts': ['tax_balance','event_outcome']}, {}
        r = self.http.fetch(HAMILTON_COURT)
        r = self.http.fetch(HAMILTON_COURT, method='POST', data={**hidden(r.text), '__EVENTTARGET': 'ctl00$MainContent$tabMGP', '__EVENTARGUMENT': ''})
        r = self.http.fetch(HAMILTON_COURT, method='POST', data={**hidden(r.text),
            'ctl00$MainContent$txtMap': m[1], 'ctl00$MainContent$txtGroup': m[2],
            'ctl00$MainContent$txtParcel': m[3], 'ctl00$MainContent$cmdMGP_Search': 'Search'})
        url = HAMILTON_COURT
        if r.status_code == 302:
            url = urljoin(HAMILTON_COURT, r.headers['Location'])
            r = self.http.fetch(url)
        page = BeautifulSoup(r.text, 'html.parser')
        text = page.get_text(' ', strip=True)
        # Never attach another parcel's tax/case result, including stale session state.
        grid = page.select_one('#ctl00_MainContent_lblStateGrid')
        if grid is None or parcel_key(parcel) != parcel_key(grid.get_text(' ', strip=True)):
            return {'status': 'parcel_not_confirmed', 'facts': ['tax_balance','event_outcome'], 'source_url': url}, {}
        def label(key):
            found = page.select_one('#ctl00_MainContent_' + key)
            return found.get_text(' ', strip=True) if found else None
        return {'status': 'matched_court_tax_record', 'facts': ['tax_balance','event_outcome'],
                'source_url': url, 'parcel': parcel, 'excerpt': text[:20000],
                'record': {'parcel': grid.get_text(' ', strip=True), 'owner': label('lblNames'),
                           'address': label('lblPropAddress'),
                           'no_delinquent_court_bills': 'No Delinquent Tax Bills found.' in text},
                'limitation': 'Court tax record is distinct from the current-year Trustee bill; no mortgage balance inferred.'}, {}
