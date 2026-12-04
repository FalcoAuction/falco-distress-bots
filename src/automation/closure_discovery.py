"""Closure signals joined to reviewed, first-party business contact pages."""
import calendar
import hashlib
import json
import re
from datetime import date, datetime, timedelta

from bs4 import BeautifulSoup

try:
    from . import asset_discovery as shared, owner_discovery as owner
except ImportError:
    import asset_discovery as shared
    import owner_discovery as owner


def name_key(value):
    return ' '.join(re.sub(r'\s*\(opened.*?\)', '', value, flags=re.I).casefold().split())


def date_bounds(value):
    """Keep month-only precision; never manufacture an exact closure day."""
    for pattern in ('%b %d, %Y', '%B %d, %Y'):
        try:
            day = datetime.strptime(value, pattern).date()
            return day, day
        except ValueError:
            pass
    for pattern in ('%b %Y', '%B %Y'):
        try:
            day = datetime.strptime(value, pattern).date()
            return day, day.replace(day=calendar.monthrange(day.year, day.month)[1])
        except ValueError:
            pass
    return None


def candidates(html, observed_on):
    soup = BeautifulSoup(html, 'html.parser')
    expected = ['Business', 'Type', 'Where', 'When', 'Status', 'Reported reason', 'Notes', 'Source']
    found = []; total = 0; matched_tables = 0
    today = date.fromisoformat(observed_on)
    for table in soup.select('table'):
        rows = table.select('tr')
        if not rows or [n.get_text(' ', strip=True) for n in rows[0].select('th')] != expected:
            continue
        matched_tables += 1
        for tr in rows[1:]:
            cells = tr.select('td')
            if len(cells) != 8:
                raise ValueError('Closure feed row shape changed')
            total += 1
            values = [n.get_text(' ', strip=True) for n in cells]
            bounds = date_bounds(values[3])
            # Ambiguous dates, reopened/transferred businesses and assigned auctions are held.
            if (values[4].casefold() not in ('announced closure', 'reported closed', 'closed') or not bounds
                    or bounds[1] < today - timedelta(days=60) or bounds[0] > today + timedelta(days=180)
                    or re.search(r'\breopen|\bacquired\b|\bsold to\b|\bauction\b', ' '.join(values[4:7]), re.I)):
                continue
            links = [a['href'] for a in cells[7].select('a[href]') if a['href'].startswith('https://')]
            if len(set(links)) != 1:
                continue
            found.append({'name': re.sub(r'\s*\(opened.*?\)', '', values[0], flags=re.I).strip(),
                          'type': values[1], 'area': values[2], 'when': values[3], 'status': values[4],
                          'reason': values[5], 'reference': links[0]})
    if not matched_tables or not total:
        raise ValueError('Closure feed tables no longer match')
    return found, total


def discover(client):
    records, total = candidates(client.request(client.source['indexes'][0]), client.observed_on)
    profiles = {name_key(p['name']): p for p in client.source['contact_profiles']}
    matches = {}; unmapped = 0
    for record in records:
        profile = profiles.get(name_key(record['name']))
        if not profile:
            unmapped += 1
            continue
        if profile['home'] in matches:
            raise ValueError('Multiple closure records match one reviewed business; review location identity')
        matches[profile['home']] = (profile, record)
    client.closure_matches = matches
    return sorted(matches), {'index_pages': 1, 'index_limit_reached': False, 'valid_empty': True,
                             'source_records': total, 'unmapped_candidates': unmapped,
                             'held': {'no_reviewed_direct_contact_source': unmapped} if unmapped else {}}


def fetch_listing(client, url):
    profile, record = client.closure_matches[url]
    contact_client = shared.PublicClient(profile)
    contact_client.deadline = client.deadline
    try:
        contact_client.open(client.observed_on)
        pages = {page: contact_client.request(page) for page in profile['pages']}
        return json.dumps({'pages': pages, 'record': record}, sort_keys=True)
    finally:
        contact_client.session.close()


def parse_listing(source, url, html, client=None):
    profile = next(p for p in source['contact_profiles'] if p['home'] == url)
    payload = json.loads(html)
    record = payload['record']; pages = payload['pages']
    if set(pages) != set(profile['pages']) or name_key(record['name']) != name_key(profile['name']):
        raise ValueError('Business identity or contact page mismatch')
    email_links = set(); phones = set(); texts = []
    for page in pages.values():
        soup = BeautifulSoup(page, 'html.parser')
        for n in soup(['script', 'style']):
            n.decompose()
        texts.append(soup.get_text(' ', strip=True))
        for link in soup.select('a[href]'):
            href = link['href']
            if href.lower().startswith('mailto:'):
                email_links.add(owner.email(href[7:].split('?')[0]))
            elif href.lower().startswith('tel:'):
                phones.add(owner.phone(href[4:]))
    text = ' '.join(texts)
    if not re.search(profile['identity_pattern'], text, re.I):
        raise ValueError('First-party business identity no longer matches')
    contact_email = profile.get('email', '')
    contact_phone = profile.get('phone', '')
    if (contact_email and contact_email not in email_links) or (contact_phone and contact_phone not in phones):
        raise ValueError('Reviewed business contact is no longer published; do not substitute another person')
    person = profile.get('owner_name', '')
    if person and not re.search(profile['owner_pattern'], text, re.I):
        raise ValueError('Named owner attribution no longer matches')
    row = dict.fromkeys(shared.HEADERS, '')
    row.update(asset_class='business_equipment', make_model=profile['name'] + ' - announced location closure',
               post_url=url, source_site='FALCO direct: Nashville business closures', days_basis='first_seen',
               seller_company=profile['name'], seller_type='owner', seller_name=person,
               seller_email=contact_email, seller_phone=contact_phone,
               location_city='Nashville', location_state='TN', out_of_region='no',
               contact_source='; '.join(pages) + ' (' + profile['contact_scope'] + '; public publication verified, deliverability and sale authority unverified)',
               notes='Closure source: ' + source['indexes'][0] + '; cited report: ' + record['reference'] +
                     '. Reported timing: ' + record['when'] + '; status: ' + record['status'] +
                     '; area: ' + record['area'] + '. ' + profile['qualification'] +
                     ' Closure is a research signal, not a confirmed asset sale or liquidation. Remaining equipment, ownership, liens, value and existing auction agreements require confirmation. No asset value inferred; no outreach authorized by collection.')
    return {'row': row, 'status': 'listed', 'tangible_assets': True,
            'signals': ['Published business-location closure announcement: ' + record['when']],
            'contact_candidates': {'emails': [contact_email] if contact_email else [], 'phones': [contact_phone] if contact_phone else []},
            'page_sha256': hashlib.sha256(html.encode()).hexdigest()}


hold_reason = owner.hold_reason
