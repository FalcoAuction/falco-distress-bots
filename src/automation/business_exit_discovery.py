"""Reviewed public exit reports, with separate event and owner-contact evidence."""
import hashlib
import re
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from email.utils import parsedate_to_datetime
from urllib.parse import urlsplit
from xml.etree import ElementTree

from bs4 import BeautifulSoup

try:
    from . import asset_discovery as shared, owner_discovery as owner
except ImportError:
    import asset_discovery as shared
    import owner_discovery as owner

EXIT = re.compile(r'\bclos(?:e[sd]?|ing|ure)|\bretir(?:e[sd]?|ing|ement)|\bshut(?:s|ting)?\s*(?:down|doors)|\bfinal (?:meal|day)|\bliquidat', re.I)
BUSINESS = re.compile(r'\b(?:bakery|restaurant|deli|pub|cafe|brewery|shop|factory|manufactur\w*|printing|repair|fabricat\w*)\b', re.I)
STOP = re.compile(r'\b(?:auction scheduled|auction will|auctioneer|sold the business|business has been sold|will remain open|closure (?:cancelled|canceled)|no longer closing)\b', re.I)


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


def page_text(html, selector):
    soup = BeautifulSoup(html, 'html.parser'); node = soup.select_one(selector)
    if node is None:
        raise ValueError('Exit report layout changed')
    for tag in node(['script', 'style', 'nav', 'footer', 'form']):
        tag.decompose()
    return ' '.join(node.get_text(' ', strip=True).split())


def feed_items(xml, source, today):
    """RSS is discovery only. Never turn a headline or journalist email into a lead."""
    if '<!DOCTYPE' in xml.upper() or '<!ENTITY' in xml.upper():
        raise ValueError('Unsupported feed declarations')
    root = ElementTree.fromstring(xml)
    if root.tag != 'rss':
        raise ValueError('Expected public RSS feed')
    found = []
    for item in root.findall('./channel/item')[:100]:
        title = item.findtext('title') or ''; url = item.findtext('link') or ''
        published = item.findtext('pubDate') or ''
        if not EXIT.search(title) or not BUSINESS.search(title):
            continue
        try:
            when = parsedate_to_datetime(published).date()
        except (TypeError, ValueError):
            continue
        if not 0 <= (date.fromisoformat(today) - when).days <= 60:
            continue
        p = urlsplit(url)
        if p.scheme != 'https' or p.hostname != urlsplit(source['home']).hostname or p.username or p.password:
            continue
        found.append({'url': url, 'published_on': when.isoformat(), 'signal': 'retirement' if re.search('retir', title, re.I) else 'closure',
                      'status': 'identity_contact_equipment_review', 'last_seen': today})
    return found


def contact(case, today, deadline, client_factory):
    """Each reviewed attribution is checked again; no stored contact values are replayed."""
    profile = case['contact']; client = client_factory(profile); client.deadline = deadline
    try:
        client.open(today)
        html = client.request(profile['home']); text = page_text(html, profile.get('body_selector', 'body'))
        if not re.search(profile['identity_pattern'], text, re.I) or not re.search(profile['location_pattern'], text, re.I):
            raise ValueError('Contact business or location changed')
        owner_html = html if case['owner_url'] == profile['home'] else client.request(case['owner_url'])
        owner_text = page_text(owner_html, profile.get('owner_selector', 'body'))
        if not re.search(case['owner_pattern'], owner_text, re.I):
            raise ValueError('First-party owner attribution changed')
        phones = {owner.phone(v) for v in re.findall(r'(?<!\d)(?:\+?1[ .-]?)?\(?\d{3}\)?[ .-]+\d{3}[ .-]\d{4}(?!\d)', text)} - {''}
        # Read tel links too, including business sites that show punctuation unusually.
        soup = BeautifulSoup(html, 'html.parser')
        phones |= {owner.phone(a['href'][4:]) for a in soup.select('a[href]') if a['href'].lower().startswith('tel:')} - {''}
        emails = {owner.email(v) for v in re.findall(r'[\w.+-]+@[\w.-]+\.[A-Za-z]{2,}', text)} - {''}
        scope = 'Published BUSINESS phone/inbox; ask for ' + case['owner_name'] + '. Not a personal direct line.'
        if case.get('personal_email_pattern'):
            match = re.search(case['personal_email_pattern'], owner_text, re.I)
            emails = {owner.email(match['email'])} - {''} if match else set()
            if emails:
                scope = 'Named owner email published on owner biography; phone is the BUSINESS line.'
        if len(phones) != 1 or len(emails) > 1:
            raise ValueError('Contact routes missing or ambiguous')
        return {'name': case['owner_name'], 'phone': next(iter(phones)), 'email': next(iter(emails), ''),
                'scope': scope, 'url': profile['home'], 'owner_url': case['owner_url'],
                'sha256': digest(html + owner_html)}
    finally:
        client.session.close()


def row(case, person, first, today, report_hash):
    record = dict.fromkeys(shared.HEADERS, '')
    record.update(date_seen=today, first_seen_date=first, asset_class='business_equipment',
                  make_model=case['name'] + ' - ' + case['exit_type'] + ' equipment research',
                  post_url=case['contact']['asset_url'], source_site='FALCO business exits: ' + case['source'],
                  seller_name=person['name'], seller_company=case['name'], seller_type='owner',
                  seller_phone=person['phone'], seller_email=person['email'], location_city=case['city'],
                  location_state=case['state'], out_of_region='no' if case['state']=='TN' else 'yes',
                  days_basis='first_seen', days_on_market=str((date.fromisoformat(today)-date.fromisoformat(first)).days),
                  signals=case['exit_type'] + '; reported event ' + case['event_date'], score='5',
                  contact_source=person['url'] + '; ' + person['scope'] + ' Owner evidence: ' + person['owner_url'] +
                  '; observed ' + today + '; sha256:' + person['sha256'],
                  notes='Exit report: ' + case['reference'] + '; sha256:' + report_hash + '. ' +
                  'Asset evidence: ' + case['equipment_basis'] + '. ' + case['qualification'] +
                  ' Published contact evidence, not phone/email deliverability verification. Remaining equipment, value, liens, sale authority, '
                  'representation and willingness to auction require confirmation. No automatic outreach or auction routing.')
    return record


def source_run(source, cases, old, today, deadline, client_factory):
    client = client_factory(source); client.deadline = deadline
    queue = {k: dict(v) for k, v in old.get('queue', {}).items()}; rows = []; errors = []; pending = 0
    report = {'source': source['id'], 'feed_candidates': 0, 'read': 0}
    try:
        client.open(today)
        if source.get('feed'):
            for item in feed_items(client.request(source['feed']), source, today):
                k = digest(item['url'])[:32]
                queue[k] = dict(item, first_seen=queue.get(k, {}).get('first_seen', today))
                report['feed_candidates'] += 1
        for case in cases:
            k = digest(case['reference'])[:32]; first = queue.get(k, {}).get('first_seen', today)
            observation = {'url': case['reference'], 'name': case['name'], 'first_seen': first, 'last_seen': today,
                           'signal': case['exit_type'], 'event_date': case['event_date']}
            queue[k] = observation
            if not -45 <= (date.fromisoformat(case['event_date'])-date.fromisoformat(today)).days <= 180:
                observation['status'] = 'outside_exit_window'; continue
            if time.monotonic() >= deadline - 20:
                observation['status'] = 'time_budget_pending'; pending += 1; continue
            try:
                html = client.request(case['reference']); text = page_text(html, source['body_selector'])
                if not all(re.search(case[p], text, re.I) for p in ('identity_pattern', 'signal_pattern', 'date_pattern', 'asset_pattern')):
                    raise ValueError('Exit, date or business evidence changed')
                if STOP.search(text):
                    observation['status'] = 'disposition_or_continuity_review'; continue
                if case.get('reported_owner_pattern'):
                    if not re.search(case['reported_owner_pattern'], text, re.I):
                        raise ValueError('Reported owner attribution changed')
                    # Owner is reported in this article; the separate first-party
                    # page must independently match the business and its location.
                    reviewed = dict(case, owner_url=case['contact']['home'], owner_pattern=case['contact']['identity_pattern'])
                    person = contact(reviewed, today, deadline, client_factory)
                    person['owner_url'] = case['reference']
                    person['scope'] += ' Owner identity attributed to the exit report.'
                else:
                    person = contact(case, today, deadline, client_factory)
                observation.update(status='published_owner_route', evidence_sha256=digest(text), contact_sha256=person['sha256'])
                rows.append(row(case, person, first, today, digest(text))); report['read'] += 1
            except (shared.SourceUnavailable, ValueError, shared.requests.RequestException) as exc:
                observation['status'] = 'evidence_unavailable_or_changed'; errors.append({'case': case['name'], 'reason': str(exc)[:140]})
    except (shared.SourceUnavailable, ValueError, ElementTree.ParseError, shared.requests.RequestException) as exc:
        errors.append({'reason': str(exc)[:140]})
    finally:
        client.session.close()
    cutoff = (date.fromisoformat(today)-timedelta(days=180)).isoformat()
    queue = {k:v for k,v in queue.items() if v.get('last_seen', today) >= cutoff}
    state = {'queue': queue, 'errors': errors}
    report.update(exported=len(rows), errors=len(errors), remaining_for_today=pending, status='partial' if errors or pending else 'ok')
    return state, rows, report


def collect(config, previous, today, deadline, client_factory=shared.PublicClient):
    states = {}; rows = []; reports = []
    sources = config.get('sources', [])
    # Independent hosts run concurrently. Each host's own client serializes its
    # requests and honors its crawl delay. No arbitrary external URLs are fetched.
    def run(source):
        return source_run(source, [c for c in config['cases'] if c['source']==source['id']],
                          previous.get(source['id'], {}), today, deadline, client_factory)
    with ThreadPoolExecutor(max_workers=3) as pool:
        for source, (state, exported, report) in zip(sources, pool.map(run, sources)):
            states[source['id']] = state; rows.extend(exported); reports.append(report)
    return states, rows, {'sources': reports, 'exported': len(rows), 'errors': sum(r['errors'] for r in reports),
                          'remaining_for_today': sum(r['remaining_for_today'] for r in reports)}
