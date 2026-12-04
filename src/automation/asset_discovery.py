"""Bounded public-inventory collection with durable price history and source-attributed contacts.

python -m src.automation.asset_discovery --state-dir data/asset_discovery
CSV output uses the shared safe CRM importer; this collector never sends outreach.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import sqlite3
import subprocess
import sys
import time
from contextlib import closing
from datetime import date, datetime, timezone
from pathlib import Path
from urllib.parse import urljoin, urlsplit, urlunsplit
from urllib.robotparser import RobotFileParser
from xml.etree import ElementTree

import requests
from bs4 import BeautifulSoup

USER_AGENT = 'FALCO-research/1.0 (+falco.llc)'
HEADERS = 'date_seen first_seen_date asset_class year make_model identifier location_city location_state price previous_price days_on_market days_basis source_site post_url seller_name seller_type seller_company seller_phone seller_email contact_source registry_owner_name registry_owner_address signals score out_of_region draft_message notes'.split()
CONFIG = Path(__file__).with_name('asset_sources.json')
STATES = {'Tennessee': 'TN', 'Kentucky': 'KY', 'Texas': 'TX', 'Florida': 'FL', 'Georgia': 'GA', 'Alabama': 'AL', 'Mississippi': 'MS', 'North Carolina': 'NC', 'South Carolina': 'SC'}


class SourceUnavailable(RuntimeError):
    pass


def canonical(url):
    p = urlsplit(url)
    return urlunsplit(('https', (p.hostname or '').lower().removeprefix('www.'), p.path.rstrip('/') or '/', p.query, ''))


class PublicClient:
    def __init__(self, source):
        self.source = source
        self.host = urlsplit(source['home']).hostname.removeprefix('www.')
        self.session = requests.Session()
        self.session.headers['User-Agent'] = USER_AGENT
        self.last_request = 0.0
        self.robots = None
        self.cache = {}
        self.deadline = time.monotonic() + source.get('run_budget_seconds', float('inf'))

    def allowed_host(self, url):
        p = urlsplit(url)
        return p.scheme == 'https' and (p.hostname or '').removeprefix('www.') == self.host and not p.username and not p.password and p.port in (None, 443)

    def request(self, url, check_robots=True):
        if time.monotonic() >= self.deadline:
            raise SourceUnavailable('Collection time budget reached; retry remaining listings')
        if url in self.cache:
            return self.cache[url]
        for _ in range(4):
            if not self.allowed_host(url):
                raise SourceUnavailable('External redirect/link refused')
            if check_robots and (self.robots is None or not self.robots.can_fetch(USER_AGENT, url)):
                raise SourceUnavailable('robots.txt does not permit this path')
            delay = max(0.75, self.robots.crawl_delay(USER_AGENT) or 0) if self.robots else 0.75
            time.sleep(max(0, self.last_request + delay - time.monotonic()))
            if time.monotonic() >= self.deadline:
                raise SourceUnavailable('Collection time budget reached; retry remaining listings')
            self.last_request = time.monotonic()
            with self.session.get(url, timeout=25, allow_redirects=False, stream=True) as response:
                if response.is_redirect:
                    url = urljoin(url, response.headers['Location'])
                    continue
                if response.status_code == 404 and not check_robots:
                    return ''
                if response.status_code != 200:
                    raise SourceUnavailable(f'HTTP {response.status_code}; not read, not sold')
                chunks = []; size = 0
                for chunk in response.iter_content(65536):
                    size += len(chunk)
                    if size > 4 * 1024 * 1024:
                        raise SourceUnavailable('Page exceeds the collection size limit')
                    chunks.append(chunk)
                raw = b''.join(chunks)
                try:
                    text = raw.decode('utf-8')
                except UnicodeDecodeError:
                    # Some older dealer pages still publish Windows-1252 multiplication signs.
                    text = raw.decode('windows-1252')
                self.cache[url] = text
                return text
        raise SourceUnavailable('Too many redirects')

    def open(self, observed_on):
        if self.source.get('status') != 'enabled':
            raise SourceUnavailable(self.source.get('reason', 'Source not enabled'))
        age = (date.fromisoformat(observed_on) - date.fromisoformat(self.source['reviewed_on'])).days
        if age < 0 or age > 30:
            raise SourceUnavailable('Source access review needs renewal')
        robot_text = self.request(urljoin(self.source['home'], '/robots.txt'), False)
        self.robots = RobotFileParser(); self.robots.parse(robot_text.splitlines())
        home = BeautifulSoup(self.request(self.source['home']), 'html.parser')
        terms = self.source.get('terms_url')
        for a in home.select('a[href]'):
            if re.search(r'\bterms\b|conditions', a.get_text(' ', strip=True), re.I):
                discovered = urljoin(self.source['home'], a['href'])
                if self.allowed_host(discovered) and (not terms or canonical(discovered) != canonical(terms)):
                    raise SourceUnavailable('New terms link requires review')
        if terms:
            policy = policy_text(self.request(terms))
            if hashlib.sha256(policy.encode()).hexdigest() != self.source['terms_sha256']:
                raise SourceUnavailable('Published terms changed; review required')


def policy_text(html):
    soup = BeautifulSoup(html, 'html.parser')
    for element in soup(['script', 'style', 'header', 'footer', 'nav']):
        element.decompose()
    return ' '.join(soup.get_text(' ', strip=True).split())


def discover(client):
    source = client.source
    pending = list(source['indexes']); visited = set(); details = set()
    while pending and len(visited) < source.get('max_index_pages', 12):
        url = pending.pop(0)
        if url in visited:
            continue
        visited.add(url)
        html = client.request(url)
        if urlsplit(url).path.endswith('.xml'):
            tree = ElementTree.fromstring(html)
            links = [node.text for node in tree.findall('.//{*}url/{*}loc') if node.text]
        else:
            soup = BeautifulSoup(html, 'html.parser')
            links = [urljoin(url, a['href']) for a in soup.select('a[href]')]
            pending.extend(urljoin(url, a['href']) for a in soup.select('a.next[href],a[rel="next"][href]')
                           if client.allowed_host(urljoin(url, a['href'])))
        for link in links:
            if not client.allowed_host(link):
                continue
            if re.search(source['detail_pattern'], urlsplit(link).path):
                details.add(link.split('#')[0])
            elif source.get('category_pattern') and re.search(source['category_pattern'], urlsplit(link).path) and link not in visited:
                pending.append(link)
    return sorted(details), {'index_pages': len(visited), 'index_limit_reached': bool(pending)}


def amount(text):
    match = re.search(r'\$\s*([0-9][0-9,]*(?:\.[0-9]{2})?)', text)
    return str(int(float(match[1].replace(',', '')))) if match else ''


def contacts(soup):
    emails = set(); phones = set()
    for link in soup.select('a[href]'):
        href = link['href'].strip()
        if href.lower().startswith('mailto:'):
            value = href[7:].split('?')[0].strip().lower()
            if re.fullmatch(r'[^\s@,;]+@[^\s@,;]+\.[^\s@,;]+', value) and not value.endswith(('@example.com', '@example.org')):
                emails.add(value)
        elif href.lower().startswith('tel:'):
            value = re.sub(r'\D', '', href[4:])
            if len(value) == 11 and value[0] == '1':
                value = value[1:]
            if len(value) == 10:
                phones.add('+1' + value)
    return sorted(emails), sorted(phones)


def parse_listing(source, url, html):
    soup = BeautifulSoup(html, 'html.parser')
    title_node = soup.select_one(source['title_selector'])
    if not title_node:
        raise ValueError('Listing title selector no longer matches')
    title = title_node.get_text(' ', strip=True)
    price_node = soup.select_one(source['price_selector'])
    price = amount(price_node.get_text(' ', strip=True)) if price_node else ''
    emails, phones = contacts(soup)
    for node in soup(['script', 'style', 'header', 'footer', 'nav', 'form']):
        node.decompose()
    content = soup.select_one(source.get('content_selector', 'main')) or soup
    text = content.get_text(' ', strip=True)
    text = re.split(r'Similar Listings|Featured Used Equipment|Featured Boats', text, maxsplit=1)[0]
    person = ''; identifier = ''; location = ''; scope = 'published website contact, seller authority unverified'
    if source['id'] == 'stowers':
        fields = {}
        for tr in soup.select('table tr'):
            cells = tr.find_all(['th', 'td'])
            if len(cells) >= 2:
                fields[cells[0].get_text(' ', strip=True).rstrip(':').lower()] = cells[1].get_text(' ', strip=True)
        price = amount(fields.get('price', ''))
        identifier = fields.get('serial num', '')
        person = fields.get('contact', ''); location = fields.get('location', '')
        phone = re.sub(r'\D', '', fields.get('phone', ''))
        if len(phone) == 10:
            phones = ['+1' + phone]
        scope = 'listing contact table, seller authority unverified'
    elif source['id'] == 'hbg':
        node = soup.select_one('p.logo-clr.fw-500')
        location = node.get_text(' ', strip=True) if node else ''
        hin = re.search(r'\b(?:HIN|Hull ID)\s*:?\s*([A-Z0-9]{12})\b', text)
        identifier = hin[1] if hin else ''
    elif source['id'] == 'tj':
        match = re.search(r'Call or text\s+([A-Z][a-z]+)\b', text)
        person = match[1] if match else ''
        match = re.search(r'Located in\s+([A-Za-z ,]+?)(?:\s+Call|\.|$)', text, re.I)
        location = match[1] if match else ''
        numbers = set(re.findall(r'\bN[1-9][0-9]{0,4}[A-HJ-NP-Z]{0,2}\b', text))
        identifier = next(iter(numbers)) if len(numbers) == 1 else ''
    elif source['id'] == 'elite':
        node = soup.select_one('.property-address, address')
        location = node.get_text(' ', strip=True) if node else text[:650]
    state = ''
    city = ''
    match = re.search(r'([A-Za-z .-]+),\s*(TN|KY|FL|TX|GA|AL|MS|NC|SC)\b', location)
    if match:
        city, state = match[1].strip(), match[2]
    else:
        state = next((code for name, code in STATES.items() if re.search(r'\b' + name + r'\b', location)), '')
    # Dealer address is never substituted for the asset's location.
    if source['id'] == 'elite' and len(city) > 60:
        city = ''
    status = 'listed'
    if re.search(r'\bsold\b|sale pending|under contract', text[:650], re.I):
        status = 'inactive'
    if re.search(r'\blease\b', title, re.I):
        status = 'lease'
    if re.search(r'\b(?:up for auction|sealed bid auction|auction duration)\b', text, re.I):
        status = 'already_auction'
    signals = []
    for pattern, label in [(r'price reduc|reduced price|price drop', 'Source advertises a price reduction; prior amount unverified'),
                           (r'seller highly motivated|motivated seller|offers encouraged', 'Source states seller motivation'),
                           (r'mechanical problems|sold as a core|timed.out', 'Source reports mechanical/overhaul issues')]:
        if re.search(pattern, text, re.I):
            signals.append(label)
    year_match = re.match(r'((?:19|20)\d{2})\s+', title)
    row = dict.fromkeys(HEADERS, '')
    row.update(asset_class=source['asset_class'], year=year_match[1] if year_match else '',
               make_model=title[year_match.end():] if year_match else title, identifier=identifier,
               location_city=city, location_state=state, price=price, days_basis='first_seen',
               source_site='FALCO direct: ' + source['name'], post_url=url, seller_name=person,
               seller_type=source['seller_type'], seller_company=source['name'],
               seller_phone=phones[0] if len(phones) == 1 else '', seller_email=emails[0] if len(emails) == 1 else '',
               contact_source=url + ' (' + scope + ')', out_of_region=('no' if state in ('TN', 'KY') else 'yes') if state else 'unknown',
               notes='Independent FALCO collection. Asking price is not an appraisal. Current availability and sale authority require confirmation.')
    if source['id'] == 'elite' and 'houseboat' not in title.lower():
        row['asset_class'] = 'yacht'
    if source['id'] == 'hbg' and re.search('houseboat|sumerset|fantasy|thoroughbred', title, re.I):
        row['asset_class'] = 'houseboat'
    if len(emails) > 1 or len(phones) > 1:
        row['notes'] += ' Multiple published contacts: matching requires review.'
    return {'row': row, 'status': status, 'signals': signals, 'contact_candidates': {'emails': emails, 'phones': phones},
            'page_sha256': hashlib.sha256(html.encode()).hexdigest()}


def database(path):
    db = sqlite3.connect(path, timeout=30)
    db.execute('PRAGMA journal_mode=WAL')
    db.executescript('''CREATE TABLE IF NOT EXISTS listing_state(url TEXT PRIMARY KEY,first_seen TEXT,last_seen TEXT,last_price TEXT,snapshot_json TEXT);
      CREATE TABLE IF NOT EXISTS listing_snapshots(url TEXT,observed_on TEXT,page_sha256 TEXT,snapshot_json TEXT,PRIMARY KEY(url,observed_on,page_sha256));''')
    return db


def observe(db, parsed, observed_on):
    row = parsed['row']; key = canonical(row['post_url'])
    old = db.execute('SELECT first_seen,last_seen,last_price,snapshot_json FROM listing_state WHERE url=?', (key,)).fetchone()
    if old and observed_on < old[1]:
        raise ValueError('Observation predates latest state; refusing to regress history')
    first = old[0] if old else observed_on
    previous = old[2] if old and old[2] and row['price'] and old[2] != row['price'] else ''
    if old and old[1] == observed_on and old[2] == row['price']:
        previous = json.loads(old[3])['row']['previous_price']
    row.update(date_seen=observed_on, first_seen_date=first, previous_price=previous,
               days_on_market=str((date.fromisoformat(observed_on) - date.fromisoformat(first)).days))
    signals = list(parsed['signals'])
    if previous and row['price'] and float(previous) > float(row['price']) and (float(previous) - float(row['price'])) / float(previous) >= 0.005:
        signals.append(f'Observed price cut from ${int(float(previous)):,} to ${int(float(row["price"])):,}')
    if int(row['days_on_market']) >= 90:
        signals.append('Observed for at least 90 days; actual listing start unverified')
    row['signals'] = '; '.join(signals)
    row['contact_source'] += '; observed ' + observed_on
    row['score'] = str(min(10, 2 + 2 * len(signals) + int(bool(row['seller_phone'] or row['seller_email']))))
    payload = json.dumps(parsed, sort_keys=True)
    with db:
        db.execute('INSERT OR IGNORE INTO listing_snapshots VALUES(?,?,?,?)', (key, observed_on, parsed['page_sha256'], payload))
        if not old or observed_on >= old[1]:
            db.execute('INSERT INTO listing_state VALUES(?,?,?,?,?) ON CONFLICT(url) DO UPDATE SET last_seen=excluded.last_seen,last_price=excluded.last_price,snapshot_json=excluded.snapshot_json',
                       (key, first, observed_on, row['price'] or (old[2] if old else ''), payload))
    return row


def collect(source, state_dir, observed_on, min_price):
    report = {'source': source['id'], 'observed_on': observed_on, 'status': 'ok', 'discovered': 0, 'read': 0, 'exported': 0, 'errors': [], 'held': {}}
    client = PublicClient(source)
    rows = []
    adapter = None
    if source.get('adapter') == 'owner':
        try:
            from . import owner_discovery as adapter
        except ImportError:
            import owner_discovery as adapter
    elif source.get('adapter') == 'closure':
        try:
            from . import closure_discovery as adapter
        except ImportError:
            import closure_discovery as adapter
    client.observed_on = observed_on
    try:
        client.open(observed_on)
        urls, stats = adapter.discover(client) if adapter else discover(client)
        report.update(stats); report['discovered'] = len(urls)
        if not urls and not stats.get('valid_empty'):
            raise SourceUnavailable('No listing links found; source may have changed')
        with closing(database(state_dir / 'history.sqlite3')) as db:
            # Revisit unseen/oldest observations first so a cap does not starve later listings.
            seen = dict(db.execute('SELECT url,last_seen FROM listing_state'))
            urls.sort(key=lambda url: (seen.get(canonical(url), ''), url))
            report['detail_limit_reached'] = len(urls) > source['max_details']
            for url in urls[:source['max_details']]:
                try:
                    html = adapter.fetch_listing(client, url) if adapter and hasattr(adapter, 'fetch_listing') else client.request(url)
                    parsed = adapter.parse_listing(source, url, html, client) if adapter else parse_listing(source, url, html)
                    row = observe(db, parsed, observed_on); report['read'] += 1
                    reason = parsed['status'] if parsed['status'] != 'listed' else 'below_value_floor' if row['price'] and float(row['price']) < min_price else None
                    if not reason and adapter:
                        reason = adapter.hold_reason(parsed)
                    if reason:
                        report['held'][reason] = report['held'].get(reason, 0) + 1
                    else:
                        rows.append(row)
                except (SourceUnavailable, ValueError, requests.RequestException) as exc:
                    report['errors'].append({'url': url, 'reason': str(exc)[:180]})
            if report['errors']:
                report['status'] = 'partial'
            if adapter:
                latest = dict(db.execute('SELECT url,last_seen FROM listing_state'))
                report['remaining_for_today'] = sum(latest.get(canonical(url)) != observed_on for url in urls)
    except (SourceUnavailable, ValueError, requests.RequestException) as exc:
        report['status'] = 'unavailable'; report['errors'].append({'reason': str(exc)[:180]})
    finally:
        client.session.close()
    if rows:
        folder = state_dir / observed_on / source['id']; folder.mkdir(parents=True, exist_ok=True)
        path = folder / f'falco-direct-{source["id"]}-{observed_on}.csv'
        temp = path.with_suffix('.tmp')
        with temp.open('w', encoding='utf-8', newline='') as stream:
            writer = csv.DictWriter(stream, fieldnames=HEADERS); writer.writeheader(); writer.writerows(rows)
        temp.replace(path); report['csv'] = str(path.resolve()); report['exported'] = len(rows)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--state-dir', type=Path, default=Path('data/asset_discovery'))
    parser.add_argument('--config', type=Path, default=CONFIG)
    parser.add_argument('--observed-on', default=datetime.now(timezone.utc).date().isoformat())
    parser.add_argument('--min-price', type=int, default=100000)
    parser.add_argument('--source', action='append')
    parser.add_argument('--crm-importer', type=Path, help='Path to the existing protected import-muse.py')
    parser.add_argument('--crm-workdir', type=Path, help='Existing linked Supabase workdir')
    parser.add_argument('--apply', action='store_true', help='Commit source exports through the protected importer')
    args = parser.parse_args(); args.state_dir.mkdir(parents=True, exist_ok=True)
    if args.apply and not (args.crm_importer and args.crm_workdir):
        parser.error('--apply requires --crm-importer and --crm-workdir')
    sources = json.loads(args.config.read_text(encoding='utf-8'))['sources']
    reports = []
    for source in sources:
        if args.source and source['id'] not in args.source:
            continue
        report = collect(source, args.state_dir, args.observed_on, args.min_price)
        if report.get('csv') and args.crm_importer:
            receipt_path = Path(report['csv']).with_name('crm-receipt.json' if args.apply else 'crm-preview.json')
            command = [sys.executable, str(args.crm_importer), report['csv'], '--workdir', str(args.crm_workdir), '--output', str(receipt_path)]
            if args.apply:
                command.append('--apply')
            result = subprocess.run(command, capture_output=True, text=True, encoding='utf-8')
            if result.returncode:
                report['status'] = 'crm_import_failed'
                report['errors'].append({'reason': 'Safe CRM importer failed; source CSV retained for retry'})
            else:
                report['crm'] = json.loads(receipt_path.read_text(encoding='utf-8'))
        reports.append(report); print(json.dumps(report), flush=True)
        temporary = args.state_dir / 'last-run.tmp'
        temporary.write_text(json.dumps({'observed_on': args.observed_on, 'sources': reports}, indent=2), encoding='utf-8')
        temporary.replace(args.state_dir / 'last-run.json')
    if any(r['status'] in ('partial', 'unavailable', 'crm_import_failed') for r in reports
           if next(s for s in sources if s['id'] == r['source'])['status'] == 'enabled'):
        raise SystemExit(1)


if __name__ == '__main__':
    main()
