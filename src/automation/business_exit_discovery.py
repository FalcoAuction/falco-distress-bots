"""Reviewed public exit reports, with separate event and owner-contact evidence."""
import hashlib
import ipaddress
import json
import re
import socket
import time
import unicodedata
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from email.utils import parsedate_to_datetime
from urllib.parse import urljoin, urlsplit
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
AUTO_STOP = re.compile(STOP.pattern + r'|\b(?:temporar\w*|relocat\w*|new owner|under new ownership|reopen\w*|continue\w* catering)\b|\b(?:death|passing) of.{0,50}\bowner\b|\bowner.{0,50}\b(?:died|passed away)\b', re.I)
OWNER = re.compile(r'\b(?:[Oo]wner|[Cc]o-owner|[Oo]wned by)\s+([A-Z][a-z\x27\u2019-]+(?:\s+[A-Z][a-z\x27\u2019-]+){1,2})\b')
OWNER_AFTER = re.compile(r'\b([A-Z][a-z\x27\u2019-]+(?:\s+[A-Z][a-z\x27\u2019-]+){1,2}),\s+(?:the )?(?:co-)?owner\b')
MATCH_REVISION = 2
PHONE = re.compile(r'(?<!\d)(?:\+?1[ .-]?)?\(?\d{3}\)?[ .-]+\d{3}[ .-]\d{4}(?!\d)')
BLOCKED_HOSTS = ('facebook.com', 'instagram.com', 'linkedin.com', 'yelp.com', 'google.com', 'youtube.com', 'x.com', 'twitter.com')
STREET = re.compile(r'(?<![\w-])\d{1,6}\s+(?:(?:North|South|East|West|N|S|E|W)\.?\s+)?(?!\d+\b)[\w\x27\u2019-]+(?:\s+(?!\d+\b)[\w\x27\u2019-]+){0,3}\s+(?:Street|St|Road|Rd|Avenue|Ave|Boulevard|Blvd|Drive|Dr|Lane|Ln|Highway|Hwy)\b', re.I)


class AutomaticClient(shared.PublicClient):
    """Unseen company links have no credentials and may only resolve publicly.

    The inherited access gate checks robots and refuses new terms links. Setting
    reviewed_on here records this automated access check, not a human approval.
    Every redirect is checked again; no private, literal-IP or non-HTTPS targets.
    """
    def __init__(self, source):
        super().__init__(source)
        self.session.trust_env = False

    def allowed_host(self, url):
        try:
            if not super().allowed_host(url):
                return False
            host = urlsplit(url).hostname
            if '.' not in host or any(host == h or host.endswith('.'+h) for h in BLOCKED_HOSTS):
                return False
            try:
                ipaddress.ip_address(host)
                return False
            except ValueError:
                pass
            addresses = socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)
            return bool(addresses) and all(ipaddress.ip_address(a[4][0]).is_global for a in addresses)
        except (ValueError, OSError):
            return False


def normalized(value):
    if not isinstance(value, str):
        return ''
    value = ''.join(c for c in unicodedata.normalize('NFKD', value) if not unicodedata.combining(c))
    return re.sub(r'[^a-z0-9]+', ' ', value.casefold().replace('\u2019', "'")).strip()


def street_key(value):
    words = normalized(value).split()
    replacements = dict(north='n', south='s', east='e', west='w', street='st', road='rd',
                        avenue='ave', boulevard='blvd', drive='dr', lane='ln', highway='hwy')
    return ' '.join(replacements.get(w, w) for w in words)


def owner_names(text):
    return {m[1] for pattern in (OWNER, OWNER_AFTER) for m in pattern.finditer(text)
            if not re.search(r'\b(?:former|previous|late|deceased|ex)\W*$', text[max(0,m.start()-25):m.start()], re.I)}


def company_page(html):
    """Visible company contact data includes its footer, never scripts or forms."""
    soup = BeautifulSoup(html, 'html.parser')
    for node in soup(['script', 'style', 'noscript', 'form']):
        node.decompose()
    return soup, ' '.join(soup.get_text(' ', strip=True).split())


def company_addresses(pages, name):
    """Use published postal addresses, not a mandatory SEO schema convention."""
    found = {}; postal_codes = {}; structured = set()
    def add(street, city, state, postal='', from_schema=False):
        if street and city and re.fullmatch('[A-Z]{2}', state):
            key = (street_key(street), normalized(city), state)
            found[key] = (street_key(street), city, state)
            postal_codes.setdefault(key, set())
            if re.fullmatch(r'\d{5}(?:-\d{4})?', postal):
                postal_codes[key].add(postal[:5])
            if from_schema:
                structured.add(key)
    for _, html, visible in pages:
        for node in schema_nodes(BeautifulSoup(html, 'html.parser')):
            if normalized(node.get('name', node.get('legalName', ''))) != normalized(name):
                continue
            address = node.get('address')
            if isinstance(address, dict):
                add(*(str(address.get(k, '')) for k in ('streetAddress','addressLocality','addressRegion','postalCode')), from_schema=True)
            elif isinstance(address, str):
                m = re.fullmatch(r'(.+?)\s*\n\s*([A-Za-z .\x27-]+),\s*([A-Z]{2})\s+(\d{5}(?:-\d{4})?)', address)
                if m:
                    add(m[1], m[2], m[3], m[4], from_schema=True)
        # A full street, city, state and ZIP must be contiguous. Never combine
        # the article's street with a publisher's location or a different page.
        pattern = '('+STREET.pattern+r')\.?[\s,]+([A-Z][A-Za-z .\x27-]{1,45}?),\s*([A-Z]{2})\s+(\d{5}(?:-\d{4})?)\b'
        for m in re.finditer(pattern, visible):
            add(m[1], m[2], m[3], m[4])
    # Postal-city aliases (e.g. a suburb versus its mailing city) are equivalent
    # only with the same full street, state AND ZIP on every observation.
    if (len(structured) == 1 and len({(k[0], k[2]) for k in found}) == 1 and
            all(postal_codes.values()) and len(set().union(*postal_codes.values())) == 1):
        return {found[next(iter(structured))]}
    return set(found.values())


def address_agreement(street, text, city, headline, corroborated_phone):
    published = {street_key(m[0]) for m in STREET.finditer(text)}
    if street in published:
        return 'full street address'
    # Newspapers sometimes omit only the street TYPE. Do not discard a
    # conflicting type, direction, number or extra street-name word.
    words = street.split(); base = ' '.join(words[:-1])
    if not corroborated_phone or len(words) < 3 or words[-1] not in ('rd','st','ave','blvd','dr','ln','hwy'):
        return ''
    if any(' '.join(p.split()[:-1]) == base for p in published):
        return ''
    directions = {'n':r'(?:N|North)\.?', 's':r'(?:S|South)\.?', 'e':r'(?:E|East)\.?', 'w':r'(?:W|West)\.?'}
    pattern = r'\b'+r'\s+'.join(directions.get(w, re.escape(w)) for w in words[:-1])+r'(?=\s*[,);]|\s*$)'
    place = re.search(r'\b(?:in|downtown)\s+'+re.escape(normalized(city))+r'\b', normalized(headline+' '+text))
    return 'abbreviated street plus independently matching city and business phone' if place and re.search(pattern, text, re.I) else ''


def published_routes(pages, host):
    phones = set(); emails = set()
    for _, html, text in pages:
        soup, _ = company_page(html)
        phones.update(owner.phone(m[0]) for m in PHONE.finditer(text))
        emails.update(owner.email(m[0]) for m in re.finditer(r'[\w.+-]+@[\w.-]+\.[A-Za-z]{2,}', text))
        for a in soup.select('a[href]'):
            href = a['href']
            if href.lower().startswith('tel:'):
                phones.add(owner.phone(href[4:]))
            elif href.lower().startswith('mailto:'):
                emails.add(owner.email(href[7:].split('?')[0]))
    return phones-{''}, {e for e in emails if e and e.split('@')[1] == host}


def schema_nodes(soup):
    def walk(value):
        if isinstance(value, dict):
            yield value
            for child in value.values():
                yield from walk(child)
        elif isinstance(value, list):
            for child in value:
                yield from walk(child)
    for node in soup.select('script[type="application/ld+json"]'):
        try:
            yield from walk(json.loads(node.get_text()))
        except (ValueError, RecursionError):
            continue


def published_date(soup):
    dates = set()
    for tag in soup.select('meta[property="article:published_time"],meta[name="date"]'):
        raw = tag.get('content', tag.get('datetime', ''))
        if re.match(r'^\d{4}-\d{2}-\d{2}', raw):
            dates.add(raw[:10])
    for node in schema_nodes(soup):
        if node.get('@type') in ('NewsArticle', 'Article', 'BlogPosting'):
            raw = str(node.get('datePublished', ''))
            if re.match(r'^\d{4}-\d{2}-\d{2}', raw):
                dates.add(raw[:10])
    if not dates:
        for tag in soup.select('time[itemprop="datePublished"][datetime],.entry-header time.published[datetime]'):
            dates.add(tag['datetime'][:10])
    if len(dates) != 1:
        raise ValueError('publication_date_missing_or_ambiguous')
    return date.fromisoformat(dates.pop())


def exit_date(body, published, today):
    months = 'Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec'.split()
    found = set()
    for paragraph in body.select('p'):
        text = paragraph.get_text(' ', strip=True)
        if not EXIT.search(text):
            continue
        for m in re.finditer(r'\b('+'|'.join(months)+r')[a-z]*\.?\s+(\d{1,2})(?:st|nd|rd|th)?(?:,?\s+(20\d{2}))?\b', text, re.I):
            month = [x.lower() for x in months].index(m[1][:3].lower())+1
            years = [int(m[3])] if m[3] else range(published.year-1, published.year+2)
            candidates = []
            for year in years:
                try:
                    value = date(year, month, int(m[2]))
                except ValueError:
                    continue
                if -45 <= (value-published).days <= 180:
                    candidates.append(value)
            if len(candidates) == 1:
                found.add(candidates[0])
    if len(found) != 1 or not -45 <= (next(iter(found))-date.fromisoformat(today)).days <= 180:
        raise ValueError('exit_date_missing_ambiguous_or_stale')
    return next(iter(found)).isoformat()


def automatic_row(source, item, html, today, deadline, company_factory=AutomaticClient):
    """Qualify an unseen business using article-linked first-party evidence only."""
    soup = BeautifulSoup(html, 'html.parser'); body = soup.select_one(source['body_selector']); title = soup.select_one('h1')
    if body is None or title is None:
        raise ValueError('article_layout_changed')
    headline = title.get_text(' ', strip=True); text = page_text(str(body), source['body_selector'])
    published = published_date(soup)
    max_age = 225 if item.get('status') == 'automatically_qualified' else 60
    if not 0 <= (date.fromisoformat(today)-published).days <= max_age:
        raise ValueError('article_not_current')
    if not EXIT.search(headline) or not BUSINESS.search(text) or AUTO_STOP.search(headline+' '+text):
        raise ValueError('exit_or_disposition_not_qualified')
    when = exit_date(body, published, today)
    # Business names must be article anchors in the headline or the lead exit
    # paragraph. Never derive a domain from a name or search-engine snippets.
    identities = {}
    lead_paragraphs = body.select('p')[:3]
    for a in body.select('a[href]'):
        name = a.get_text(' ', strip=True); link = urljoin(item['url'], a['href']); p = urlsplit(link)
        paragraph = a.find_parent('p')
        in_lead = paragraph in lead_paragraphs and paragraph is not None and EXIT.search(paragraph.get_text(' ', strip=True))
        if (3 <= len(name) <= 100 and (normalized(name) in normalized(headline) or in_lead) and
                len(normalized(name).split()) >= 2 and p.scheme == 'https' and p.hostname and
                p.hostname.removeprefix('www.') != urlsplit(source['home']).hostname.removeprefix('www.') and
                not p.username and not p.password and p.port in (None, 443) and
                not any(p.hostname == h or p.hostname.endswith('.'+h) for h in BLOCKED_HOSTS)):
            identities[(normalized(name), p.hostname.removeprefix('www.'))] = (name, link.split('#')[0])
    if len(identities) != 1:
        raise ValueError('official_business_link_missing_or_ambiguous')
    name, link = next(iter(identities.values()))
    names = owner_names(text)
    if len(names) != 1:
        raise ValueError('named_owner_missing_or_ambiguous')
    person_name = next(iter(names))
    profile = dict(home=link, status='enabled', reviewed_on=today,
                   access_basis='Automated public-host, robots and no-new-terms check; article-linked business identity.')
    client = company_factory(profile); client.deadline = min(deadline, time.monotonic()+40)
    try:
        client.open(today)
        home = client.request(link); home_soup = BeautifulSoup(home, 'html.parser')
        _, visible = company_page(home)
        brands = [t.get_text(' ', strip=True) for t in home_soup.select('title,h1')]
        nodes = list(schema_nodes(home_soup))
        brands += [str(n.get('name', n.get('legalName', ''))) for n in nodes if 'address' in n or n.get('@type')=='WebSite']
        if not any(normalized(name) in normalized(b) for b in brands):
            raise ValueError('company_identity_mismatch')
        pages = [(link, home, visible)]
        links = sorted(home_soup.select('a[href]'), key=lambda a: 0 if re.search('contact', a.get_text(' ', strip=True), re.I) else 1)
        for a in links:
            if len(pages) >= 4 or time.monotonic() >= client.deadline-5:
                break
            url = urljoin(link, a['href']).split('#')[0]
            if (url not in {p[0] for p in pages} and
                    re.fullmatch(r'(?:about(?: us)?|our (?:team|story|mission)|meet (?:the )?(?:team|owners?)|team|contact(?: us)?|visit(?: us)?)', a.get_text(' ', strip=True), re.I) and client.allowed_host(url)):
                page = client.request(url); pages.append((url, page, company_page(page)[1]))
        host = urlsplit(link).hostname.removeprefix('www.')
        phones, emails = published_routes(pages, host)
        article_phones = {owner.phone(m[0]) for m in PHONE.finditer(text)} - {''}
        if len(phones) != 1 or (article_phones and not phones <= article_phones):
            raise ValueError('phone_missing_ambiguous_or_conflicting')
        addresses = company_addresses(pages, name)
        if len(addresses) != 1:
            raise ValueError('business_address_missing_or_mismatched')
        street, city, state = next(iter(addresses))
        agreement = address_agreement(street, text, city, headline, phones == article_phones)
        if not agreement:
            raise ValueError('business_address_missing_or_mismatched')
        if state not in 'AL AK AZ AR CA CO CT DE DC FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE NV NH NJ NM NY NC ND OH OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY'.split():
            raise ValueError('business_state_not_supported')
        if normalized(city) not in normalized(text) or not any(normalized(city) in normalized(p[2]) for p in pages):
            raise ValueError('business_city_mismatch')
        attributed = [(url, text) for url, _, text in pages if person_name in owner_names(text)]
        scope = 'Published BUSINESS phone/inbox for the independently matched owner; not a personal direct line.'
        owner_url = attributed[0][0] if attributed else item['url']
        if not attributed:
            site_owners = set().union(*(owner_names(p[2]) for p in pages))
            former_pattern = (r'\b(?:former|previous|late|deceased)\s+owner\s+'+re.escape(person_name)+
                              '|'+re.escape(person_name)+r',\s*(?:the\s+)?(?:former|previous|late|deceased)\s+owner\b')
            former = any(re.search(former_pattern, p[2], re.I) for p in pages)
            bound_owner = any(person_name in owner_names(p.get_text(' ', strip=True)) and
                              normalized(name) in normalized(p.get_text(' ', strip=True)) for p in body.select('p'))
            # Some business sites omit biographies. A current report can name
            # the owner only when it binds them to THIS company, and its phone,
            # street and city independently agree with the company's own site.
            if site_owners or former or not bound_owner or phones != article_phones:
                raise ValueError('owner_not_confirmed_on_business_site_or_corroborated_report')
            scope = 'Owner named in current exit report; BUSINESS phone/inbox independently matched on company site. Not a personal direct line.'
        # Multiple inboxes do not invalidate an independently verified phone.
        email = next(iter(emails)) if len(emails)==1 else ''
        case = dict(source=source['id'], name=name, city=city, state=state, event_date=when,
                    exit_type='retirement' if re.search('retir', headline, re.I) else 'business closure',
                    reference=item['url'], contact={'asset_url': shared.canonical(link)},
                    equipment_basis='Equipment-bearing business category documented in exit report; inventory and availability unconfirmed',
                    qualification='Automatically matched article, business identity, '+agreement+', named owner and published business contact. '
                                  'Missing event year resolved only within the publication window. No valuation or auction assignment inferred.')
        contact_pages = '; '.join(p[0] for p in pages if next(iter(phones)) in published_routes([p], host)[0])
        person = dict(name=person_name, phone=next(iter(phones)), email=email, url=contact_pages or link, owner_url=owner_url,
                      scope=scope,
                      sha256=digest(''.join(p[1] for p in pages)))
        return row(case, person, item.get('first_seen', today), today, digest(text))
    finally:
        client.session.close()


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


def source_run(source, cases, old, today, deadline, client_factory, company_factory=AutomaticClient):
    client = client_factory(source); client.deadline = deadline
    queue = {k: dict(v) for k, v in old.get('queue', {}).items()}; rows = []; errors = []; pending = 0
    report = {'source': source['id'], 'feed_candidates': 0, 'read': 0,
              'automatic_attempted': 0, 'automatic_qualified': 0, 'automatic_retry': {}}
    try:
        client.open(today)
        if source.get('feed'):
            for item in feed_items(client.request(source['feed']), source, today):
                k = digest(item['url'])[:32]
                previous = queue.get(k, {})
                queue[k] = dict(previous, **item)
                queue[k].update(first_seen=previous.get('first_seen', today), status=previous.get('status', 'automatic_pending'))
                report['feed_candidates'] += 1
            # Public homepage links fill gaps between RSS windows. Article dates
            # are independently checked before any company contact is fetched.
            for a in BeautifulSoup(client.request(source['home']), 'html.parser').select('a[href]'):
                label = a.get_text(' ', strip=True); url = urljoin(source['home'], a['href']).split('#')[0]
                if EXIT.search(label) and BUSINESS.search(label) and client.allowed_host(url):
                    k = digest(url)[:32]
                    queue.setdefault(k, {'url': url, 'first_seen': today, 'status': 'automatic_pending'})['last_seen'] = today
        # Optional article backfill, not business/contact profiles. These URLs
        # pass the same automatic identity/date/contact checks as RSS arrivals.
        for url in source.get('discovery_urls', []):
            if client.allowed_host(url):
                queue.setdefault(digest(url)[:32], {'url': url, 'first_seen': today,
                                                  'last_seen': today, 'status': 'automatic_pending'})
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
        reviewed_urls = {c['reference'] for c in cases}
        candidates = sorted((q for q in queue.values() if q['url'] not in reviewed_urls),
                            key=lambda q: (q.get('attempted_on', ''), q.get('url', '')))
        for item in candidates:
            # Revalidate accepted rows daily; retry evidence failures on the next
            # day without an operator action. Overflow resumes on cron retries.
            if item.get('attempted_on') == today and item.get('attempted_revision') == MATCH_REVISION:
                continue
            if report['automatic_attempted'] >= 4 or time.monotonic() >= deadline-20:
                pending += 1; continue
            item.update(attempted_on=today, attempted_revision=MATCH_REVISION); report['automatic_attempted'] += 1
            try:
                html = client.request(item['url'])
                record = automatic_row(source, item, html, today, deadline, company_factory)
                rows.append(record); report['automatic_qualified'] += 1
                item.update(status='automatically_qualified', name=record['seller_company'],
                            evidence_sha256=digest(html), last_qualified_on=today)
                item.pop('retry_reason', None)
            except (shared.SourceUnavailable, ValueError, shared.requests.RequestException) as exc:
                reason = str(exc)[:140]
                item.update(status='automatic_retry', retry_reason=reason)
                report['automatic_retry'][reason] = report['automatic_retry'].get(reason, 0)+1
    except (shared.SourceUnavailable, ValueError, ElementTree.ParseError, shared.requests.RequestException) as exc:
        errors.append({'reason': str(exc)[:140]})
    finally:
        client.session.close()
    cutoff = (date.fromisoformat(today)-timedelta(days=180)).isoformat()
    queue = {k:v for k,v in queue.items() if v.get('last_seen', today) >= cutoff}
    state = {'queue': queue, 'errors': errors}
    report.update(exported=len(rows), errors=len(errors), remaining_for_today=pending, status='partial' if errors or pending else 'ok')
    return state, rows, report


def collect(config, previous, today, deadline, client_factory=shared.PublicClient, company_factory=AutomaticClient):
    states = {}; rows = []; reports = []
    sources = config.get('sources', [])
    # Independent hosts run concurrently. Each host's own client serializes its
    # requests and honors its crawl delay. No arbitrary external URLs are fetched.
    def run(source):
        return source_run(source, [c for c in config['cases'] if c['source']==source['id']],
                          previous.get(source['id'], {}), today, deadline, client_factory, company_factory)
    with ThreadPoolExecutor(max_workers=3) as pool:
        for source, (state, exported, report) in zip(sources, pool.map(run, sources)):
            states[source['id']] = state; rows.extend(exported); reports.append(report)
    return states, rows, {'sources': reports, 'exported': len(rows), 'errors': sum(r['errors'] for r in reports),
                          'remaining_for_today': sum(r['remaining_for_today'] for r in reports)}
