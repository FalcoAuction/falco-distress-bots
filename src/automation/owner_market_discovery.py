"""Named, seller-posted asset offers from reviewed public market bulletins.

Current seller publication is evidence of an offer, not ownership verification,
distress, deliverability or willingness to auction. Never reads private addresses.
"""
import hashlib
import re
import time
from collections import Counter
from datetime import date
from urllib.parse import parse_qs, urljoin, urlsplit

from bs4 import BeautifulSoup

try:
    from . import asset_discovery as shared, owner_discovery as owner
except ImportError:
    import asset_discovery as shared
    import owner_discovery as owner

GRID = 'ContentPlaceHolder1_gvSearchclassifiedList'
PREFIX = 'ctl00$ContentPlaceHolder1$'
MONEY = re.compile(r'\$\s*([\d,]+(?:\.\d+)?)\s*([kKmM]?)(?!\w)')
BUYER = re.compile(r'\b(?:wanted|want to buy|looking for|looking to buy|seeking|will buy|we buy)\b', re.I)
ASSIGNED = re.compile(r'\b(?:auction|sold|leased|under contract|sale pending)\b', re.I)
PRIVATE = re.compile(r'[^.!?]*(?:\bhealth\b|\billness\b|\bcancer\b|\bdisabled\b|\bdivorc\w*\b)[^.!?]*[.!?]?', re.I)


def clean(value):
    return ' '.join(value.split())


def search_form(html, category, page):
    soup = BeautifulSoup(html, 'html.parser')
    if not soup.select_one('#' + GRID) or not soup.select_one('input[name="__VIEWSTATE"]'):
        raise ValueError('Public search form changed')
    fields = {n['name']: n.get('value', '') for n in soup.select('input[type="hidden"][name]')}
    fields.update({PREFIX + 'ddlCategory': str(category), PREFIX + 'ddlCounty': '0',
                   PREFIX + 'ddlState': '0', PREFIX + 'txtbxContactLN': ''})
    if page == 1:
        fields[PREFIX + 'btnSubmit'] = 'Search'
    else:
        fields.update(__EVENTTARGET=PREFIX + 'gvSearchclassifiedList', __EVENTARGUMENT='Page$' + str(page))
    return fields


def post_search(client, url, fields):
    """Submit only the public read-only search/pagination form, respecting access gates."""
    if not client.allowed_host(url) or not client.robots or not client.robots.can_fetch(shared.USER_AGENT, url):
        raise shared.SourceUnavailable('Search path is not permitted')
    delay = max(.75, client.robots.crawl_delay(shared.USER_AGENT) or 0)
    time.sleep(max(0, client.last_request + delay - time.monotonic()))
    if time.monotonic() >= client.deadline:
        raise shared.SourceUnavailable('Search time budget reached')
    client.last_request = time.monotonic()
    with client.session.post(url, data=fields, timeout=25, allow_redirects=False, stream=True) as response:
        if response.status_code != 200:
            raise shared.SourceUnavailable('Public search HTTP ' + str(response.status_code))
        chunks = []; size = 0
        for chunk in response.iter_content(65536):
            size += len(chunk)
            if size > 4 * 1024 * 1024:
                raise shared.SourceUnavailable('Search response too large')
            chunks.append(chunk)
        return b''.join(chunks).decode('utf-8')


def index_rows(html, source, category):
    soup = BeautifulSoup(html, 'html.parser'); table = soup.select_one('#' + GRID)
    if table is None:
        raise ValueError('Market search table missing')
    headings = [clean(t.get_text(' ', strip=True)) for t in table.select('th')]
    if headings != ['Category', 'Contact', 'County', 'Email', 'Phone', 'Description', '']:
        raise ValueError('Market search columns changed')
    records = []
    for tr in table.find_all('tr', recursive=False):
        cells = tr.find_all('td', recursive=False)
        if len(cells) != 7:
            continue
        values = [clean(c.get_text(' ', strip=True)) for c in cells]
        link = cells[-1].select_one('a[href]')
        if not link or values[0] != category:
            raise ValueError('Market category or detail link changed')
        url = urljoin(source['home'], link['href'])
        parsed = urlsplit(url)
        if (parsed.hostname != urlsplit(source['home']).hostname or
                parsed.path != '/Executive/Classifieds/ClassifiedDetails.aspx' or
                not re.fullmatch(r'\d+', parse_qs(parsed.query).get('ContactID', [''])[0])):
            raise ValueError('Unexpected market detail identity')
        records.append(dict(zip(('category', 'name', 'county', 'email', 'phone', 'description'), values[:6]), url=url))
    return records, {int(m[1]) for a in table.select('a[href]') if (m := re.search(r"'Page\$(\d+)'", a['href']))}


def discover(client):
    source = client.source; records = {}; pages_read = 0
    for category_id, category in source['categories'].items():
        html = client.request(source['home'])
        for page in range(1, source.get('max_pages_per_category', 12) + 1):
            html = post_search(client, source['home'], search_form(html, category_id, page))
            rows, page_numbers = index_rows(html, source, category); pages_read += 1
            for row in rows:
                if row['url'] in records and records[row['url']] != row:
                    raise ValueError('Market listing appeared with conflicting identity')
                records[row['url']] = row
            if page + 1 not in page_numbers:
                break
        else:
            raise shared.SourceUnavailable('Market pagination limit needs review')
    return list(records.values()), pages_read


def offer(record, source):
    text = PRIVATE.sub('', record['description'])
    if BUYER.search(text):
        return None, 'wanted_or_service'
    if ASSIGNED.search(text):
        return None, 'sold_or_already_assigned'
    # Ignore historical purchase cost, financing payments and rental/service rates.
    if re.search(r'\b(?:rent|lease|per month|monthly|/month|/hr|per hour|dealer|broker|realtor)\b', text, re.I):
        return None, 'rental_service_or_intermediary'
    amounts = []
    for m in MONEY.finditer(text):
        context = text[max(0, m.start()-65):m.start()]
        if re.search(r'\b(?:paid|purchased|bought|originally|original cost)\b[^.;]*$', context, re.I):
            continue
        value = float(m[1].replace(',', '')) * {'': 1, 'k': 1000, 'm': 1000000}[m[2].lower()]
        amounts.append(value)
    if not amounts:
        return None, 'no_published_asking_price'
    signals = []
    if re.search(r'\bmust sell\b|\bliquidat\w*\b|\bretir(?:ing|ement)\b|\bclosing (?:shop|business)\b', text, re.I):
        signals.append('Seller explicitly advertises urgency or an exit')
    if re.search(r'\breduced\b|\bprice (?:drop|cut)\b', text, re.I):
        signals.append('Seller advertises a reduction; prior price unverified')
    price = str(int(amounts[0])) if len(amounts) == 1 else ''
    detail = 'Asking amounts are seller claims, not valuations.'
    if record['category'] == 'Farms for Sale':
        floor = source['min_farm_asking']
        size = re.search(r'\b(\d+(?:\.\d+)?)\s*\+?\s*(?:(?:beautiful|fenced|wooded|cleared)[, ]+){0,3}(?:acres|ac\.?)(?=\s|,|\.)', text, re.I)
        if not size:
            return None, 'farm_identity_needs_review'
        if re.search(r'/\s*(?:acre|ac\b)|per acre', text, re.I):
            if len(amounts) != 1:
                return None, 'ambiguous_unit_prices'
            indication = float(size[1]) * amounts[0]; price = ''
            detail += f' Advertised {size[1]} acres x ${amounts[0]:,.0f}/acre implies ${indication:,.0f}; exact acreage and total unverified.'
        else:
            indication = max(amounts)
        asset_class = 'real_estate'
    else:
        floor = source['min_equipment_asking']; indication = max(amounts); asset_class = 'equipment'
    if indication < floor:
        return None, 'below_value_floor'
    if len(amounts) > 1:
        detail += ' Multiple individually priced assets/ranges; no total or sum inferred. Advertised amounts: ' + ', '.join('${:,.0f}'.format(v) for v in amounts) + '.'
    # Never publish the seller's personal health/family explanation or street address.
    title = clean(re.split(r';|!|(?<!\bac)\.(?=\s+[A-Z]|$)', text, maxsplit=1)[0])[:150]
    return {'title': title, 'price': price, 'asset_class': asset_class, 'signals': signals,
            'qualification': detail, 'public_asking_indication': indication}, ''


def detail_record(html, expected):
    soup = BeautifulSoup(html, 'html.parser')
    def field(suffix):
        node = soup.find(id='ContentPlaceHolder1_lblView' + suffix)
        if node is None:
            raise ValueError('Market detail schema changed')
        return clean(node.get_text(' ', strip=True))
    record = dict(expected)
    record.update(name=clean(field('ContactFN') + ' ' + field('ContactLN')),
                  email=owner.email(field('ContactEmailAddress')), phone=owner.phone(field('ContactTelephoneNumber')),
                  category=field('Category'), city=field('City'), state=field('State'))
    description = soup.select_one('textarea')
    if description is None:
        raise ValueError('Market offer description missing')
    record['description'] = clean(description.get_text(' ', strip=True))
    for k in ('name', 'category', 'description'):
        if clean(record[k]).casefold() != clean(expected[k]).casefold():
            raise ValueError('Search and detail identity conflict')
    if record['phone'] != owner.phone(expected['phone']) or record['email'] != owner.email(expected['email']):
        raise ValueError('Search and detail contacts conflict')
    if not record['phone'] or len(record['name'].split()) < 2 or record['state'] not in shared.STATES:
        raise ValueError('Named seller, phone or supported state missing')
    return record


def collect(source, previous, today, deadline, client_factory=shared.PublicClient):
    client = client_factory(source); client.deadline = deadline
    histories = dict(previous.get('listings', {})); rows = []; held = Counter(); errors = []; pending = 0
    report = {'source': source['id'], 'read': 0, 'discovered': 0, 'index_pages': 0}
    try:
        client.open(today)
        records, pages = discover(client); report.update(discovered=len(records), index_pages=pages)
        active = {r['url'] for r in records}
        for url, history in histories.items():
            if url not in active:
                history['status'] = 'not_in_current_index'
        records.sort(key=lambda r: (histories.get(r['url'], {}).get('last_seen', ''), r['url']))
        for record in records:
            selected, reason = offer(record, source)
            if reason:
                held[reason] += 1
                continue
            if time.monotonic() >= deadline - 15:
                pending += 1; continue
            try:
                html = client.request(record['url']); record = detail_record(html, record)
                selected, reason = offer(record, source)
                if reason:
                    held[reason] += 1; continue
                old = histories.get(record['url'], {}); first = old.get('first_seen', today)
                if old and (old['name'].casefold() != record['name'].casefold() or old['phone'] != record['phone']):
                    raise ValueError('Listing identity reused; manual review required')
                row = dict.fromkeys(shared.HEADERS, '')
                row.update(date_seen=today, first_seen_date=first, asset_class=selected['asset_class'],
                           make_model=selected['title'], post_url=record['url'], days_basis='first_seen',
                           days_on_market=str((date.fromisoformat(today)-date.fromisoformat(first)).days),
                           source_site='FALCO seller offers: ' + source['name'], seller_type='owner',
                           seller_name=record['name'], seller_email=record['email'], seller_phone=record['phone'],
                           location_state=shared.STATES[record['state']], price=selected['price'],
                           out_of_region='no' if record['state']=='Tennessee' else 'yes', score='4',
                           contact_source=record['url'] + '; named advertiser phone/email match search and detail pages; observed ' + today,
                           notes=selected['qualification'] + ' Advertiser contact location: ' + record['city'] + ', ' + record['state'] +
                           '; actual asset location requires confirmation. Seller-posted offer; owner role is self-reported, title and authority unverified. '
                           'Availability, liens, representation, willingness to auction and applicable geographic routing require confirmation. '
                           'Currently published ad; original listing date unknown. No outreach authorized.')
                signals = list(selected['signals'])
                if old.get('price') and row['price'] and float(old['price']) > float(row['price']):
                    row['previous_price'] = old['price']; signals.append('Observed asking-price reduction')
                elif old.get('last_seen') == today:
                    row['previous_price'] = old.get('previous_price', '')
                if int(row['days_on_market']) >= 90:
                    signals.append('Observed for at least 90 days; original listing date unverified')
                row['signals'] = '; '.join(signals or ['Seller has published a specific asset offer with a named contact'])
                row['score'] = str(min(8, 4 + len(signals)))
                histories[record['url']] = {k: row[k] for k in ('price','previous_price')}
                histories[record['url']].update(first_seen=first, last_seen=today, name=record['name'], phone=record['phone'],
                                               status='published_seller_offer', page_sha256=hashlib.sha256(html.encode()).hexdigest())
                rows.append(row); report['read'] += 1
            except (ValueError, shared.SourceUnavailable, shared.requests.RequestException) as exc:
                errors.append({'url': record['url'], 'reason': str(exc)[:160]})
    except (ValueError, shared.SourceUnavailable, shared.requests.RequestException) as exc:
        errors.append({'reason': str(exc)[:160]})
    finally:
        client.session.close()
    report.update(exported=len(rows), held=dict(held), errors=len(errors), remaining_for_today=pending,
                  status='partial' if errors or pending else 'ok')
    return {'listings': histories, 'errors': errors}, rows, report
