"""Direct business-sale discovery and owner-announcement watches. No outreach transport."""
import hashlib
import json
import re
from urllib.parse import unquote, urljoin, urlsplit
from xml.etree import ElementTree

from bs4 import BeautifulSoup

try:
    from . import asset_discovery as shared
except ImportError:
    import asset_discovery as shared


def discover(client):
    source = client.source
    if source['id'] == 'levys':
        return [source['home']], {'index_pages': 1, 'index_limit_reached': False}
    urls = set()
    for index in source['indexes']:
        html = client.request(index)
        if source['id'] == 'tworld':
            links = [n.text for n in ElementTree.fromstring(html).findall('.//{*}url/{*}loc') if n.text]
        else:
            soup = BeautifulSoup(html, 'html.parser')
            cards = soup.select('.property-card')
            if not cards:
                raise ValueError('Property index cards no longer match')
            links = []
            for card in cards:
                text = card.get_text(' ', strip=True)
                if re.search(r'\bClosed\b', text, re.I) or 'For Sale' not in text:
                    continue
                link = card.select_one('h2 a[href]')
                if link:
                    links.append(urljoin(index, link['href']))
        for link in links:
            if client.allowed_host(link) and re.search(source['detail_pattern'], urlsplit(link).path):
                urls.add(link.split('#')[0])
    return sorted(urls), {'index_pages': len(source['indexes']), 'index_limit_reached': False}


def structured(soup, key, expected_type):
    nodes = soup.select(f'script[data-hid="{key}"][type="application/ld+json"]')
    if len(nodes) != 1:
        raise ValueError('Listing structured-data selector no longer matches')
    value = json.loads(nodes[0].get_text())
    if not isinstance(value, dict) or value.get('@type') != expected_type:
        raise ValueError('Unexpected structured-data type')
    return value


def tworld_product(soup, url):
    if soup.select('script[data-hid="listing-product-json-ld"]'):
        return structured(soup, 'listing-product-json-ld', 'Product')
    # Price-withheld pages intentionally omit Product data. Preserve facts as a held
    # observation, without inventing an availability flag or substituting revenue for price.
    title = soup.select_one('h1')
    details = soup.find('h2', string='Listing Details')
    description = soup.select_one('.listing-description')
    if title is None or details is None or description is None:
        raise ValueError('Listing structured data and price-withheld markup missing')
    block = details.parent
    if not re.search(r'\bPrice:\s*--', block.get_text(' ', strip=True)):
        raise ValueError('Product data missing from a priced listing')
    breadcrumb = structured(soup, 'listing-post-breadcrumb-json-ld', 'BreadcrumbList')
    props = []
    for li in block.select('li'):
        label, separator, value = li.get_text(' ', strip=True).partition(':')
        if separator:
            props.append({'name':label.strip(), 'value':value.strip().lstrip('$')})
    return {'url':breadcrumb['itemListElement'][-1]['item'], 'name':title.get_text(' ', strip=True),
            'description':description.get_text(' ', strip=True), 'offers':{'price':'', 'priceCurrency':'USD'},
            'additionalProperty':props}


def phone(value):
    digits = re.sub(r'\D', '', str(value))
    if len(digits) == 11 and digits.startswith('1'):
        digits = digits[1:]
    return '+1' + digits if len(digits) == 10 else ''


def email(value):
    value = str(value).strip().lower().removeprefix('mailto:')
    return value if re.fullmatch(r'[^\s@,;]+@[^\s@,;]+\.[^\s@,;]+', value) else ''


def numeric(value):
    value = str(value).replace(',', '').strip()
    if not value:
        return ''
    if not re.fullmatch(r'\d+(?:\.\d{1,2})?', value):
        raise ValueError('Invalid published amount')
    return str(int(float(value)))


def motivations(text):
    patterns = [
        (r'\basset sale\b|\bliquidat(?:ion|ing)\b', 'Source advertises an asset sale/liquidation; auctionable asset value unverified'),
        (r'\bretir(?:ing|ement)\b', 'Source states retirement as a sale reason'),
        (r'\bprice reduc|\breduced price|\bprice drop', 'Source advertises a price reduction; prior amount unverified'),
        (r'\b(?:seller|owner)\s+(?:is\s+)?(?:highly\s+)?motivated\b', 'Source states seller motivation'),
        (r'\b(?:business|restaurant) (?:is )?no longer operating\b|\bclosed (?:business|restaurant)\b', 'Source reports business closure; listing may still be active'),
    ]
    return [label for pattern, label in patterns if re.search(pattern, text, re.I)]


def parse_listing(source, url, html, client=None):
    soup = BeautifulSoup(html, 'html.parser')
    row = dict.fromkeys(shared.HEADERS, '')
    row.update(asset_class='business_equipment', days_basis='first_seen', source_site='FALCO direct: ' + source['name'],
               post_url=url, seller_type=source['seller_type'], seller_company=source['name'],
               out_of_region='unknown', contact_source=url + ' (published business contact; sale authority unverified)',
               notes='Independent FALCO collection. Asking price may include goodwill, real estate or leasehold improvements; it is not equipment value or an appraisal. Confirm ownership, availability and auction authority. No outreach authorized by collection.')
    status = 'listed'; signals = []; tangible = False
    evidence = html
    if source['id'] == 'tworld':
        product = tworld_product(soup, url)
        if unquote(shared.canonical(product.get('url', ''))) != unquote(shared.canonical(url)):
            raise ValueError('Listing identity differs from requested URL')
        offers = product.get('offers', {})
        if offers.get('priceCurrency') != 'USD':
            raise ValueError('Listing currency missing or unsupported')
        row.update(make_model=product['name'], price=numeric(offers.get('price', '')))
        availability = offers.get('availability', '').rsplit('/', 1)[-1]
        if availability != 'InStock':
            status = 'inactive' if availability in ('SoldOut', 'Discontinued', 'OutOfStock') else 'availability_unverified'
        props = {p.get('name'): p.get('value') for p in product.get('additionalProperty', []) if isinstance(p, dict)}
        row['identifier'] = str(props.get('Listing Number', ''))
        location = str(props.get('Location', ''))
        row['location_state'] = 'TN' if re.search(r'\bTennessee\b|\bTN\b', location) else ''
        row['out_of_region'] = 'no' if row['location_state'] == 'TN' else 'unknown'
        row['notes'] += ' Published location: ' + location + '.'
        reason = str(props.get('Reason for Selling', ''))
        row['notes'] += ' Published reason for selling: ' + (reason or 'not supplied') + '.'
        description = product.get('description', '')
        text = row['make_model'] + ' ' + reason + ' ' + description
        signals = motivations(text)
        ffe = numeric(props.get('Furniture, Fixtures, and Equipment', ''))
        if ffe:
            row['notes'] += f' Published FF&E: ${int(ffe):,}; seller estimate, not verified auction value.'
        tangible = bool(ffe and int(ffe) > 0) or bool(re.search(r'\bequipment\b|\bmachinery\b|\bvehicles\b|\binventory\b', description, re.I))
        # Read only the person explicitly attributed to this listing, never the office footer.
        nodes = soup.select('script[data-hid="listing-person-json-ld"]')
        if nodes:
            person = structured(soup, 'listing-person-json-ld', 'Person')
            if person.get('jobTitle') == 'Business Broker':
                row.update(seller_name=person.get('name', ''), seller_email=email(person.get('email', '')),
                           seller_phone=phone(person.get('telephone', '')),
                           seller_company=person.get('worksFor', {}).get('name') or source['name'])
                row['contact_source'] = url + ' (listing-person structured data; listing broker, not owner)'
        if re.search(r'\balready at auction\b|\bauction scheduled\b', text, re.I):
            status = 'already_auction'
    elif source['id'] == 'loch':
        title = next((n for n in soup.select('h1') if n.get_text(' ', strip=True)), None)
        description = soup.select_one('.left-area-top')
        contact = soup.select_one('.right-area .text-holder')
        if title is None or description is None:
            raise ValueError('Listing content selectors no longer match')
        title_text = title.get_text(' ', strip=True)
        row['make_model'] = re.sub(r'\s+(For Sale|For Lease|Closed)$', '', title_text)
        for n in soup(['script', 'style', 'header', 'footer', 'nav', 'form']):
            n.decompose()
        text = soup.get_text(' ', strip=True).split('More Listings')[0]
        sale = re.search(r'Sale status:\s*(\w+)', text, re.I)
        if not sale:
            raise ValueError('Missing sale status')
        if sale[1].lower() != 'open':
            status = 'inactive'
        elif not re.search(r'Sale / lease:\s*For Sale', text, re.I):
            status = 'lease'
        match = re.search(r'Price:\s*(\$?[\d,]+)', text)
        if not match:
            raise ValueError('Missing listing price')
        row['price'] = numeric(match[1].lstrip('$'))
        description_text = description.get_text(' ', strip=True)
        signals = motivations(description_text)
        # Ordinary real estate is handled by the property pipeline, not personal-property CRM projections.
        tangible = bool(re.search(r'\basset sale\b|\bbusiness.{0,35}for sale\b', description_text, re.I))
        row.update(location_state='TN', out_of_region='no')
        emails, phones = shared.contacts(contact) if contact is not None else ([], [])
        row.update(seller_email=emails[0] if len(emails) == 1 else '', seller_phone=phones[0] if len(phones) == 1 else '')
        # A mailbox local part does not establish a person's name.
        row['contact_source'] = url + ' (Contact Us About this Listing block; brokerage contact, not owner)'
    elif source['id'] == 'levys':
        for n in soup(['script', 'style', 'header', 'footer', 'nav', 'form']):
            n.decompose()
        text = soup.get_text(' ', strip=True)
        if not re.search(r"Levy.{0,20}Clothier is closing its doors in December 2026", text):
            raise ValueError('Reviewed closure announcement is no longer present')
        team_html = client.request(source['contact_url'])
        evidence += team_html
        team = BeautifulSoup(team_html, 'html.parser')
        owners = [n for n in team.select('.prose') if re.search(r'President / 5th Generation Owner', n.get_text(' ', strip=True))]
        if len(owners) != 1:
            raise ValueError('Owner attribution no longer matches')
        link = owners[0].select_one('a[href^="mailto:"]')
        if link is None:
            raise ValueError('Owner email missing')
        row.update(make_model="Levy's Clothier - announced store closure December 2026", seller_name=link.get_text(' ', strip=True),
                   seller_email=email(link['href']), location_city='Nashville', location_state='TN', out_of_region='no')
        row['contact_source'] = source['contact_url'] + ' (published fifth-generation owner and email; deliverability and auction authority unverified)'
        row['notes'] += ' Closure announcement: ' + url + '. Remaining inventory, fixtures, asset value and any existing liquidation agreement need confirmation.'
        signals = ['Owner website announces permanent store closure in December 2026']
        tangible = True
    else:
        raise ValueError('Unsupported owner source')
    return {'row': row, 'status': status, 'signals': signals, 'tangible_assets': tangible,
            'contact_candidates': {'emails': [row['seller_email']] if row['seller_email'] else [],
                                   'phones': [row['seller_phone']] if row['seller_phone'] else []},
            'page_sha256': hashlib.sha256(evidence.encode()).hexdigest()}


def hold_reason(parsed):
    row = parsed['row']
    if not parsed['tangible_assets']:
        return 'no_tangible_asset_evidence'
    if not row['signals']:
        return 'no_motivation_signal'
    if not (row['seller_email'] or row['seller_phone']):
        return 'no_verified_public_contact'
    return None
