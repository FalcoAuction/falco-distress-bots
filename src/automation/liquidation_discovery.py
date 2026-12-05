"""Closure candidate queue and bounded, first-party decision-maker discovery.

New closure companies qualify through public article-linked identity and owner
evidence. Failed checks retry automatically; no guessed contacts or outreach.
"""
import hashlib
import json
import re
import time
from collections import Counter
from datetime import date, timedelta
from urllib.parse import urljoin, urlsplit, urlunsplit

from bs4 import BeautifulSoup

try:
    from . import asset_discovery as shared, closure_discovery as closures, owner_discovery as owner
    from . import owner_market_discovery as market
    from . import business_exit_discovery as exits
except ImportError:
    import asset_discovery as shared
    import closure_discovery as closures
    import owner_discovery as owner
    import owner_market_discovery as market
    import business_exit_discovery as exits


CONFIG = shared.CONFIG.with_name('liquidation_sources.json')
ROLE = re.compile(r'\b(?:owner|co-owner|proprietor|president|CEO|CFO|COO|chief executive officer|chief financial officer|chief operating officer|treasurer)\b', re.I)
ROLE_TITLE = re.compile(r'^(?:(?:senior |executive )?vice president|president|co-owner|owner|proprietor|CEO|CFO|COO|chief (?:executive|financial|operating) officer|secretary\s*/\s*treasurer|treasurer)\b', re.I)
EXCLUDED_ROLE = re.compile(r'\b(?:former|retired|assistant|human resources|marketing|sales|media|press|recruit|customer service)\b', re.I)
GENERIC = re.compile(r'^(?:info|contact|hello|help|sales|office|admin|support|hr|careers|press|media|pr|reservations|events|catering)(?:[._+-]|$)', re.I)
CONTACT_PATH = re.compile(r'about|contact|team|leadership|management|people', re.I)


def key(*parts):
    return hashlib.sha256('|'.join(parts).encode()).hexdigest()[:32]


def warn_candidates(rows, today):
    """Consume the existing reviewed WARN feed without changing its real-estate gate."""
    found = []
    for row in rows:
        payload = row.get('raw_payload') or {}
        rec = payload.get('warn') or {}; review = payload.get('warn_review') or {}
        name = rec.get('company') or row.get('full_name') or ''
        reference = review.get('source_url') or rec.get('letter_url') or ''
        dates = (review.get('employment_window') or {}).get('letter_dates') or []
        reason = ''
        if review.get('verification') != 'verified':
            reason = 'warn_identity_or_event_review'
        elif review.get('event_type') != 'permanent_closure':
            reason = 'not_permanent_closure'
        elif not review.get('worksite') or len(review.get('worksites', [])) != 1:
            reason = 'worksite_identity_review'
        try:
            checked = date.fromisoformat(review.get('checked_on', ''))
            bounds = sorted(date.fromisoformat(d) for d in dates)
            if not reason and not 0 <= (today - checked).days <= 7:
                reason = 'warn_review_stale'
            if not reason and (not bounds or bounds[-1] < today - timedelta(days=60) or bounds[0] > today + timedelta(days=180)):
                reason = 'outside_current_closure_window'
        except (ValueError, TypeError):
            reason = reason or 'warn_date_review'
        found.append({'key': key('warn', row['id']), 'feed': 'tn_warn', 'name': name,
                      'reference': reference, 'source_record': row['id'],
                      'when': ', '.join(dates), 'area': review.get('worksite') or rec.get('county') or '',
                      'signal': 'Reviewed WARN permanent worksite closure; employment date is not an asset-sale deadline',
                      'gate': reason, 'letter_sha256': review.get('letter_sha256', '')})
    return found


def closure_candidates(source, today, deadline, client_factory=shared.PublicClient):
    client = client_factory(source); client.deadline = deadline
    try:
        client.open(today)
        records, total = closures.candidates(client.request(source['indexes'][0]), today)
        return [dict(r, key=key('closure', closures.name_key(r['name']), r['area']),
                     feed='nashville_closures', signal='Published business-location closure announcement', gate='')
                for r in records], total
    finally:
        client.session.close()


def regional_candidates(source, today, deadline, client_factory=shared.PublicClient):
    """Discover current closure articles, keeping unknown businesses in the review queue."""
    client = client_factory(source); client.deadline = deadline
    try:
        client.open(today)
        soup = BeautifulSoup(client.request(source['home']), 'html.parser')
        links = sorted({urljoin(source['home'], a['href']) for a in soup.select('a[href]')
                        if re.search(r'\b(?:closing|closes|to close|will close)\b', a.get_text(' ', strip=True), re.I)
                        and client.allowed_host(urljoin(source['home'], a['href']))})
        found = []
        if len(links) > 15:
            raise ValueError('Regional closure index needs pagination review')
        for url in links:
            soup = BeautifulSoup(client.request(url), 'html.parser')
            title = soup.select_one('h1'); published = soup.select_one('time[datetime]')
            body = soup.select_one(source['body_selector'])
            if not title or not published or not body:
                raise ValueError('Regional article selectors changed')
            when = published['datetime'][:10]
            if not 0 <= (date.fromisoformat(today) - date.fromisoformat(when)).days <= 60:
                continue
            match = re.match(r'^(.{3,100}?) (?:Is Closing|Will Close|to Close|Closes)\b', title.get_text(' ', strip=True), re.I)
            text = body.get_text(' ', strip=True)
            if not match or not re.search(r'\b(?:business|cafe|shop|restaurant|factory|brewery)\b', text, re.I):
                continue
            if re.search(r'\b(?:reversed plans|will remain open|already sold|auction scheduled)\b', text, re.I):
                continue
            named = re.search(r'\bOwner ([A-Z][a-z]+(?: [A-Z][a-z]+){1,2}) (?:told|said|announced)\b', text)
            name = match[1]
            found.append({'key': key(source['id'], name, source['city']), 'feed': source['id'], 'name': name,
                          'reference': url, 'when': 'Closure report published ' + when, 'area': source['city'],
                          'signal': 'Recent published business closure report', 'gate': '',
                          'reported_owner': named[1] if named else '', 'report_sha256': hashlib.sha256(text.encode()).hexdigest()})
        return found
    finally:
        client.session.close()


def visible_contact_text(html):
    soup = BeautifulSoup(html, 'html.parser'); text = []
    # Square publishes the same visible rich-text blocks in its bootstrap payload.
    # Read only Quill text, never arbitrary script strings, private APIs or contacts.
    for script in soup.select('script'):
        raw = script.get_text().strip()
        if raw.startswith('window.__BOOTSTRAP_STATE__ = '):
            data = json.loads(raw.split('=', 1)[1].strip().rstrip(';'))
            def walk(value):
                if isinstance(value, dict):
                    if isinstance(value.get('quill'), dict):
                        text.extend(op['insert'] for op in value['quill'].get('ops', []) if isinstance(op.get('insert'), str))
                    for v in value.values():
                        walk(v)
                elif isinstance(value, list):
                    for v in value:
                        walk(v)
            walk(data.get('siteData', {}))
        script.decompose()
    for n in soup(['style']):
        n.decompose()
    return soup.get_text(' ', strip=True) + ' ' + ' '.join(text)


def business_route(profile, candidate, today, deadline, client_factory=shared.PublicClient):
    """A published company route to a reported owner is never a personal direct line."""
    if not person_name(candidate.get('reported_owner', '')):
        return []
    client = client_factory(profile); client.deadline = deadline
    try:
        client.open(today); html = client.request(profile['home']); text = visible_contact_text(html)
        if not re.search(profile['identity_pattern'], text, re.I) or not re.search(profile['location_pattern'], text, re.I):
            raise ValueError('Business identity no longer matches reported closure')
        emails = {owner.email(v) for v in re.findall(r'[\w.+-]+@[\w.-]+\.[A-Za-z]{2,}', text)} - {''}
        phones = {owner.phone(v) for v in re.findall(r'(?<!\d)(?:\+?1[ .-]?)?\(?\d{3}\)?[ .-]\d{3}[ .-]\d{4}(?!\d)', text)} - {''}
        if len(emails) > 1 or len(phones) != 1:
            return []
        return [{'name': candidate['reported_owner'], 'role': 'Owner reported by ' + candidate['reference'],
                 'email': next(iter(emails), ''), 'phone': next(iter(phones)), 'evidence_url': profile['home'],
                 'evidence_sha256': hashlib.sha256(html.encode()).hexdigest(),
                 'verification': 'published_company_route_reported_owner',
                 'contact_scope': 'BUSINESS switchboard/inbox; ask for reported owner. Not a personal direct phone/email. Owner attribution: ' + candidate['reference']}]
    finally:
        client.session.close()


def person_name(text):
    text = ' '.join(text.split())
    parts = text.split()
    return (2 <= len(parts) <= 4 and len(text) <= 80 and
            all(re.fullmatch(r"[A-Z][A-Za-z'\u2019.-]+", p) for p in parts) and
            not re.search(r'\b(?:Contact|Email|Write|Call|Click|Send|Team|Service|Group|Company|President)\b', text))


def card_contacts(html, url, home):
    """Accept only a named mailto/tel link with a role in its own small person card."""
    soup = BeautifulSoup(html, 'html.parser')
    for n in soup(['script', 'style', 'nav', 'footer', 'header']):
        n.decompose()
    contacts = []
    for link in soup.select('a[href]'):
        href = link['href']; name = link.get_text(' ', strip=True)
        if not href.lower().startswith(('mailto:', 'tel:')) or not person_name(name):
            continue
        email = owner.email(href[7:].split('?')[0]) if href.lower().startswith('mailto:') else ''
        phone = owner.phone(href[4:]) if href.lower().startswith('tel:') else ''
        if email and (GENERIC.match(email.split('@')[0]) or email.split('@')[-1] != urlsplit(home).hostname.removeprefix('www.')):
            continue
        if not email and not phone:
            continue
        node = link.parent
        for _ in range(3):
            if node is None or node.name in ('body', 'html', 'main', '[document]'):
                break
            links = [a for a in node.select('a[href]') if a['href'].lower().startswith(('mailto:', 'tel:')) and person_name(a.get_text(' ', strip=True))]
            if {a.get_text(' ', strip=True) for a in links} != {name}:
                break
            # Only a heading/short title next to the name counts. A biography about
            # someone else's former employer must never confer a decision-maker role.
            titles = [h.get_text(' ', strip=True) for h in node.select('h2,h3,h4,h5,h6,[data-role],.role,.title')]
            titles += [p.get_text(' ', strip=True) for p in node.select('p') if len(p.get_text(' ', strip=True)) <= 100]
            if any(t != name and person_name(t) and not ROLE_TITLE.search(t) for t in titles):
                break
            roles = [t for t in titles if t != name and len(t) <= 100 and ROLE_TITLE.search(t) and not EXCLUDED_ROLE.search(t)]
            if roles:
                role = roles[0]
                contacts.append({'name': name, 'role': role, 'email': email, 'phone': phone,
                                 'evidence_url': url, 'evidence_sha256': hashlib.sha256(html.encode()).hexdigest(),
                                 'verification': 'public_name_role_contact_verified', 'contact_scope': 'named person card'})
                break
            if any(t != name for t in titles):
                break
            node = node.parent
    return contacts


def discover_contacts(profile, today, deadline, client_factory=shared.PublicClient):
    client = client_factory(profile); client.deadline = deadline
    try:
        client.open(today)
        home = client.request(profile['home'])
        text = BeautifulSoup(home, 'html.parser').get_text(' ', strip=True)
        if not re.search(profile['identity_pattern'], text, re.I) or not re.search(profile['location_pattern'], text, re.I):
            raise ValueError('company_identity_changed')
        pending = [profile['home']] + profile.get('pages', [])
        seen = set(); contacts = []; pages = {}
        while pending and len(seen) < 6:
            url = pending.pop(0)
            if url in seen:
                continue
            seen.add(url)
            html = client.request(url); pages[url] = html
            soup = BeautifulSoup(html, 'html.parser')
            for a in soup.select('a[href]'):
                parsed = urlsplit(urljoin(url, a['href']))
                target = urlunsplit((parsed.scheme, parsed.netloc, parsed.path, '', ''))
                if client.allowed_host(target) and CONTACT_PATH.search(parsed.path) and target not in seen and target not in pending:
                    pending.append(target)
            contacts.extend(card_contacts(html, url, profile['home']))
        # Existing explicitly reviewed attribution can be revalidated, but email
        # addresses are still read from the page rather than generated from names.
        for attribution in profile.get('reviewed_attributions', []):
            html = pages.get(attribution['page'], '')
            soup = BeautifulSoup(html, 'html.parser')
            if not re.search(attribution['role_pattern'], soup.get_text(' ', strip=True), re.I):
                continue
            for a in soup.select('a[href]'):
                if a['href'].lower().startswith('mailto:'):
                    email = owner.email(a['href'][7:].split('?')[0])
                    if email == attribution['email']:
                        contacts.append({'name': attribution['name'], 'role': attribution['role'], 'email': email, 'phone': '',
                                         'evidence_url': attribution['page'], 'evidence_sha256': hashlib.sha256(html.encode()).hexdigest(),
                                         'verification': 'public_name_role_contact_verified', 'contact_scope': 'reviewed named attribution'})
        unique = {(c['name'], c['email'], c['phone']): c for c in contacts}
        # Strongest decision-maker last keeps the existing primary owner projection stable.
        return sorted(unique.values(), key=lambda c: (bool(re.search(r'owner|^president|CEO', c['role'], re.I)), c['name']))
    finally:
        client.session.close()


def csv_row(candidate, profile, contact, today):
    row = dict.fromkeys(shared.HEADERS, '')
    row.update(date_seen=today, first_seen_date=candidate['first_seen'], asset_class='business_equipment',
               make_model=candidate['name'] + ' - closure asset research', post_url=profile['asset_url'],
               source_site='FALCO liquidation discovery: ' + candidate['feed'], days_basis='first_seen',
               seller_name=contact['name'], seller_company=profile.get('company', candidate['name']), seller_type='owner',
               seller_email=contact['email'], seller_phone=contact['phone'], location_city=profile.get('city', ''),
               location_state='TN', out_of_region='no', score='5',
               signals=candidate['signal'], contact_source=contact['evidence_url'] + '; ' + contact['verification'] + '; observed ' + today +
               '; role: ' + contact['role'] + '; ' + contact['contact_scope'] + '; sha256:' + contact['evidence_sha256'],
               notes='Closure source: ' + candidate['reference'] + '; reported timing: ' + candidate['when'] +
               '; location: ' + candidate['area'] + '. ' + contact['contact_scope'] + '; email deliverability, current asset ownership, ' +
               'sale authority, liens, equipment availability/value and existing auction agreements remain unverified. ' +
               profile.get('qualification', '') + ' Closure does not establish liquidation. No outreach authorization.')
    return row


def automatic_report(candidate, sources, today, deadline, client_factory=shared.PublicClient):
    """Older closure feeds use the same verifier; WARN authority gates stay intact."""
    url = candidate['reference']
    host = urlsplit(url).hostname
    source = next((s for s in sources if urlsplit(s['home']).hostname == host), None)
    if source:
        client = client_factory(source)
    else:
        source = {'id': candidate['feed'], 'home': 'https://' + (host or '') + '/',
                  'body_selector': '.entry-content,article,main', 'status': 'enabled', 'reviewed_on': today,
                  'access_basis': 'Automated public-host, robots and no-new-terms access check.'}
        client = exits.AutomaticClient(source)
    client.deadline = min(deadline, time.monotonic()+35)
    try:
        client.open(today)
        result = exits.automatic_row(source, {'url': url, 'first_seen': candidate['first_seen']},
                                     client.request(url), today, client.deadline)
        if exits.normalized(result['seller_company']) != exits.normalized(candidate['name']):
            raise ValueError('closure_report_business_mismatch')
        if exits.normalized(result['location_city']) not in exits.normalized(candidate['area']):
            raise ValueError('closure_report_location_mismatch')
        return result
    finally:
        client.session.close()


def collect(state, warn_rows, today, source_config, registry=None, client_factory=shared.PublicClient, budget=240):
    registry = registry or json.loads(CONFIG.read_text())
    deadline = time.monotonic() + budget
    exit_state, exit_rows, exit_report = exits.collect(registry.get('business_exits', {}), state.get('business_exits', {}),
                                                     today, min(deadline, time.monotonic()+120), client_factory)
    queue = dict(state.get('candidates', {})); report = {'source': 'liquidations', 'errors': 0, 'exported': 0}
    fresh = warn_candidates(warn_rows, date.fromisoformat(today))
    report['warn_records'] = len(warn_rows)
    try:
        records, count = closure_candidates(source_config, today, deadline, client_factory)
        fresh += records; report['closure_records'] = count
    except (shared.SourceUnavailable, ValueError, shared.requests.RequestException):
        report['errors'] += 1; report['closure_records'] = 0
    report['regional_records'] = 0
    for source in registry.get('regional_sources', []):
        try:
            regional = regional_candidates(source, today, deadline, client_factory)
            fresh += regional; report['regional_records'] += len(regional)
        except (shared.SourceUnavailable, ValueError, shared.requests.RequestException):
            report['errors'] += 1
    profiles = {closures.name_key(alias): p for p in registry['companies'] for alias in p['names']}
    blocked = {closures.name_key(p['name']): p['reason'] for p in registry.get('blocked_companies', [])}
    fresh_keys = {c['key'] for c in fresh}
    for k, previous in queue.items():
        if k not in fresh_keys:
            previous['status'] = 'not_in_current_feed'
    rows = list(exit_rows); held = Counter(); remaining = exit_report['remaining_for_today']
    report['business_exits'] = exit_report; report['errors'] += exit_report['errors']
    report['automatic_legacy_attempted'] = 0
    report['automatic_legacy_qualified'] = 0
    # Resume least recently attempted candidates first, so timeouts cannot starve a company.
    fresh.sort(key=lambda c: (queue.get(c['key'], {}).get('attempted_on', ''), c['key']))
    for candidate in fresh:
        old = queue.get(candidate['key'], {})
        candidate.update(first_seen=old.get('first_seen', today), last_seen=today,
                         attempted_on=old.get('attempted_on', ''), attempted_revision=old.get('attempted_revision'), contacts=[])
        profile = profiles.get(closures.name_key(candidate['name']))
        reason = candidate.get('gate')
        if not reason:
            reason = blocked.get(closures.name_key(candidate['name']), '')
        if not reason and not profile:
            if old.get('attempted_on') == today and old.get('attempted_revision') == exits.MATCH_REVISION:
                candidate.update(status=old.get('status', 'automatic_retry'),
                                 hold_detail=old.get('hold_detail', ''))
            elif report['automatic_legacy_attempted'] >= 4 or time.monotonic() >= deadline-45:
                candidate['status'] = 'automatic_pending'; remaining += 1
            else:
                candidate.update(attempted_on=today, attempted_revision=exits.MATCH_REVISION); report['automatic_legacy_attempted'] += 1
                try:
                    record = automatic_report(candidate, registry.get('business_exits', {}).get('sources', []),
                                              today, deadline, client_factory)
                    rows.append(record); report['automatic_legacy_qualified'] += 1
                    candidate.update(status='verified_contact_ready', automatic=True)
                except (shared.SourceUnavailable, ValueError, shared.requests.RequestException) as exc:
                    candidate.update(status='automatic_retry', hold_detail=str(exc)[:180])
            if candidate['status'] != 'verified_contact_ready':
                held[candidate['status']] += 1
            queue[candidate['key']] = candidate
            continue
        if not reason and candidate['feed'] not in profile['feeds']:
            reason = 'company_event_identity_review'
        if not reason and candidate['feed'] == 'tn_warn' and not re.search(profile.get('worksite_pattern', r'(?!)'), candidate['area'], re.I):
            reason = 'company_event_identity_review'
        if not reason and time.monotonic() >= deadline - 15:
            reason = 'time_budget_pending'; remaining += 1
        if not reason:
            candidate['attempted_on'] = today
            try:
                contacts = (business_route(profile, candidate, today, deadline, client_factory)
                            if profile.get('contact_mode') == 'company_route' else
                            discover_contacts(profile, today, deadline, client_factory))
                candidate['contacts'] = contacts
                if not contacts:
                    reason = 'no_named_decision_maker_contact'
                else:
                    for contact in contacts:
                        rows.append(csv_row(candidate, profile, contact, today))
            except (shared.SourceUnavailable, ValueError, shared.requests.RequestException) as exc:
                reason = 'contact_source_unavailable_or_changed'; report['errors'] += 1
                candidate['hold_detail'] = str(exc)[:180]
                candidate['contact_source'] = profile['home']
        candidate['status'] = reason or 'verified_contact_ready'
        if reason:
            held[reason] += 1
        queue[candidate['key']] = candidate
    # Retain inactive evidence for 180 days, keeping the job state bounded.
    cutoff = (date.fromisoformat(today) - timedelta(days=180)).isoformat()
    queue = {k: v for k, v in queue.items() if v.get('last_seen', today) >= cutoff}
    markets = dict(state.get('markets', {})); market_reports = []
    for source in registry.get('market_sources', []):
        market_state, market_rows, market_report = market.collect(source, markets.get(source['id'], {}), today, deadline, client_factory)
        markets[source['id']] = market_state; market_reports.append(market_report)
        rows.extend(market_rows); report['errors'] += market_report['errors']
        remaining += market_report['remaining_for_today']
    report['markets'] = market_reports
    report.update(discovered=len(fresh), exported=len(rows), held=dict(held), remaining_for_today=remaining,
                  verified_businesses=sum(c['status'] == 'verified_contact_ready' for c in queue.values()),
                  status='partial' if report['errors'] or remaining else 'ok')
    return {'candidates': queue, 'markets': markets, 'business_exits': exit_state}, rows, report
