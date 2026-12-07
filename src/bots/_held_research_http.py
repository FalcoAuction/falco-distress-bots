"""Bounded research transport: reviewed public endpoints only, never redirects."""
import hashlib
import json
import re
import time
from datetime import datetime, timezone
from urllib.parse import urlsplit, parse_qs, urljoin
from urllib.robotparser import RobotFileParser

import requests

from ._base import FALCO_USER_AGENT
from ._held_research_sources import SourceUnavailable

TBA = 'https://tnbankers.org/TBA/Foreclosure/Home-Public.aspx'
HAMILTON_COURT = 'https://cmpti.hamiltontn.gov/AppFolder/CM_PropertySearch.aspx'
HAMILTON_INFO = 'https://cmpti.hamiltontn.gov/AppFolder/CM_PropertyInfo.aspx'


def permitted(url, method='GET'):
    p = urlsplit(url)
    if p.scheme != 'https' or p.username or p.password or p.port not in (None, 443) or p.fragment:
        return False
    host, path = p.hostname, p.path
    if host == 'search.register.shelby.tn.us':
        return path in ('/', '/index.php', '/p2.php', '/pdetail.php')
    if host == 'apps2.shelbycountytrustee.com':
        return method == 'GET' and path in ('/api/search', '/Parcel')
    if host == 'tnbankers.org':
        return url == TBA or (path == '/Foreclosure/Foreclosure-Listing.aspx' and method == 'GET'
                              and set(parse_qs(p.query)) == {'submissionID'}
                              and bool(re.fullmatch(r'\d+', parse_qs(p.query)['submissionID'][0])))
    if host == 'cmpti.hamiltontn.gov':
        q = parse_qs(p.query)
        return url == HAMILTON_COURT or (p.path == '/AppFolder/CM_PropertyInfo.aspx' and method == 'GET'
               and set(q) == {'pmuid'} and len(q['pmuid']) == 1
               and bool(re.fullmatch(r'[A-Za-z0-9.-]{1,80}', q['pmuid'][0])))
    if host in {f'ecf.{c}.uscourts.gov' for c in ('tnmb','tneb','tnwb','tnmd','tned','tnwd')}:
        return path == '/cgi-bin/rss_outside.pl' and not p.query and method == 'GET'
    if host == 'rlselaw.com':
        return url == 'https://rlselaw.com/property-listing/tennessee-property-listings/' and method == 'GET'
    if host == 'www.memphisdailynews.com':
        return method == 'GET' and bool(re.fullmatch(r'/notices/\d{4}/[A-Za-z]{3}/\d{1,2}/', path)) and not p.query
    return False


class ResearchHTTP:
    def __init__(self, *, session=None, max_requests=60, seconds=480, sleep=time.sleep, clock=time.monotonic):
        self.session = session or requests.Session()
        if session is None:
            # Same county-specific handshake as the existing tax readers.
            # Certificate and hostname verification remain enabled.
            from ._owner_lookup import LegacyTLSAdapter
            self.session.mount('https://apps2.shelbycountytrustee.com/', LegacyTLSAdapter(max_retries=0))
        self.max_requests, self.count = max_requests, 0
        self.clock, self.sleep = clock, sleep
        self.until = clock() + seconds
        self.robots, self.last, self.cache, self.failed = {}, {}, {}, set()
        self.receipts = []

    def _read(self, method, url, **kwargs):
        if self.count >= self.max_requests or self.clock() >= self.until:
            raise SourceUnavailable('request_budget_exhausted')
        self.count += 1
        r = self.session.request(method, url, headers={'User-Agent': FALCO_USER_AGENT},
                                 timeout=(8, 25), allow_redirects=False, stream=True, **kwargs)
        try:
            chunks, size = [], 0
            for part in r.iter_content(65536):
                size += len(part)
                if size > 8 * 1024 * 1024:
                    raise SourceUnavailable('response_size_limit')
                chunks.append(part)
            r._content = b''.join(chunks)
            r._content_consumed = True
        finally:
            r.close()
        self.receipts.append({'url': url, 'method': method, 'status': r.status_code,
                              'checked_at': datetime.now(timezone.utc).isoformat(),
                              'sha256': hashlib.sha256(r.content).hexdigest(),
                              'document_date': r.headers.get('Last-Modified'), 'bytes': size})
        if r.is_redirect:
            self.receipts[-1]['redirect_path'] = urlsplit(r.headers.get('Location', '')).path
        return r

    def fetch(self, url, method='GET', **kwargs):
        method = method.upper()
        if method not in ('GET', 'POST') or not permitted(url, method):
            raise SourceUnavailable('endpoint_not_permitted')
        # Callers cannot override headers, proxies, redirect behavior or TLS.
        kwargs = {k: v for k, v in kwargs.items() if k in ('data', 'params')}
        key = hashlib.sha256(json.dumps([method, url, kwargs], sort_keys=True).encode()).hexdigest()
        stateful = urlsplit(url).hostname == 'cmpti.hamiltontn.gov'
        if not stateful and key in self.cache:
            return self.cache[key]
        host = urlsplit(url).hostname
        if host in self.failed:
            raise SourceUnavailable('host_cooldown')
        try:
            if host not in self.robots:
                r = self._read('GET', f'https://{host}/robots.txt')
                self.last[host] = self.clock()
                if r.status_code not in (200, 404) or (r.status_code == 200 and any(x in r.content[:8192].lower()
                        for x in (b'<html', b'<!doctype', b'captcha', b'access denied', b'just a moment'))):
                    raise SourceUnavailable('robots_unavailable')
                parser = RobotFileParser()
                parser.parse(r.text.splitlines() if r.status_code == 200 else [])
                self.robots[host] = parser
            parser = self.robots[host]
            if not parser.can_fetch(FALCO_USER_AGENT, url):
                raise SourceUnavailable('robots_disallowed')
            gap = max(30 if host == 'search.register.shelby.tn.us' else 2,
                      parser.crawl_delay(FALCO_USER_AGENT) or parser.crawl_delay('*') or 0)
            rate = parser.request_rate(FALCO_USER_AGENT) or parser.request_rate('*')
            if rate and rate.requests:
                gap = max(gap, rate.seconds / rate.requests)
            delay = max(0, gap - (self.clock() - self.last.get(host, 0)))
            if self.clock() + delay >= self.until:
                raise SourceUnavailable('request_budget_exhausted')
            self.sleep(delay)
            r = self._read(method, url, **kwargs)
            self.last[host] = self.clock()
            target = urljoin(url, r.headers.get('Location', ''))
            if (url == HAMILTON_COURT and method == 'POST' and r.status_code == 302
                    and urlsplit(target).hostname == host and permitted(target)):
                # Observed public search transition, not an auth/terms redirect.
                # Caller reads the separately allowlisted result and verifies parcel.
                return r
            if r.status_code != 200:
                raise SourceUnavailable(f'http_{r.status_code}')
            if any(x in r.content[:10000].lower() for x in (b'captcha', b'access denied', b'just a moment')):
                raise SourceUnavailable('access_challenge')
            if not stateful:
                self.cache[key] = r
            return r
        except (SourceUnavailable, requests.RequestException) as exc:
            reason = str(exc) if isinstance(exc, SourceUnavailable) else type(exc).__name__
            if reason != 'request_budget_exhausted':
                self.failed.add(host)
            self.receipts.append({'url': url, 'result': reason, 'checked_at': datetime.now(timezone.utc).isoformat()})
            raise SourceUnavailable(reason) from None
