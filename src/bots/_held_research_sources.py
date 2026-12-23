"""Free, explicitly enumerated county files. No arbitrary lead-supplied URLs."""
from __future__ import annotations

import csv
import hashlib
import io
import time
import zipfile
from datetime import datetime, timezone
from urllib.parse import urlsplit
from urllib.robotparser import RobotFileParser

import requests

from ._base import FALCO_USER_AGENT
from ._cre_review import HAMILTON_TRUSTEE_URL, HAMILTON_ASSESSOR_URL
from ._hamilton_tax_sale import list_url, info_url
from . import _signer_lookup
from ._hamilton_assessor_file import LayoutChanged, assessor_rows


class SourceUnavailable(RuntimeError):
    pass


def validate_county_archive(url, content):
    # A 200 response with a changed/empty CSV is not proof that a parcel was
    # paid or removed. Validate the inputs before either reviewer sees them.
    required = {
        HAMILTON_TRUSTEE_URL: {"Map", "Group", "Parcel", "Bill Year", "Owner Name 1", "Grand Totals",
                              "Current County Owed", "Current Mun Owed", "Current Stw Owed", "E and R Pickup Owed"},
    }.get(url)
    if url == HAMILTON_ASSESSOR_URL:
        try:
            if next(assessor_rows(content), None) is None:
                raise SourceUnavailable("county_csv_empty_or_incomplete")
        except LayoutChanged:
            raise SourceUnavailable("county_csv_schema_changed") from None
        except (zipfile.BadZipFile, csv.Error, EOFError):
            raise SourceUnavailable("county_archive_unreadable") from None
        return
    if required is None:
        return
    try:
        with zipfile.ZipFile(io.BytesIO(content)) as archive:
            name = next(n for n in archive.namelist() if n.lower().endswith(".csv"))
            with archive.open(name) as stream:
                reader = csv.DictReader(io.TextIOWrapper(stream, encoding="latin-1", newline=""))
                if not required.issubset(reader.fieldnames or []):
                    raise SourceUnavailable("county_csv_schema_changed")
                first = next(reader, None)
                if not first or any(first.get(k) is None for k in required):
                    raise SourceUnavailable("county_csv_empty_or_incomplete")
    except (zipfile.BadZipFile, StopIteration, csv.Error, RuntimeError, EOFError) as exc:
        if isinstance(exc, SourceUnavailable):
            raise
        raise SourceUnavailable("county_archive_unreadable") from None


class FreeCountySources:
    def __init__(self, today, session=None, sleep=time.sleep, clock=time.monotonic):
        self.allowed = {HAMILTON_TRUSTEE_URL, HAMILTON_ASSESSOR_URL}
        for year in (today.year, today.year - 1):
            self.allowed.update((list_url(year), info_url(year)))
        self.session = session or requests.Session()
        self.sleep, self.clock = sleep, clock
        self.cache, self.receipts, self.robots, self.last = {}, [], {}, {}
        self.failed = set()
        self.clerk_cache = {}

    def _get(self, url):
        # Redirects never follow to an unreviewed host/path. Limit decompressed bytes.
        response = self.session.get(url, headers={"User-Agent": FALCO_USER_AGENT},
                                    timeout=(10, 60), allow_redirects=False, stream=True)
        try:
            chunks, size = [], 0
            for chunk in response.iter_content(65536):
                size += len(chunk)
                if size > 80 * 1024 * 1024:
                    raise SourceUnavailable("source_size_limit")
                chunks.append(chunk)
            response._content = b"".join(chunks)
            response._content_consumed = True
            return response
        finally:
            response.close()

    def fetch(self, url, *args, **kwargs):
        if url not in self.allowed:
            raise SourceUnavailable("source_not_allowlisted")
        if url in self.cache:
            return self.cache[url]
        host = urlsplit(url).netloc
        if host in self.failed:
            raise SourceUnavailable("source_cooldown_this_run")
        try:
            if host not in self.robots:
                robot_url = f"https://{host}/robots.txt"
                response = self._get(robot_url)
                self._receipt(robot_url, response)
                self.last[host] = self.clock()
                if response.status_code not in (200, 404):
                    raise SourceUnavailable("robots_unavailable")
                if response.status_code == 200 and any(word in response.content[:8192].lower()
                        for word in (b"<html", b"<!doctype html", b"captcha", b"access denied", b"just a moment")):
                    raise SourceUnavailable("robots_access_challenge")
                parser = RobotFileParser()
                parser.parse(response.text.splitlines() if response.status_code == 200 else [])
                self.robots[host] = parser
            parser = self.robots[host]
            if not parser.can_fetch(FALCO_USER_AGENT, url):
                raise SourceUnavailable("robots_disallowed")
            gap = max(2, parser.crawl_delay(FALCO_USER_AGENT) or parser.crawl_delay("*") or 0)
            rate = parser.request_rate(FALCO_USER_AGENT) or parser.request_rate("*")
            if rate and rate.requests > 0:
                gap = max(gap, rate.seconds / rate.requests)
            self.sleep(max(0, gap - (self.clock() - self.last.get(host, 0))))
            response = self._get(url)
            self.last[host] = self.clock()
            self._receipt(url, response)
            if response.status_code not in (200, 404):
                raise SourceUnavailable(f"http_{response.status_code}")
            if response.status_code == 200 and any(word in response.content[:2000].lower()
                    for word in (b"captcha", b"access denied", b"just a moment")):
                raise SourceUnavailable("access_challenge")
            if response.status_code == 200:
                validate_county_archive(url, response.content)
            self.cache[url] = response
            return response
        except (requests.RequestException, SourceUnavailable) as exc:
            self.failed.add(host)
            self.receipts.append({"url": url, "checked_at": datetime.now(timezone.utc).isoformat(),
                                  "result": str(exc) if isinstance(exc, SourceUnavailable) else type(exc).__name__})
            raise SourceUnavailable("source_unavailable") from None

    def _receipt(self, url, response):
        self.receipts.append({"url": url, "checked_at": datetime.now(timezone.utc).isoformat(),
                              "status": response.status_code, "sha256": hashlib.sha256(response.content).hexdigest(),
                              "document_date": response.headers.get("Last-Modified"), "bytes": len(response.content)})

    def clerk(self, entity):
        """The existing official company search, with no redirects or URL input.

        Cache by entity, including empty results. Access failures stop this host
        for the batch; they never become a cached 'no owner' answer.
        """
        query = _signer_lookup.clerk_query(entity)
        if not query:
            return None
        if query in self.clerk_cache:
            return self.clerk_cache[query]
        url = _signer_lookup.CLERK_URL
        host = urlsplit(url).netloc
        if host in self.failed:
            raise SourceUnavailable("source_cooldown_this_run")
        try:
            if host not in self.robots:
                response = self._get(_signer_lookup.CLERK_ROBOTS)
                self._receipt(_signer_lookup.CLERK_ROBOTS, response)
                self.last[host] = self.clock()
                if response.status_code not in (200, 404):
                    raise SourceUnavailable("robots_unavailable")
                if response.status_code == 200 and any(x in response.content[:8192].lower()
                        for x in (b"<html", b"<!doctype html", b"captcha", b"access denied", b"just a moment")):
                    raise SourceUnavailable("robots_access_challenge")
                parser = RobotFileParser()
                parser.parse(response.text.splitlines() if response.status_code == 200 else [])
                self.robots[host] = parser
            parser = self.robots[host]
            if not parser.can_fetch(FALCO_USER_AGENT, url):
                raise SourceUnavailable("robots_disallowed")
            gap = max(_signer_lookup.REQUEST_GAP, parser.crawl_delay(FALCO_USER_AGENT) or parser.crawl_delay("*") or 0)
            rate = parser.request_rate(FALCO_USER_AGENT) or parser.request_rate("*")
            if rate and rate.requests > 0:
                gap = max(gap, rate.seconds / rate.requests)
            self.sleep(max(0, gap - (self.clock() - self.last.get(host, 0))))
            response = self.session.post(url, data=_signer_lookup.clerk_form(query),
                headers={"User-Agent": FALCO_USER_AGENT}, timeout=(10, 30), allow_redirects=False, stream=True)
            try:
                chunks, size = [], 0
                for chunk in response.iter_content(65536):
                    size += len(chunk)
                    if size > 2 * 1024 * 1024:
                        raise SourceUnavailable("source_size_limit")
                    chunks.append(chunk)
                response._content = b"".join(chunks)
                response._content_consumed = True
            finally:
                response.close()
                self.last[host] = self.clock()
            self._receipt(url, response)
            self.receipts[-1]["query_sha256"] = hashlib.sha256(query.encode()).hexdigest()
            if response.status_code != 200:
                raise SourceUnavailable(f"http_{response.status_code}")
            if any(x in response.content.lower() for x in (b"captcha", b"access denied", b"just a moment")):
                raise SourceUnavailable("access_challenge")
            # Keep the actual public result in the immutable attempt; not only a hash.
            self.clerk_cache[query] = response.text
            return response.text
        except (requests.RequestException, SourceUnavailable) as exc:
            self.failed.add(host)
            self.receipts.append({"url": url, "checked_at": datetime.now(timezone.utc).isoformat(),
                                  "result": str(exc) if isinstance(exc, SourceUnavailable) else type(exc).__name__})
            raise SourceUnavailable("source_unavailable") from None
