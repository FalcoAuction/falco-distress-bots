"""Bounded reads of reviewed, intentionally published Florida reports.

No court search automation, portal sessions, browser-agent substitution or
automatic agreement acceptance. A changed policy requires a fresh review.
"""
from __future__ import annotations

import re
from datetime import date
from urllib.parse import urlsplit
from urllib.robotparser import RobotFileParser

from bs4 import BeautifulSoup

MAX_BYTES = 12 * 1024 * 1024


def policy_text(html):
    soup = BeautifulSoup(html, "html.parser")
    # Some clerk templates have an unclosed <header> around the content.
    # Removing structural nodes can accidentally erase the actual policy.
    for node in soup.select("script,style"):
        node.decompose()
    return re.sub(r"\s+", " ", soup.get_text(" ", strip=True)).strip()


def policy_guard(text):
    # These markers require human review, even if a new rule is ambiguous.
    if re.search(r"personal[, -]+(?:non[- ]?commercial[, -]+)?use|non[- ]?commercial use|"
                 r"automated (?:access|search|program|retrieval|tool)|web scrap|screen scrap|"
                 r"prohibit.{0,100}(?:robot|scrap|crawl)|"
                 r"(?:robot|bots|scrap|crawl).{0,100}(?:prohibit|forbidden|not allowed)|accept.{0,35}(?:agreement|terms)", text, re.I):
        raise RuntimeError("Source terms changed or require manual permission review")


def robots_policy(text, url, user_agent):
    if "<html" in text.lower() or "<!doctype" in text.lower():
        raise RuntimeError("robots response is HTML")
    # Fail closed on patterns urllib.robotparser cannot interpret correctly.
    for line in text.splitlines():
        key, _, value = line.partition(":")
        if key.strip().lower() == "disallow" and any(c in value.split("#", 1)[0] for c in "*$"):
            raise RuntimeError("robots wildcard restriction requires manual review")
    parser = RobotFileParser()
    parser.parse(text.lstrip("\ufeff").splitlines())
    if not parser.can_fetch(user_agent, url):
        raise RuntimeError("robots disallows report access")
    return max(parser.crawl_delay(user_agent) or 0, parser.crawl_delay("*") or 0)


class PublicReportReader:
    def __init__(self, bot, spec):
        self.bot, self.spec, self.robots = bot, spec, {}

    def _response(self, url, limit=MAX_BYTES):
        res = self.bot.fetch(url, timeout=45, allow_redirects=False, stream=True)
        if res is None:
            raise RuntimeError("Public report unavailable")
        try:
            if res.status_code != 200:
                raise RuntimeError(f"Public report HTTP {res.status_code}; no redirect or access bypass")
            out = bytearray()
            for chunk in res.iter_content(65536):
                out.extend(chunk)
                if len(out) > limit:
                    raise RuntimeError("Public report exceeds download limit")
            return bytes(out)
        finally:
            res.close()

    def get(self, url):
        parsed = urlsplit(url)
        if parsed.scheme != "https" or parsed.netloc not in self.spec["hosts"]:
            raise RuntimeError("Report points outside the reviewed HTTPS hosts")
        root = f"{parsed.scheme}://{parsed.netloc}"
        if root not in self.robots:
            res = self.bot.fetch(root + "/robots.txt", timeout=30, allow_redirects=False)
            if res is None or res.status_code not in (200, 404):
                raise RuntimeError("robots unavailable; access review required")
            self.robots[root] = res.text if res.status_code == 200 else ""
        delay = robots_policy(self.robots[root], url, self.bot.session.headers["User-Agent"])
        self.bot.throttle_seconds = max(self.bot.throttle_seconds, delay)
        return self._response(url)

    def check_terms(self, today):
        if not 0 <= (today - date.fromisoformat(self.spec["reviewed_on"])).days <= 60:
            raise RuntimeError("Source access review expired")
        for url in self.spec.get("policy_urls", []):
            text = policy_text(self.get(url).decode("utf-8", errors="replace"))
            if len(text) < 100:
                raise RuntimeError("Source policy missing")
            # Hernando's exact liability disclaimer was accepted by Patrick.
            # A normalized hash below still stops on any substantive change.
            hashes = self.spec.get("policy_sha256", {})
            if url in hashes:
                import hashlib
                if self.spec.get("policy_section") == "hernando_disclaimer":
                    match = re.search(r"Disclaimers\s+(Please read.*?)By downloading the files below.*?Terms\.", text, re.I)
                    if not match:
                        raise RuntimeError("Hernando disclaimer layout changed")
                    text = match[0]
                if hashlib.sha256(text.encode()).hexdigest() != hashes[url]:
                    raise RuntimeError("Reviewed source terms changed")
            else:
                policy_guard(text)
