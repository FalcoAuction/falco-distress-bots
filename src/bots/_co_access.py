"""Access only reviewed Colorado report URLs; never enter foreclosure search."""
from __future__ import annotations

import re
import hashlib
from datetime import date
from urllib.parse import unquote, urljoin, urlsplit

from ._fl_public_access import PublicReportReader, policy_text, policy_guard


def _robot_octets(value):
    # Decode unreserved escapes only; an encoded slash remains distinct from '/'.
    unreserved = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~"
    def escape(match):
        char = chr(int(match[1], 16))
        return char if char in unreserved else "%" + match[1].upper()
    value = re.sub(r"%([0-9A-Fa-f]{2})", escape, value)
    return "".join(("%" + format(ord(char), "02X")) if char in "$* " else
                   "".join("%" + format(byte, "02X") for byte in char.encode())
                   if ord(char) > 127 else char for char in value)


def colorado_robots_policy(text, url, user_agent):
    """Evaluate retained REP rules for the reviewed Colorado sources.

    RFC 9309 matching: blank lines do not end groups; matching agent groups
    combine; longest path wins with Allow on a tie; '*' and terminal '$' work.
    Internal dollar delimiters in Arapahoe CMS GUID paths remain literal.
    Crawl-delay is also honored conservatively, including the default group.
    """
    if "<html" in text.lower() or "<!doctype" in text.lower():
        raise RuntimeError("robots response is HTML")
    if len(text.encode()) > 512 * 1024:
        raise RuntimeError("robots exceeds review bound")
    groups, agents, rules, delays = [], [], [], []
    has_records = False
    for raw in text.lstrip("\ufeff").splitlines():
        line = raw.split("#", 1)[0].strip()
        key, sep, value = line.partition(":")
        if not sep:
            continue
        key, value = key.strip().lower(), value.strip()
        if key == "user-agent":
            if has_records:
                groups.append((agents, rules, delays))
                agents, rules, delays, has_records = [], [], [], False
            agents.append(value.lower())
        elif agents and key in ("allow", "disallow"):
            has_records = True
            if value:
                rules.append((value, key == "allow"))
        elif agents and key == "crawl-delay":
            has_records = True
            if not re.fullmatch(r"\d+(?:\.\d+)?", value):
                raise RuntimeError("Unrecognized robots crawl-delay")
            delays.append(float(value))
    if agents:
        groups.append((agents, rules, delays))
    agent = user_agent.lower()
    matches = [(max((len(a) for a in names if a != "*" and a in agent), default=0), group)
               for group in groups for names in [group[0]]]
    longest = max((length for length, _ in matches), default=0)
    selected = [group for length, group in matches if length == longest and longest]
    defaults = [group for group in groups if "*" in group[0]]
    selected = selected or defaults
    delay = max([0] + [d for group in selected + defaults for d in group[2]])
    parsed = urlsplit(url)
    path = _robot_octets((parsed.path or "/") + ("?" + parsed.query if parsed.query else ""))
    matching_rules = []
    for _, rules, _ in selected:
        for pattern, allowed in rules:
            anchored = pattern.endswith("$")
            body = pattern[:-1] if anchored else pattern
            parts = [_robot_octets(piece) for piece in body.split("*")]
            regex = "^" + ".*".join(re.escape(part) for part in parts) + ("$" if anchored else "")
            if re.search(regex, path):
                specificity = sum(len(re.sub(r"%[0-9A-F]{2}", "x", part)) for part in parts)
                matching_rules.append((specificity, allowed))
    if matching_rules and not max(matching_rules)[1]:
        raise RuntimeError("robots disallows Colorado report access")
    return delay


class ColoradoReportReader(PublicReportReader):
    def check_terms(self, today):
        if not 0 <= (today - date.fromisoformat(self.spec["reviewed_on"])).days <= 60:
            raise RuntimeError("Source access review expired")
        for url in self.spec["policy_urls"]:
            text = policy_text(self.get(url).decode("utf-8", errors="replace"))
            section = self.spec.get("policy_sections", {}).get(url)
            if section:
                # County navigation differs by user agent; hash the entire
                # governing policy, with required start/end anchors.
                start, end = section
                if text.count(start) != 1 or text.count(end) != 1:
                    raise RuntimeError("County policy boundaries changed")
                first, last = text.index(start), text.index(end) + len(end)
                policy_guard(text[:first] + text[last:])
                text = text[first:last]
            if hashlib.sha256(text.encode()).hexdigest() != self.spec["policy_sha256"][url]:
                raise RuntimeError("Reviewed source terms changed")

    def get(self, url):
        parsed = urlsplit(url)
        path = unquote(parsed.path)
        allowed = url in self.spec["policy_urls"] or url == self.spec["index_url"]
        prefix = self.spec["pdf_prefix"]
        is_pdf = (url.startswith(prefix) and path.lower().endswith(".pdf")
                  and not parsed.query and not parsed.fragment
                  and "/" not in unquote(url[len(prefix):]) and ".." not in path)
        if parsed.scheme != "https" or parsed.netloc not in self.spec["hosts"] or not (allowed or is_pdf):
            raise RuntimeError("URL outside reviewed Colorado report paths")
        root = f"https://{parsed.netloc}"
        if root not in self.robots:
            robots_url = root + "/robots.txt"
            response = self.bot.fetch(robots_url, timeout=30, allow_redirects=False)
            # Arapahoe has exactly this reviewed path redirect. No other redirect
            # is followed, including the gated search and PDF endpoints.
            if response is not None and response.status_code == 302:
                target = urljoin(robots_url, response.headers.get("Location", ""))
                expected = self.spec.get("robots_redirects", {}).get(robots_url)
                response.close()
                if not expected or target != expected:
                    raise RuntimeError("Unreviewed robots redirect")
                response = self.bot.fetch(target, timeout=30, allow_redirects=False)
            if response is None or response.status_code not in (200, 404):
                raise RuntimeError("robots unavailable; access review required")
            try:
                self.robots[root] = response.text if response.status_code == 200 else ""
            finally:
                response.close()
        delay = colorado_robots_policy(self.robots[root], url, self.bot.session.headers["User-Agent"])
        self.bot.throttle_seconds = max(self.bot.throttle_seconds, delay)
        return self._response(url)
