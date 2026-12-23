"""Take a new public source from its address to a tested draft bot.

  python -m src.bots.new_source <url or saved file> --county Davidson --kind code
  ... then, after a person has read the site's terms, the same command with
  --terms-reviewed

Kinds: foreclosure, tax_sale, code, probate, parcels. Use --county all for a
statewide list that prints a county on every row.

The first run asks for robots.txt and one sample, saves the sample under
data/source_samples/ (git-ignored), and prints the format, a proposed column
mapping and what is wrong with the rows. With --terms-reviewed it reads every
row and writes three files: the draft bot, a fixture of invented people and
addresses, and a test. It never overwrites a file, never registers the bot in
_run_new.py and never writes to the database.

A column is mapped only when its name and its values agree. Anything else is
left unmapped and listed, for a person to settle with --map field=Column.

It stops, with the reason, for a source in _source_access.py, a path closed by
robots.txt, a refusal, a login or a CAPTCHA. There is no switch around that.

Output carries column names, counts and row numbers, never a row's contents.
"""

from __future__ import annotations

import argparse
import io
import json
import re
import sys
import time
import zipfile
from collections import Counter
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from html import escape
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple
from urllib.parse import unquote, urljoin, urlsplit

from . import _source_layout as sl
from ._base import BotBase, make_session
from ._public_job import public_job
from ._register_index import canonical_county, county_slug, is_institution
from ._source_access import STOPPED, blocked_url

ROOT = Path(__file__).resolve().parents[2]
SAMPLES = Path("data/source_samples")
SAMPLE_MAX_AGE = timedelta(hours=24)
ARCGIS_LAYER = re.compile(r"/(?:FeatureServer|MapServer)/\d+(?:/query)?/?$", re.I)
ROBOT_NAME = "falco-research"
MAX_ROWS = 20000


class Stop(Exception):
    """The source is closed to us, or the command cannot go on."""


# ── Access ──────────────────────────────────────────────────────────────────


def robots_rules(body: str, agent: str = ROBOT_NAME) -> Tuple[List[Tuple[str, bool]], Optional[float]]:
    """The rules for our agent, else for '*', and the crawl delay. Python's own
    parser reads '*' inside a path literally on some versions, which would
    call a closed path open."""
    groups: List[Tuple[List[str], List[Tuple[str, bool]], List[float]]] = []
    fresh = False
    for line in body.splitlines():
        key, _, value = line.split("#", 1)[0].partition(":")
        key, value = key.strip().lower(), value.strip()
        if key == "user-agent":
            if not fresh:
                groups.append(([], [], []))
                fresh = True
            groups[-1][0].append(value.lower())
        elif groups and key in ("allow", "disallow"):
            fresh = False
            if value:
                groups[-1][1].append((value, key == "allow"))
        elif groups and key == "crawl-delay":
            fresh = False
            if re.fullmatch(r"\d+(\.\d+)?", value):
                groups[-1][2].append(float(value))
    named = [g for g in groups if any(a != "*" and a and a in agent for a in g[0])]
    chosen = named or [g for g in groups if "*" in g[0]]
    return [r for g in chosen for r in g[1]], max((d for g in chosen for d in g[2]), default=None)


def robots_allows(rules: Sequence[Tuple[str, bool]], url: str) -> bool:
    parts = urlsplit(url)
    target = unquote((parts.path or "/") + (f"?{parts.query}" if parts.query else ""))
    best = (-1, True)
    for pattern, allowed in rules:
        pattern = unquote(pattern)
        regex = ".*".join(re.escape(p) for p in pattern.rstrip("$").split("*")) + ("$" if pattern.endswith("$") else "")
        if re.match(regex, target):
            best = max(best, (len(pattern), allowed))     # the longest rule wins; a tie allows
    return best[1]


def stopped_host(url: str) -> Optional[str]:
    """Why this address may not be read, from _source_access.py."""
    host = (urlsplit(url).hostname or "").lower().removeprefix("www.")
    for key, rule in STOPPED.items():
        if rule["host"].lower().removeprefix("www.") == host and ":" not in key:
            return f"{rule['label']} was stopped on {rule['stopped_on']}: {rule['rule']}"
    return "this host is on the blocked list in _source_access.py" if blocked_url(url) else None


_CHALLENGE = re.compile(rb"g-recaptcha|h-captcha|hcaptcha\.com|cf-turnstile|cf-chl-|challenge-platform|recaptcha/api|verify (?:that )?you are (?:a )?human|captcha", re.I)
_PASSWORD = re.compile(rb"<input[^>]+type\s*=\s*[\"']?password", re.I)


def barrier(content: bytes) -> Optional[str]:
    if content[:4] in (b"%PDF", b"PK\x03\x04"):
        return None
    if _PASSWORD.search(content):
        return "the page has a login form"
    if _CHALLENGE.search(content):
        return "the page has a CAPTCHA or a bot check"
    return None


class Reader:
    """Polite requests: the shared agent, robots.txt first for every host, one
    at a time, and every redirect checked like a new address."""

    def __init__(self, session: Any = None, pause: float = 1.0, sleep: Callable[[float], None] = time.sleep):
        self.session, self.pause, self.sleep = session or make_session(), pause, sleep
        self.rules: Dict[str, Tuple[List[Tuple[str, bool]], float]] = {}
        self.requests = 0

    def _get(self, url: str) -> Any:
        if self.requests:
            self.sleep(max([self.pause] + [delay for _, delay in self.rules.values()]))
        self.requests += 1
        try:
            return self.session.get(url, timeout=30, allow_redirects=False)
        except Exception as exc:
            raise Stop(f"{urlsplit(url).hostname} did not answer ({type(exc).__name__})")

    def check(self, url: str) -> None:
        if urlsplit(url).scheme not in ("http", "https"):
            raise Stop("only http and https addresses are read")
        if why := stopped_host(url):
            raise Stop(why)
        base = "{0.scheme}://{0.netloc}".format(urlsplit(url))
        if base not in self.rules:
            res, at = self._get(base + "/robots.txt"), base + "/robots.txt"
            for _ in range(4):
                if res.status_code not in (301, 302, 303, 307, 308):
                    break
                at = urljoin(at, res.headers.get("Location", ""))
                if why := stopped_host(at):
                    raise Stop(why)
                res = self._get(at)
            if res.status_code in (401, 403, 429):
                raise Stop(f"robots.txt answered HTTP {res.status_code}: the site refuses the shared agent")
            if not (res.status_code == 200 or 400 <= res.status_code < 500):
                raise Stop(f"robots.txt could not be read (HTTP {res.status_code}), so the path cannot be cleared")
            rules, delay = robots_rules(res.text if res.status_code == 200 else "")
            self.rules[base] = (rules, delay or 0.0)
        if not robots_allows(self.rules[base][0], url):
            raise Stop(f"robots.txt closes this path on {urlsplit(url).hostname}")

    def fetch(self, url: str) -> Any:
        for _ in range(5):
            self.check(url)
            res = self._get(url)
            if res.status_code not in (301, 302, 303, 307, 308):
                return res
            url = urljoin(url, res.headers.get("Location", ""))
        raise Stop("too many redirects")

    def content(self, url: str) -> bytes:
        try:
            body = sl.check_response(self.fetch(url))
        except sl.SourceRefused as exc:
            raise Stop(str(exc))
        except RuntimeError as exc:
            raise Stop(str(exc))
        if why := barrier(body):
            raise Stop(why)
        return body


# ── Format ──────────────────────────────────────────────────────────────────


def detect(content: bytes) -> str:
    head = content.lstrip(b"\xef\xbb\xbf \r\n\t")[:4096]
    if head.startswith(b"%PDF"):
        return "pdf"
    if head.startswith(b"PK"):
        try:
            names = zipfile.ZipFile(io.BytesIO(content)).namelist()
        except zipfile.BadZipFile:
            raise Stop("the file is a damaged archive")
        if "xl/workbook.xml" in names:
            return "xlsx"
        raise Stop("the file is a zip archive, not a table. Save the file inside it and run this on that file")
    if head.startswith(b"\xd0\xcf\x11\xe0"):
        raise Stop("old .xls format: no reader is installed for it. Ask the office for .xlsx or CSV")
    if head[:1] in (b"{", b"["):
        try:
            data = json.loads(content.decode("utf-8-sig"))
        except ValueError:
            raise Stop("the file starts like JSON but cannot be read")
        if isinstance(data, dict) and ("features" in data or "error" in data):
            try:
                sl.arcgis_page(content)
            except (sl.SourceRefused, RuntimeError, sl.LayoutChanged) as exc:
                raise Stop(str(exc))
            if any("attributes" in f for f in data["features"][:1]) or data.get("fields"):
                return "arcgis"
            raise Stop("GeoJSON is not read. Use the layer's own address (.../FeatureServer/0)")
        return "json"
    if head[:1] == b"<":
        return "html"
    if b"\x00" in head:
        raise Stop("unknown binary format")
    return "csv"


_DATA_CELL = re.compile(r"^\$?\s*[\d,.\-/: ]+$")


def looks_like_header(row: Sequence[str]) -> bool:
    cells = [c for c in row if c]
    return (len(cells) >= 2 and len(cells) >= 0.6 * len(row) and len(set(cells)) == len(cells)
            and not any(_DATA_CELL.match(c) or sl.to_date(c) or len(c) > 60 or sl.HOUSE_NUMBER.match(c) for c in cells))


def find_header(fmt: str, content: bytes) -> Tuple[str, ...]:
    """The header of the biggest table. A file without one is never guessed."""
    best: Tuple[int, Tuple[str, ...]] = (0, ())
    for grid in sl.grids(fmt, content):
        for i, row in enumerate(grid[:1] if fmt in ("json", "arcgis") else grid[:15]):
            if fmt in ("json", "arcgis") or looks_like_header(row):
                columns = tuple(row)
                while columns and not columns[-1]:
                    columns = columns[:-1]
                if len(grid) - i - 1 > best[0] and len(columns) > 1:
                    best = (len(grid) - i - 1, columns)
                break
    if not best[1]:
        raise Stop("no table with a header row was found. If the page loads its rows with a script, look for the "
                   "address the script calls; if the file has no header, a person must supply one")
    if len(set(best[1])) < len(best[1]):
        raise Stop("two columns share one name, so rows cannot be read by name")
    return best[1]


# ── Mapping ─────────────────────────────────────────────────────────────────

# field -> (exact names, words that suggest it). Compared in lower case with
# punctuation as spaces.
FIELDS: Dict[str, Tuple[str, str]] = {
    "lead_id": (r"case( no| number| nbr)?|file( no| number)?|request (nbr|no|number)|docket( no| number)?|cause( no| number)?|violation (id|no|number)|notice (id|no|number)|tract( no| number)?",
                r"\b(case|file|docket|request|cause)\b.*\b(id|no|nbr|num|number)\b"),
    "property_address": (r"(property|site|situs|parcel|street|violation|location|prop) ?(address|addr|location)|address|property|location|situs|st address|prop addr|propaddr", r"\baddress\b|\baddr\b"),
    "owner_name_records": (r"(property |current |record |parcel )?owners?( name| names)?( 1)?|owner of record|taxpayer( name)?|borrowers?( name)?|mortgagors?", r"\bowner\b"),
    "trustee_sale_date": (r"(foreclosure |trustee |auction |tax )?sale (date|day)( time| and time)?|auction date|date of sale", r"\b(sale|auction)\b.*\bdate\b"),
    "property_value": (r"(total |totl |tot )?(appraised|appraisal|appr|market)( value| val)?", r"\bapprais"),
    "mortgage_balance": (r"(principal|loan|mortgage) balance|unpaid principal( balance)?", r"\bprincipal\b"),
    "county": (r"county( name)?|property county", r"\bcounty\b"),
    "city": (r"(property |prop |situs |site )?city|municipality", r"$^"),
    "state": (r"(property |prop |situs |site )?state", r"$^"),
    "zip": (r"(property |prop |situs |site )?(zip|zip code|zipcode|postal code)", r"$^"),
    "parcel": (r"parcel( id| no| number| nbr)?|apn|property apn|map (and )?parcel|parid|gislink|pin", r"\b(parcel|apn)\b"),
    "description": (r"violations?( noted| type| description)?|description|charge|condition|case type|request type|type", r"\bviolation"),
    "status": (r"(case |sale |current )?status|disposition", r"\bstatus\b"),
    "record_date": (r"date (received|filed|opened|entered|recorded|issued)|(filed|filing|opened|received|recording) date|filed", r"$^"),
    "amount": (r"opening bid( amt| amount)?|(minimum|min|starting) bid( amt| amount)?|(total |taxes |amount )(due|owed)|judgment( amount)?|tax due", r"\b(bid|due|owed)\b"),
}
PROBATE_OWNER = r"decedents?( name)?|deceased|estate( of| name)?|name of decedent"
# Never the owner and never the property, whatever else the name says.
_OTHER_PARTY = re.compile(r"\b(lender|plaintiff|beneficiary|trustee|mortgagee|servicer|attorney|creditor|bidder|buyer|purchaser|grantee|inspector|contact|agent)\b")
_OTHER_PARTY_FIELD = re.compile(r"\btrustee sale\b")
_MAILING = re.compile(r"\b(mail|mailing|owner|taxpayer|own)\b.*\b(address|addr|city|state|zip|street|country)\d?\b|\b(mail|mailing)\b")
_UNCLEAR = {
    "date": "a bare date does not say what happened on it",
    "name": "the name does not say whose it is", "defendant": "a defendant can be the owner, an heir or a tenant",
    "defendants": "a defendant can be the owner, an heir or a tenant", "grantor": "the grantor column can list the lender beside the borrower",
    "grantors": "the grantor column can list the lender beside the borrower", "party": "the name does not say which side",
    "value": "the name does not say whose value or of what year", "amount": "the name does not say what the amount is",
    "assessment": "in Tennessee an assessment is a share of the value, not the value",
}
_STATUS_WORDS = re.compile(r"^[A-Za-z][A-Za-z /&()-]{0,28}$")


def plain(name: str) -> str:
    name = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", name)
    return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9]+", " ", name.lower().replace("#", " no "))).strip()


def _fits(target: str, values: Sequence[str]) -> Tuple[float, str]:
    """The share of filled values that look like the field, and in words."""
    share = lambda test: sum(bool(test(v)) for v in values) / len(values)
    if target == "property_address":
        return share(sl.HOUSE_NUMBER.match), "start with a house number"
    if target in ("trustee_sale_date", "record_date"):
        return share(sl.to_date), "read as dates"
    if target in ("property_value", "mortgage_balance", "amount"):
        return share(lambda v: sl.to_money(v) is not None), "read as amounts"
    if target == "zip":
        return share(lambda v: re.match(r"^3[78]\d{3}\b", v)), "are Tennessee ZIP codes"
    if target == "state":
        return share(lambda v: re.fullmatch(r"[A-Z]{2}|[A-Z][a-z]+( [A-Z][a-z]+)?", v)), "are state names"
    if target == "county":
        return share(_known_county), "are Tennessee counties"
    if target == "owner_name_records":
        return share(lambda v: re.search(r"[A-Za-z]{2}", v) and not sl.to_date(v) and not sl.HOUSE_NUMBER.match(v)), "read as names"
    if target == "lead_id":
        return len(set(values)) / len(values), "are different from each other"
    if target == "parcel":
        return share(lambda v: re.search(r"\d", v) and len(v) >= 4), "carry digits like a parcel number"
    return 1.0, "are text"


def _known_county(name: str) -> bool:
    try:
        return bool(canonical_county(name))
    except ValueError:
        return False


NEEDED = {"property_address": 0.6, "lead_id": 0.9, "owner_name_records": 0.9, "county": 0.9, "zip": 0.9, "parcel": 0.8}


@dataclass
class Column:
    name: str
    field: Optional[str]
    confidence: float
    reason: str


def _judge(name: str, values: Sequence[str], kind: str) -> Column:
    label = plain(name)
    no = lambda why: Column(name, None, 0.0, why)
    if sl.ROW_NUMBER.match(name):
        return no("the layer's own row number")
    if label in _UNCLEAR and not (label == "value" and kind == "parcels"):
        return no(_UNCLEAR[label])
    if _MAILING.search(label):
        return no("the owner's mailing details, not the property")
    if _OTHER_PARTY.search(label) and not _OTHER_PARTY_FIELD.search(label):
        return no("another party, never the owner")
    best: Optional[Column] = None
    for target, (exact, hint) in FIELDS.items():
        if target == "owner_name_records" and kind == "probate":
            exact = PROBATE_OWNER
        strong = bool(re.fullmatch(exact, label))
        if not strong and not re.search(hint, label):
            continue
        if target == "trustee_sale_date" and kind not in ("foreclosure", "tax_sale"):
            return no(f"a {kind.replace('_', ' ')} source never gives a sale date")
        filled = [v for v in values if v]
        if not filled:
            return no("empty in every row read")
        share, words = _fits(target, filled)
        if target == "owner_name_records" and kind == "foreclosure" and sum(map(is_institution, filled)) > len(filled) / 2:
            return no("named like an owner, but most values are lenders or companies")
        if share < NEEDED.get(target, 0.8):
            found = Column(name, None, 0.0, f"named like {target}, but only {share:.0%} of values {words}")
        elif not strong:
            found = Column(name, None, 0.5, f"may be {target}: {share:.0%} of values {words}, but the name is not a known one")
        else:
            found = Column(name, target, round(0.6 + 0.35 * share, 2), f"named for it, and {share:.0%} of values {words}")
        if best is None or found.confidence > best.confidence:
            best = found
    if best:
        return best
    filled = [v for v in values if v]
    if filled and _fits("property_address", filled)[0] >= 0.8:
        return no("values look like street addresses, but the name does not say of what")
    return no("no field matches the name")


def propose(columns: Sequence[str], rows: Sequence[sl.Row], kind: str) -> List[Column]:
    out = [_judge(c, [r.get(c, "") for r in rows], kind) for c in columns if c]
    if not any(c.field == "lead_id" for c in out):
        # A parcel number names one record only where each parcel appears once.
        for c in out:
            values = [r.get(c.name, "") for r in rows if r.get(c.name)]
            if c.field == "parcel" and kind in ("parcels", "tax_sale") and len(values) >= 0.98 * len(rows) and len(set(values)) >= 0.98 * len(values):
                c.reason += "; also used as the id, because each appears once"
                out.append(Column(c.name, "lead_id", c.confidence, "each parcel number appears once"))
                break
    for target in FIELDS:
        rivals = [c for c in out if c.field == target]
        if len(rivals) > 1:
            names = " and ".join(c.name for c in rivals)
            for c in rivals:
                c.field, c.confidence, c.reason = None, 0.5, f"{names} both look like {target}; a person must choose"
    return out


def apply_overrides(cols: List[Column], overrides: Sequence[str], columns: Sequence[str]) -> Dict[str, str]:
    mapping = {c.field: c.name for c in cols if c.field}
    for item in overrides:
        target, sep, column = item.partition("=")
        if not sep or target not in FIELDS:
            raise Stop(f"--map takes field=Column with a field from: {', '.join(FIELDS)}")
        if not column:
            mapping.pop(target, None)
        elif column not in columns:
            raise Stop(f"--map {target}: no column has that name")
        else:
            mapping[target] = column
    return mapping


# ── Checks ──────────────────────────────────────────────────────────────────


def problems(rows: Sequence[sl.Row], mapping: Dict[str, str], kind: str, today: date) -> Dict[str, List[int]]:
    """problem -> row numbers in the saved sample (first data row is 1)."""
    out: Dict[str, List[int]] = {}
    ids = Counter(r.get(mapping.get("lead_id", ""), "") for r in rows)
    for n, row in enumerate(rows, 1):
        get = lambda f: row.get(mapping[f], "") if f in mapping else None
        add = lambda what: out.setdefault(what, []).append(n)
        sale, address, owner, ident = get("trustee_sale_date"), get("property_address"), get("owner_name_records"), get("lead_id")
        if sale:
            day = sl.to_date(sale)
            if day is None:
                add("sale date not readable")
            elif day < today.isoformat():
                add("sale date already passed")
        if address == "":
            add("no address")
        elif address and not sl.HOUSE_NUMBER.match(address):
            add("address without a house number")
        if owner and kind in ("foreclosure", "tax_sale", "probate") and is_institution(owner):
            add("lender or company in the owner column")
        if ident == "":
            add("no id")
        elif ident and ids[ident] > 1:
            add("id used by more than one row")
    return out


def row_range(count: int) -> Tuple[int, int]:
    """Wide on purpose: a list this size today may halve. _alert.py calls a
    source under 20 rows too small to judge and a fall below 40% a drop."""
    return (max(1, int(count * 0.4)) if count >= 20 else 1, max(50, count * 3))


def terms_links(content: bytes, url: str) -> List[str]:
    from bs4 import BeautifulSoup

    out = []
    for a in BeautifulSoup(content, "html.parser").find_all("a", href=True):
        label = sl.text(a.get_text(" ", strip=True)).lower()
        if re.search(r"\bterms\b|\bconditions of use\b|\bdisclaimer\b|\blegal notice\b|\bacceptable use\b", label + " " + a["href"].lower().replace("-", " ").replace("_", " ")):
            link = urljoin(url, a["href"])
            if link.startswith("http") and link not in out:
                out.append(link)
    return out[:5]


def has_more_pages(content: bytes) -> bool:
    from bs4 import BeautifulSoup

    page = BeautifulSoup(content, "html.parser")
    return bool(page.find(["a", "link"], rel="next") or page.find("a", string=re.compile(r"^\s*(next( page)?|older|»|›)\s*[>»›]*\s*$", re.I)))


# ── Writing the draft ───────────────────────────────────────────────────────

_PEOPLE = ["Exampleton Mara Q", "Sampleford Otis", "Testerly June B", "Placeholder Finn", "Mockridge Ada"]
_FAKE = {
    "lead_id": lambda i: f"TEST-{1001 + i}", "property_address": lambda i: f"{10 + i} Invented Ln", "owner_name_records": lambda i: _PEOPLE[i],
    "trustee_sale_date": lambda i: f"2099-01-{15 + i}", "record_date": lambda i: f"2026-01-{10 + i}", "property_value": lambda i: str(100000 + 1000 * i),
    "mortgage_balance": lambda i: str(50000 + 1000 * i), "city": lambda i: "Sampleville", "state": lambda i: "TN", "zip": lambda i: "37000",
    "parcel": lambda i: f"000 00 {i:03d}.00", "description": lambda i: "SAMPLE DESCRIPTION", "status": lambda i: "SAMPLE", "amount": lambda i: str(1000 + i),
}


def fake_rows(layout: sl.Layout) -> List[sl.Row]:
    """Five invented rows under the real header. Nothing is copied from the sample."""
    county = "Davidson" if layout.county == sl.ALL_COUNTIES else layout.county
    out = []
    for i in range(5):
        row = {c: f"sample {i + 1}" for c in layout.columns}
        for target, column in layout.mapping.items():
            row[column] = county if target == "county" else _FAKE[target](i)
        if "lead_id" in layout.mapping:
            row[layout.mapping["lead_id"]] = _FAKE["lead_id"](i)
        for column, values in layout.keep.items():
            row[column] = values[0]
        out.append(row)
    return out


def _xlsx(grid: List[List[str]]) -> bytes:
    from .montgomery_tax_sale_bot import _NS

    letters = lambda n: (letters(n // 26 - 1) if n >= 26 else "") + chr(65 + n % 26)
    body = "".join(f'<row r="{r}">' + "".join(f'<c r="{letters(c)}{r}" t="inlineStr"><is><t>{escape(v)}</t></is></c>' for c, v in enumerate(row)) + "</row>"
                   for r, row in enumerate(grid, 1))
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as z:
        z.writestr("xl/workbook.xml", "<workbook/>")
        z.writestr("xl/worksheets/sheet1.xml", f'<worksheet xmlns="{_NS["m"]}"><sheetData>{body}</sheetData></worksheet>')
    return buffer.getvalue()


def _pdf(grid: List[List[str]]) -> bytes:
    from reportlab.lib import colors
    from reportlab.platypus import SimpleDocTemplate, Table

    buffer = io.BytesIO()
    width = max(612, 90 * len(grid[0]))
    SimpleDocTemplate(buffer, pagesize=(width, 792), invariant=1).build(
        [Table(grid, style=[("GRID", (0, 0), (-1, -1), 0.5, colors.black), ("FONTSIZE", (0, 0), (-1, -1), 7)])])
    return buffer.getvalue()


def make_fixture(layout: sl.Layout, rows: List[sl.Row]) -> bytes:
    """The rows as a file in the source's own format."""
    grid = [list(layout.columns)] + [[r[c] for c in layout.columns] for r in rows]
    if layout.format == "html":
        line = lambda cells, tag: "<tr>" + "".join(f"<{tag}>{escape(c)}</{tag}>" for c in cells) + "</tr>\n"
        return ("<table>\n" + line(grid[0], "th") + "".join(line(r, "td") for r in grid[1:]) + "</table>\n").encode()
    if layout.format == "csv":
        import csv

        out = io.StringIO()
        csv.writer(out, lineterminator="\n").writerows(grid)
        return out.getvalue().encode()
    if layout.format == "arcgis":
        return (json.dumps({"fields": [{"name": c, "type": "esriFieldTypeString"} for c in layout.columns],
                            "features": [{"attributes": r} for r in rows]}, indent=1) + "\n").encode()
    if layout.format == "json":
        return (json.dumps(rows, indent=1) + "\n").encode()
    return _xlsx(grid) if layout.format == "xlsx" else _pdf(grid)


def _layout_code(layout: sl.Layout) -> str:
    lines = [f"    format={layout.format!r}, kind={layout.kind!r}, county={layout.county!r}, row_range={layout.row_range!r},", "    columns=("]
    lines += [f"        {c!r}," for c in layout.columns] + ["    ),", "    mapping={"]
    lines += [f"        {k!r}: {v!r}," for k, v in layout.mapping.items()] + ["    },"]
    if layout.keep:
        lines.append(f"    keep={layout.keep!r},")
    if layout.where != "1=1":
        lines.append(f"    where={layout.where!r},")
    return "LAYOUT = Layout(\n" + "\n".join(lines) + "\n)"


def bot_code(name: str, url: str, layout: sl.Layout, count: int, today: date) -> str:
    place = "Tennessee" if layout.county == sl.ALL_COUNTIES else f"{layout.county} County"
    what = f"{place} {layout.kind.replace('_', ' ')}"
    cls = "".join(w.title() for w in name.split("_")) + "Bot"
    unmapped = [c for c in layout.columns if c and c not in layout.mapping.values()]
    doc = [f'"""{what} source, read from one public {layout.format} table.', "",
           f"Draft written by src.bots.new_source on {today.isoformat()} from {count} rows. Not registered in", "_run_new.py until a person has checked the mapping below.", "",
           "The header and the row count are checked on every read (_source_layout.py), so a", "moved column stops the bot instead of filling the wrong field.", '"""', "", "from __future__ import annotations", ""]
    # A column name is the source's text: it goes into code only through repr().
    notes = ["# Kept in raw_payload only: " + ", ".join(repr(c) for c in unmapped[i:i + 6]) for i in range(0, len(unmapped), 6)]
    if layout.kind == "parcels":
        body = ["from typing import Any, List", "", "from ._source_layout import Layout, Row, check_volume, fetch_all, read_rows", "", f"URL = {url!r}", *notes, _layout_code(layout), "", "",
                "def load(bot: Any) -> List[Row]:", '    """Every parcel as {column: value}. A lookup for enrichers: a parcel is not a', '    lead, so nothing here stages one. bot is any BotBase, for its polite fetch."""',
                "    content = fetch_all(bot.fetch, URL, LAYOUT.format, LAYOUT.where, LAYOUT.row_range[1])", "    rows = read_rows(content, LAYOUT)", "    check_volume(len(rows), LAYOUT)", "    return rows", ""]
        return "\n".join(doc + body)
    body = ["from typing import List", "", "from ._base import BotBase, LeadPayload", "from ._source_layout import Layout, collect", "", f"URL = {url!r}", *notes, _layout_code(layout), "", "",
            f"class {cls}(BotBase):", f"    name = {name!r}", f"    description = {what + ' records (draft)'!r}", "    throttle_seconds = 1.0", "    expected_min_yield = 1", "",
            "    def scrape(self) -> List[LeadPayload]:", "        return collect(self, URL, LAYOUT)", "", "", "def run() -> dict:", f"    return {cls}().run()", "", "", 'if __name__ == "__main__":', "    print(run())", ""]
    return "\n".join(doc + body)


def test_code(name: str, layout: sl.Layout, fixture: str) -> str:
    module = f"{name}_bot"
    cls = "".join(w.title() for w in name.split("_"))
    m = layout.mapping
    lines = [f'"""{module}: the known layout reads, a changed one stops. Invented rows only."""', "", "import unittest", "from datetime import date", "from pathlib import Path", "",
             f"from src.bots import {module} as bot", "from src.bots._base import BotBase", "from src.bots._source_layout import LayoutChanged, any_volume, build, check_volume, read_rows", "",
             f'CONTENT = (Path(__file__).parent / "fixtures" / "new_source" / {fixture!r}).read_bytes()', "LAYOUT = any_volume(bot.LAYOUT)", "", "",
             f"class {cls}Tests(unittest.TestCase):", "    def test_reads_every_row(self):", "        rows = read_rows(CONTENT, LAYOUT)", "        self.assertEqual(len(rows), 5)"]
    if layout.kind != "parcels":
        county = "Davidson" if layout.county == sl.ALL_COUNTIES else layout.county
        lines += ['        leads, counts = build(rows, LAYOUT, "test_source", bot.URL, BotBase.make_lead_key, date(2026, 1, 1))', "        self.assertEqual(len(leads), 5, dict(counts))",
                  f'        self.assertEqual(leads[0].pipeline_lead_key, BotBase.make_lead_key("test_source", {_FAKE["lead_id"](0)!r}))', f"        self.assertEqual(leads[0].county, {county!r})"]
        if "property_address" in m:
            tail = "Sampleville, TN" if "city" in m else f"{county} County, TN"
            lines.append(f"        self.assertEqual(leads[0].property_address, {'10 Invented Ln, ' + tail + (' 37000' if 'zip' in m else '')!r})")
        if "owner_name_records" in m:
            lines.append(f"        self.assertEqual(leads[0].owner_name_records, {_PEOPLE[0]!r})")
        if "trustee_sale_date" in m:
            lines.append('        self.assertEqual(leads[0].trustee_sale_date, "2099-01-15")')
    lines += ["", "    def test_a_renamed_column_stops_the_read(self):", '        moved = any_volume(bot.LAYOUT.__class__(**{**vars(bot.LAYOUT), "columns": bot.LAYOUT.columns[:-1] + ("Renamed",),',
              '                                                  "mapping": {**bot.LAYOUT.mapping, "lead_id": "Renamed"}}))', "        with self.assertRaises(LayoutChanged):", "            read_rows(CONTENT, moved)", "",
              "    def test_a_cut_off_list_stops_the_read(self):", "        with self.assertRaises(LayoutChanged):", "            check_volume(bot.LAYOUT.row_range[1] + 1, bot.LAYOUT)", ""]
    if layout.kind == "foreclosure" and "owner_name_records" in m:
        lines += ["    def test_a_lender_is_never_the_owner(self):", "        rows = read_rows(CONTENT, LAYOUT)", f"        rows[0][{m['owner_name_records']!r}] = 'EXAMPLE MORTGAGE LLC'",
                  '        leads, _ = build(rows, LAYOUT, "test_source", bot.URL, BotBase.make_lead_key, date(2026, 1, 1))', "        self.assertIsNone(leads[0].owner_name_records)", ""]
    return "\n".join(lines + ["", 'if __name__ == "__main__":', "    unittest.main()", ""])


def write_draft(root: Path, name: str, url: str, layout: sl.Layout, count: int, today: date) -> List[Path]:
    ext = {"arcgis": "json"}.get(layout.format, layout.format)
    # *.pdf is git-ignored in this repo, so a PDF fixture carries another ending.
    fixture = f"{name}.{'pdf.bin' if ext == 'pdf' else ext}"
    files = {root / "src" / "bots" / f"{name}_bot.py": bot_code(name, url, layout, count, today).encode(),
             root / "tests" / "fixtures" / "new_source" / fixture: make_fixture(layout, fake_rows(layout)),
             root / "tests" / f"test_{name}_bot.py": test_code(name, layout, fixture).encode()}
    if there := [p for p in files if p.exists()]:
        raise Stop("already exists, not overwritten: " + ", ".join(p.relative_to(root).as_posix() for p in there) + ". Pick another --name")
    for path, data in files.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "xb") as handle:
            handle.write(data)
    return list(files)


# ── The command ─────────────────────────────────────────────────────────────


def _arguments(argv: Optional[Sequence[str]]) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="python -m src.bots.new_source", description="Draft a bot for a new public source.")
    p.add_argument("source", help="address of the page, file or ArcGIS layer, or a saved copy of it")
    p.add_argument("--county", required=True, help='a Tennessee county, or "all" for a list with a county column')
    p.add_argument("--kind", required=True, choices=sl.KINDS)
    p.add_argument("--terms-reviewed", action="store_true", help="a person has read the site's terms and they allow this")
    p.add_argument("--source-url", help="where a saved file came from; needed to write the bot")
    p.add_argument("--name", help="bot name, for example wilson_tax_sale")
    p.add_argument("--map", action="append", default=[], metavar="FIELD=COLUMN", help="settle a column by hand; FIELD= leaves it out")
    p.add_argument("--keep", action="append", default=[], metavar="COLUMN=VALUE[,VALUE]", help="stage only rows with these values")
    p.add_argument("--where", default="1=1", help="ArcGIS filter")
    p.add_argument("--max-rows", type=int, default=MAX_ROWS)
    return p.parse_args(argv)


def _sample(args: argparse.Namespace, url: Optional[str], folder: Path, reader: Reader, now: datetime) -> Tuple[bytes, str]:
    """The sample and how it was read. One request for the source, at most."""
    local = Path(args.source)
    if url != args.source:
        if not local.is_file():
            raise Stop("no such file")
        content = local.read_bytes()
        if why := barrier(content):
            raise Stop(why)
        if url:
            reader.check(url)
        return content, "saved file"
    layer = bool(ARCGIS_LAYER.search(urlsplit(url).path))
    ask = sl.arcgis_query(url, args.where, size=200) if layer else url
    note = folder / "sample.json"
    if args.terms_reviewed and note.is_file():
        meta = json.loads(note.read_text(encoding="utf-8"))
        if meta.get("asked") == ask and now - datetime.fromisoformat(meta["at"]) < SAMPLE_MAX_AGE:
            reader.check(url)
            return (folder / meta["file"]).read_bytes(), "sample saved earlier today"
    content = reader.content(ask)
    fmt = detect(content)
    folder.mkdir(parents=True, exist_ok=True)
    (folder / f"sample.{fmt}").write_bytes(content)
    note.write_text(json.dumps({"asked": ask, "at": now.isoformat(), "file": f"sample.{fmt}"}), encoding="utf-8")
    return content, "one request"


def run(args: argparse.Namespace, root: Path = ROOT, reader: Optional[Reader] = None, now: Optional[datetime] = None, say: Callable[[str], None] = print) -> int:
    now = now or datetime.now(timezone.utc)
    reader = reader or Reader()
    if public_job():
        raise Stop("run this on your own machine: job logs are public")
    try:
        county = sl.ALL_COUNTIES if args.county.lower() == sl.ALL_COUNTIES else canonical_county(args.county)
    except ValueError as exc:
        raise Stop(str(exc))
    is_url = bool(re.match(r"https?://", args.source, re.I))
    url = args.source if is_url else args.source_url
    name = args.name or f"{'tn' if county == sl.ALL_COUNTIES else county_slug(county)}_{args.kind}"
    if not re.fullmatch(r"[a-z][a-z0-9_]{2,50}", name):
        raise Stop("--name takes lower case letters, digits and underscores")
    folder = root / SAMPLES / name
    content, how = _sample(args, url, folder, reader, now)
    fmt = detect(content)
    todo: List[str] = []

    say("Access: robots.txt allows this path and it is not a stopped source." if url else "Access: not checked, because a saved file has no address. Add --source-url.")
    part = [r["label"] for k, r in STOPPED.items() if url and ":" in k and r["host"].removeprefix("www.") == (urlsplit(url).hostname or "").removeprefix("www.")]
    if part:
        todo.append(f"Part of this site is stopped ({part[0]}). Check that this page is not that part.")
    links = terms_links(content, url or "") if fmt == "html" else []
    for link in links:
        say(f"Terms: {link}")
    if not links and url:
        say(f"Terms: no link in the sample. Look on {urlsplit(url).scheme}://{urlsplit(url).netloc}/ and, for an ArcGIS layer, on its item page.")

    if args.terms_reviewed and fmt == "arcgis" and is_url:
        try:
            content = sl.fetch_all(reader.fetch, url, fmt, args.where, args.max_rows)
        except (RuntimeError, sl.LayoutChanged) as exc:
            raise Stop(str(exc))
    columns = find_header(fmt, content)
    base = sl.Layout(fmt, columns, {}, args.kind, county, (0, 10**9))
    try:
        rows = sl.read_rows(content, base)
    except sl.LayoutChanged as exc:
        raise Stop(f"the rows do not read under one header: {exc}")
    partial = fmt == "arcgis" and bool(json.loads(content).get("exceededTransferLimit"))
    say(f"Format: {fmt}, {len(columns)} columns, {len(rows)} rows ({how}{', first page only' if partial else ''}).")

    keep: Dict[str, Tuple[str, ...]] = {}
    for item in args.keep:
        column, sep, values = item.partition("=")
        if not sep or column not in columns or not values:
            raise Stop("--keep takes COLUMN=VALUE with a column from the table")
        keep[column] = tuple(v.strip() for v in values.split(","))
    if keep:
        rows = [r for r in rows if all(r.get(c, "").casefold() in {v.casefold() for v in vs} for c, vs in keep.items())]
        say(f"Kept: {len(rows)} rows after --keep.")
    if not rows:
        raise Stop("the table has no rows today, so nothing can be learned from it")

    proposed = propose(columns, rows, args.kind)
    mapping = apply_overrides(proposed, args.map, columns)
    by_hand = {m.partition("=")[0] for m in args.map}
    say("\nMapping:")
    for target, column in mapping.items():
        c = next((c for c in proposed if c.field == target and c.name == column), None)
        filled = sum(bool(r.get(column)) for r in rows) / len(rows)
        say(f"  {target:20s} <- {column}  [{'by hand' if target in by_hand or c is None else f'{c.confidence:.2f}'}, {filled:.0%} filled]  {c.reason if c and target not in by_hand else ''}".rstrip())
    say("Left out:")
    for c in proposed:
        if c.name not in mapping.values():
            say(f"  {c.name}: {c.reason}")
            if c.confidence:
                todo.append(f"Column {c.name!r}: {c.reason}.")

    issues = problems(rows, mapping, args.kind, now.date())
    say("\nRows to look at in the saved sample (first data row is 1):" if issues else "\nNo row problems found.")
    for what, where in issues.items():
        say(f"  {what}: {len(where)} rows ({len(where) / len(rows):.0%}), for example {', '.join(map(str, where[:5]))}")
        if len(where) >= 0.2 * len(rows):
            todo.append(f"{len(where)} of {len(rows)} rows: {what}.")

    layout = sl.Layout(fmt, columns, mapping, args.kind, county, row_range(len(rows) if not keep else len(sl.read_rows(content, base))), keep, args.where)
    if args.kind != "parcels":
        leads, counts = sl.build(rows, layout, name, url or "", BotBase.make_lead_key, now.date())
        say(f"Would stage {len(leads)} of {len(rows)} rows. Left out: " + (", ".join(f"{k.replace('_', ' ')} {v}" for k, v in counts.items() if k not in ("rows", "leads") and v) or "none") + ".")
    if "status" in mapping and mapping["status"] not in keep:
        seen = Counter(r[mapping["status"]] for r in rows)
        shown = ", ".join(f"{k} ({v})" for k, v in seen.most_common(8) if _STATUS_WORDS.match(k)) if len(seen) <= 12 else f"{len(seen)} different values"
        todo.append(f"Which {mapping['status']} values are live? Seen: {shown}. Set them with --keep.")
    if county == sl.ALL_COUNTIES and "county" not in mapping:
        raise Stop("--county all needs a county column, and none was mapped")
    if fmt == "html" and has_more_pages(content):
        todo.append("The page links to more pages. The draft reads only the first one; add the paging by hand.")
    if fmt == "pdf":
        todo.append("PDF tables break across lines. Compare a full page of rows with the document by eye.")
    if fmt == "xlsx":
        todo.append("Only the first sheet is read.")
    if fmt in ("pdf", "xlsx", "csv") or (url and re.search(r"20\d\d", url)):
        todo.append("Is this address the same every time, or does the office post a new file under a new name?")
    if args.kind == "foreclosure" and "owner_name_records" not in mapping:
        todo.append("No borrower is staged. The parcel bots must find the owner from the address.")
    todo.append("Is this source already read under another name? Search src/bots for the host.")

    missing = [f for f in ("lead_id", *(() if args.kind in ("probate", "parcels") else ("property_address",))) if f not in mapping]
    code = 0
    if missing:
        todo.insert(0, f"No column for {' and '.join(missing)}. Nothing can be written until --map settles it.")
        code = 2
    elif not args.terms_reviewed:
        todo.insert(0, "Read the site's terms of use. If they allow this, run the same command with --terms-reviewed.")
        code = 3
    elif not url:
        todo.insert(0, "Give --source-url so the bot knows where to read.")
        code = 2
    else:
        files = write_draft(root, name, url, layout, len(rows), now.date())
        say("\nWritten:")
        for path in files:
            say(f"  {path.relative_to(root).as_posix()}")
        say(f"Expected rows per read: {layout.row_range[0]} to {layout.row_range[1]}.")
        say(f"Test it: python -m unittest tests.test_{name}_bot")
        if args.kind == "parcels":
            say("This is a lookup, not a lead bot. An enricher calls load(); it does not go in _run_new.py.")
        else:
            say(f'After review, add to the list in _run_new.py (and import {name}_bot there):\n    ("{name}", {name}_bot.run),')
    say("\nStill needs a decision:")
    for n, line in enumerate(todo, 1):
        say(f"  {n}. {line}")
    return code


def main(argv: Optional[Sequence[str]] = None) -> int:
    try:
        return run(_arguments(argv))
    except Stop as exc:
        print(f"STOPPED: {exc}.")
        return 1


if __name__ == "__main__":
    sys.exit(main())
