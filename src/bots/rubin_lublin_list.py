"""Read Rubin Lublin's Tennessee foreclosure property listings (one page).

Two users, one download:

  rubin_lublin_trustee_bot   stages one lead per listing row, every county
  preforeclosure_review_bot  rechecks Memphis Daily News notices that name
                             Rubin Lublin (see _trustee_list_match.py)

The page is fetched once per process. The staging bot runs first and keeps
what it read (or that the read failed) here; load() answers from that instead
of asking the firm's site a second time in the same run.

Access: robots.txt allows the page. The firm's listing index asks visitors
to agree to its terms of service (warranty and accuracy disclaimers; no
restriction on reading or use) before following the link to this page.
Patrick accepted them on 2026-11-23; the read is off unless
RUBIN_LUBLIN_LIST_ENABLED=1 is set. One GET per run, no retries here.

Columns: Sale Date (with the sale hours), File #, Property, City, Zip,
County, Bid. The Bid column carries the sale venue ("Go to Auction.com"),
not an amount. No borrower and no parcel are printed.
"""

from __future__ import annotations

import os
import re
import time
from datetime import datetime
from typing import Any, Dict, List, Optional

from bs4 import BeautifulSoup

URL = "https://rlselaw.com/property-listing/tennessee-property-listings/"
HEADERS = ["Sale Date", "File #", "Property", "City", "Zip", "County", "Bid"]
ENABLE_ENV = "RUBIN_LUBLIN_LIST_ENABLED"
# A page read this long ago in the same process is not reused.
PAGE_MAX_AGE_SECONDS = 3 * 3600
_PAGE: Dict[str, Any] = {}


def enabled() -> bool:
    return os.environ.get(ENABLE_ENV, "").strip() == "1"


def parse_rows(page_html: str) -> List[Dict[str, Any]]:
    """Every row on the page, with its county. Raises ValueError on anything
    but the expected table, so a changed or partial page can never read as
    'not listed'."""
    page = BeautifulSoup(page_html, "html.parser")
    rows = page.select("table.property-listing tr")
    if not rows or [th.get_text(" ", strip=True) for th in rows[0].select("th")] != HEADERS:
        raise ValueError("listing table not found")
    out = []
    for tr in rows[1:]:
        cells = [td.get_text(" ", strip=True) for td in tr.select("td")]
        if len(cells) != len(HEADERS):
            raise ValueError("unexpected listing row")
        when = re.match(r"(\d{1,2}/\d{1,2}/\d{4})\b", cells[0])
        if not when or not cells[2] or not re.fullmatch(r"\d{5}", cells[4]) or not cells[5]:
            raise ValueError("incomplete listing row")
        out.append({"date": datetime.strptime(when.group(1), "%m/%d/%Y").date().isoformat(), "file": cells[1] or None,
                    "street": cells[2], "city": cells[3], "zip": cells[4], "county": cells[5],
                    "hours": cells[0][when.end():].strip(" ()") or None, "bid": cells[6] or None,
                    "line": " | ".join(c for c in cells if c)})
    if len(rows) < 2:
        raise ValueError("empty listing table")
    return out


def parse(page_html: str, county: str = "Shelby") -> List[Dict[str, Any]]:
    """Rows for one county, in the shape the Memphis recheck reads."""
    return [{k: r[k] for k in ("date", "file", "street", "city", "zip")}
            for r in parse_rows(page_html) if r["county"].casefold() == county.casefold()]


def fetch_page(session, timeout: int = 20) -> str:
    """The listing page, one GET. Raises on a failed response. What happened
    is kept for the rest of the run so the page is never requested twice."""
    try:
        response = session.get(URL, timeout=timeout)
        if response.status_code != 200:
            raise ValueError(f"listing page returned HTTP {response.status_code}")
        text = response.text
    except Exception as exc:
        _PAGE.update(at=time.monotonic(), text=None, error=f"{type(exc).__name__}: {exc}")
        raise
    _PAGE.update(at=time.monotonic(), text=text, error=None)
    return text


def forget_page() -> None:
    _PAGE.clear()


def load(session, timeout: int = 20) -> Optional[List[Dict[str, Any]]]:
    """Today's Shelby rows, or None when the read is off. Raises on a failed
    or unexpected response; the caller treats that as 'not read'."""
    if not enabled():
        return None
    if _PAGE and time.monotonic() - _PAGE["at"] < PAGE_MAX_AGE_SECONDS:
        # Already requested in this run by the staging bot.
        if _PAGE["text"] is None:
            raise ValueError("listing page was not read earlier in this run: " + str(_PAGE["error"]))
        return parse(_PAGE["text"])
    response = session.get(URL, timeout=timeout)
    if response.status_code != 200:
        raise ValueError(f"listing page returned HTTP {response.status_code}")
    return parse(response.text)
