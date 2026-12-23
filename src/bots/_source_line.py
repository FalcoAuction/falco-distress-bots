"""The printed line a fact was read from, kept beside the fact.

A sale list or a notice is read once, reduced to columns and thrown away, so
nobody can later see what was printed. These helpers keep one short excerpt
per fact and the day it was read:

    raw_payload.source_lines = {"sale_date": {"excerpt": "...", "read_on": "2026-12-23"}}

Never the whole page: MAX_CHARS is the limit. An excerpt that does not carry
the fact is worse than none, so a missing match stores nothing. Evidence for a
person to read only; no bot decides anything from it. Pure functions.
"""
from __future__ import annotations

import re
from typing import Any, Dict, Optional

KEY = "source_lines"
MAX_CHARS = 300


def excerpt(text: Any, start: int = 0, end: Optional[int] = None) -> str:
    """At most MAX_CHARS of text on one line, holding text[start:end] with
    context on both sides and cut at spaces."""
    text = str(text or "")
    # Collapse the parts separately so the match keeps its place.
    before = re.sub(r"\s+", " ", text[:start]).lstrip()
    match = re.sub(r"\s+", " ", text[start:] if end is None else text[start:end])
    after = "" if end is None else re.sub(r"\s+", " ", text[end:]).rstrip()
    room = MAX_CHARS - len(match)
    if room <= 0:
        return match[:MAX_CHARS].strip()
    lead_in = before[-(room // 2):] if before else ""
    if len(lead_in) < len(before):
        lead_in = lead_in[lead_in.find(" ") + 1:] if " " in lead_in else ""
    tail = after[:room - len(lead_in)]
    if len(tail) < len(after):
        tail = tail[:tail.rfind(" ")] if " " in tail else ""
    return (lead_in + match + tail).strip()


def line(text: Any, read_on: Any, match: Optional["re.Match[str]"] = None) -> Optional[Dict[str, str]]:
    """One stored line, or None when there is nothing to show."""
    found = excerpt(text, match.start(), match.end()) if match else excerpt(text)
    return {"excerpt": found, "read_on": str(read_on)[:10]} if found else None


def lines(**facts: Optional[Dict[str, str]]) -> Dict[str, Dict[str, Dict[str, str]]]:
    """{KEY: {...}} for a raw_payload, or {} when no fact has a line."""
    kept = {name: value for name, value in facts.items() if value}
    return {KEY: kept} if kept else {}
