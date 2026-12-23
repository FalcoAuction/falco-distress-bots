"""Sale date changes worth telling someone about (table sale_date_events).

A date a bot replaces on a staged lead is recorded by the database itself
(trigger staging_sale_date_moved in the site repo). This module finds the
changes no trustee_sale_date update shows:

  moved       the same house was advertised again under a new notice, with a
              later date, so the older record still shows the old one
  postponed   the firm's own calendar prints a new date we did not apply, or
              a notice says the sale was postponed
  cancelled   a notice says the sale was cancelled or withdrawn
  not_listed  the firm's list was read and no longer shows the sale. That is
              not a cancellation and is never written as one

event_key makes each change one row, however many runs see it. Nothing here
writes to a staged lead: any update there voids its pre-trace check.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Any, Dict, Iterable, List, Optional

from ._trustee_list_match import split_address
from ._trustee_notice import interrupted

TABLE = "sale_date_events"
# A new notice this long after the old date is a new foreclosure, not a move.
REISSUE_DAYS = 60


def _day(value: Any) -> Optional[str]:
    text = str(value or "")[:10]
    try:
        return date.fromisoformat(text).isoformat()
    except ValueError:
        return None


def event(staging_id: str, kind: str, source: str, seen_at: str, *, old: Optional[str] = None,
          new: Optional[str] = None, stamp: Optional[str] = None) -> Dict[str, Any]:
    """stamp separates two events that would otherwise read the same, such as
    a listing that left the list, came back and left again."""
    parts = [str(staging_id), kind, old or "", new or ""] + ([stamp] if stamp else [])
    return {"event_key": "|".join(parts), "staging_id": staging_id, "kind": kind, "old_date": old, "new_date": new,
            "source": source, "seen_at": seen_at}


def property_key(address: Any) -> Optional[tuple]:
    where = split_address(address)
    who = where["identity"]
    return (where["zip"], who["number"], who["street"], who["unit"]) if who and who["street"] and where["zip"] else None


def list_events(rows: Iterable[Dict[str, Any]], today: date, now: str) -> List[Dict[str, Any]]:
    """From what preforeclosure_review and the Memphis calendar stored after
    a successful read of the firm's list."""
    out = []
    for r in rows:
        sale = _day(r.get("trustee_sale_date"))
        if not sale:
            continue
        calendar = r.get("calendar") if isinstance(r.get("calendar"), dict) else {}
        listing = calendar.get("listing") if isinstance(calendar.get("listing"), dict) else {}
        moved_to = _day(listing.get("date"))
        if calendar.get("status") == "postponed" and moved_to and moved_to >= today.isoformat() and moved_to > sale:
            out.append(event(r["id"], "postponed", "memphis_trustee_calendar", now, old=sale, new=moved_to))
            continue
        track = r.get("track") if isinstance(r.get("track"), dict) else {}
        if track.get("status") == "withdrawn" and (track.get("dates") or [None])[-1] == sale and sale >= today.isoformat():
            out.append(event(r["id"], "not_listed", r["bot_source"], now, old=sale, stamp=_day(track.get("since"))))
    return out


def reissue_events(rows: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The same house staged again with a later date. The older record is the
    one whose date is out of date, so the event belongs to it."""
    groups: Dict[tuple, List[Dict[str, Any]]] = {}
    for r in rows:
        key = property_key(r.get("property_address"))
        if key and _day(r.get("trustee_sale_date")) and _day(r.get("staged_at")):
            groups.setdefault(key, []).append(r)
    out = []
    for group in groups.values():
        for older in group:
            old = _day(older["trustee_sale_date"])
            limit = (date.fromisoformat(old) + timedelta(days=REISSUE_DAYS)).isoformat()
            later = [n for n in group if n["staged_at"] > older["staged_at"] and _day(n["trustee_sale_date"]) > old
                     and _day(n["staged_at"]) <= limit]
            if later:
                newest = max(later, key=lambda n: n["staged_at"])
                out.append(event(older["id"], "moved", newest["bot_source"], newest["staged_at"], old=old,
                                 new=_day(newest["trustee_sale_date"])))
    return out


def printed_events(notices: Iterable[Dict[str, Any]], rows: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Notices whose own text says the sale is off or postponed, attached to
    the notice and to every dated record of the same house staged before it."""
    dated = [r for r in rows if _day(r.get("trustee_sale_date")) and r.get("staged_at")]
    out = []
    for n in notices:
        kind = interrupted(n.get("body") or "")
        if not kind:
            continue
        key = property_key(n.get("property_address"))
        same = [r for r in dated if key and r["id"] != n["id"] and property_key(r.get("property_address")) == key
                and r["staged_at"] <= n["staged_at"] and _day(r["trustee_sale_date"]) >= _day(n["staged_at"])]
        for r in same or [n]:
            out.append(event(r["id"], kind, n["bot_source"], n["staged_at"], old=_day(r.get("trustee_sale_date"))))
    return out


def record(client, events: List[Dict[str, Any]]) -> int:
    """Insert the events not already recorded. Returns how many were new."""
    unique = list({e["event_key"]: e for e in events}.values())
    added = 0
    for start in range(0, len(unique), 100):
        added += len(client.table(TABLE).upsert(unique[start:start + 100], on_conflict="event_key",
                                                ignore_duplicates=True).execute().data or [])
    return added


def missing_table(exc: Exception) -> bool:
    """PostgREST's answer while the migration has not been applied."""
    text = str(exc)
    return "PGRST205" in text or "42P01" in text
