"""Records sale date changes that no update to the stored date shows.

Runs right after preforeclosure_review, which compares each advertised sale
with the trustee's own list. Reads staged trustee sale notices by source,
light columns only, and inserts into sale_date_events. Requests nothing from
the web and never updates a lead. See _sale_events for what each event means.

Until the site migration 20261224000100 is applied this reports ok with a
note and does nothing.

Distress type: N/A (watcher only).
"""

from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List

from dateutil.tz import gettz

from ._base import BotBase, BotTimeout, _supabase
from ._preforeclosure_review import SALE_SOURCES, TRACK_KEY
from ._sale_events import list_events, missing_table, printed_events, record, reissue_events

STAGING = "homeowner_requests_staging"
HERALD = "hamilton_county_herald"
# Every source that stages Tennessee trustee sale notices with a date.
NOTICE_SOURCES = tuple(SALE_SOURCES) + (HERALD, "main_street_media", "tn_public_notice", "nashville_ledger")
SALE_TYPES = ["PRE_FORECLOSURE", "TRUSTEE_NOTICE", "FORECLOSURE"]
COLUMNS = ("id,bot_source,property_address,trustee_sale_date,staged_at,"
           f"track:raw_payload->{TRACK_KEY},calendar:raw_payload->memphis_trustee_calendar")


def pages(build, size: int = 200) -> List[Dict[str, Any]]:
    rows, last = [], None
    while True:
        query = build()
        if last:
            query = query.gt("id", last)
        page = query.order("id").limit(size).execute().data or []
        rows.extend(page)
        if len(page) < size:
            return rows
        last = page[-1]["id"]


class SaleDateWatchBot(BotBase):
    name = "sale_date_watch"
    description = "Records moved, cancelled and no longer listed trustee sales"
    throttle_seconds = 0
    expected_min_yield = 0
    lookback_days = 60

    def scrape(self) -> List[Any]:
        return []

    def events(self, client, now: datetime) -> tuple:
        today = now.astimezone(gettz("America/Chicago")).date()
        cutoff = (today - timedelta(days=self.lookback_days)).isoformat()
        rows: List[Dict[str, Any]] = []
        for source in NOTICE_SOURCES:
            rows += pages(lambda: client.table(STAGING).select(COLUMNS).eq("bot_source", source)
                          .in_("staging_status", ["pending", "promoted", "verified"])
                          .in_("distress_type", SALE_TYPES).gte("trustee_sale_date", cutoff))
        recent = (now - timedelta(days=10)).isoformat()
        notices = pages(lambda: client.table(STAGING)
                        .select("id,bot_source,property_address,trustee_sale_date,staged_at,body:raw_payload->>body")
                        .eq("bot_source", HERALD).eq("distress_type", "PRE_FORECLOSURE").gte("staged_at", recent), 50)
        found = list_events(rows, today, now.isoformat()) + reissue_events(rows) + printed_events(notices, rows)
        return len(rows), found

    def run(self) -> Dict[str, Any]:
        started = datetime.now(timezone.utc)
        client = _supabase()
        if client is None:
            return {"name": self.name, "status": "no_supabase", "staged": 0, "duplicates": 0, "fetched": 0}
        read = added = 0
        found: List[Dict[str, Any]] = []
        error, notes = None, {}
        try:
            client.table("sale_date_events").select("id").limit(1).execute()
            read, found = self.events(client, started)
            added = record(client, found)
        except BotTimeout:
            raise
        except Exception as exc:  # noqa: BLE001
            if missing_table(exc):
                notes["waiting_for"] = "migration 20261224000100"
            else:
                error = type(exc).__name__     # job logs are public: no row text
        status = "failed" if error else "ok" if added or notes else "all_dupes"
        self._report_health(status=status, started_at=started, finished_at=datetime.now(timezone.utc), fetched_count=read,
                            parsed_count=len(found), staged_count=added, duplicate_count=len(found) - added,
                            error_message=error, notes=notes or None)
        self.logger.info("read=%s changes=%s new=%s %s", read, len(found), added, notes or "")
        return {"name": self.name, "status": status, "staged": added, "duplicates": len(found) - added, "fetched": read,
                "error": error}


def run() -> dict:
    return SaleDateWatchBot().run()


if __name__ == "__main__":
    print(run())
    sys.exit(0)
