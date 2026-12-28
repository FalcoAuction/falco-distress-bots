"""Repair loan balances the amortizer aged from a notice's publication date.

Until this fix mortgage_amortizer_bot read the date on every original-loan
entry of a review card as the date of the loan. The commercial foreclosure
reviewer dates its entry the day the sale notice was published, so those loans
were aged a few weeks instead of years: the stored balance is close to the
whole original amount, which overstates debt and understates equity.

A row is affected when its own stored estimate says so, all three together:

  phone_metadata.mortgage_balance_amortized.source  recorded_deed_of_trust
  ...method                                         recorded_dot+... (built
                                                    from a review card, not a
                                                    vendor's loan record)
  ...source_label                                   not a Register deed of
                                                    trust label (the same
                                                    test loan_date_of applies
                                                    to an undated old entry)

Nothing else is touched: a Register lookup, a vendor record, a notice with its
own trust date and a statistical match are other sources and are left alone.

Each affected row is settled through build_estimate, the function the daily
amortizer run uses:

  recompute  another dated loan is on file for the lead: the estimate becomes
             that one, and mortgage_balance follows it (or is emptied when
             that source is not one that may fill the column)
  clear      no dated loan is on file: the estimate is removed and
             mortgage_balance is emptied. The original amount stays on the
             review card as "original loan (not a payoff)", undated.

mortgage_balance is only changed when it still holds the wrong estimate's own
figure. A figure another writer has put there since is left as it is and
counted under column_left. A short note of what was removed is kept on the row
(phone_metadata.mortgage_balance_amortized_repair). No row is deleted, and no
history line is deleted: on the live table one new line records the balance
that replaced the wrong one, or that it was withdrawn.

Read-only by default, and it prints counts only.

    python -m src.bots.amortizer_notice_date_repair                      # dry run, both tables, first 10,000 rows of each
    python -m src.bots.amortizer_notice_date_repair --table homeowner_requests_staging --after <id>   # the next window
    python -m src.bots.amortizer_notice_date_repair --write               # apply, same window rules
    python -m src.bots.amortizer_notice_date_repair --write --max-writes 20

Reads are small and keyed: ids by primary key, then three short text fields
of the estimate for 100 ids at a time, then the whole row only for the few
that match. Nothing is filtered inside a JSON column by the database. A run
stops after --max-scan rows per table and prints where to resume ("next").
Each write is conditional on the estimate, and the balance when it is being
changed, still being what was read, so a row another job touched meanwhile is
skipped and counted. A second run over a repaired window plans nothing.
"""
from __future__ import annotations

import argparse
import json
from collections import Counter
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from ._base import _supabase
from ._pilot_review import label_dates_the_loan
from ._provenance import record_field
from ._slim_read import STAGING, full_rows
from .mortgage_amortizer_bot import PROMOTE_SOURCES, RECORDED_DOT, _to_float, build_estimate, provenance_metadata

LIVE = "homeowner_requests"
TABLES = (STAGING, LIVE)
KEY = "mortgage_balance_amortized"
NOTE_KEY = "mortgage_balance_amortized_repair"
CARD_METHOD = "recorded_dot+"
REASON = "aged_from_notice_publication_date"
_AMORT = f"phone_metadata->{KEY}->>"
PROBE = f"id,am_source:{_AMORT}source,am_method:{_AMORT}method,am_label:{_AMORT}source_label"
FULL = "id,phone_metadata,mortgage_balance,property_value,raw_payload"


def aged_from_notice(estimate: Any) -> bool:
    """True when a stored estimate was built from a review card entry whose
    date is not the loan's. Judged from the estimate's own source, method
    and label, so it holds whatever the card says today."""
    if not isinstance(estimate, dict) or estimate.get("source") != RECORDED_DOT:
        return False
    if not str(estimate.get("method") or "").startswith(CARD_METHOD):
        return False
    return not label_dates_the_loan(estimate.get("source_label"))


def plan_row(row: Dict[str, Any], now: str) -> Optional[Dict[str, Any]]:
    """What to do with one full row, or None when it is not affected.
    Pure: no reads, no writes."""
    pm = row.get("phone_metadata")
    previous = pm.get(KEY) if isinstance(pm, dict) else None
    if not aged_from_notice(previous):
        return None
    old_balance = _to_float(previous.get("current_balance"))
    held = _to_float(row.get("mortgage_balance"))
    # The same test the amortizer uses for "the column still holds my figure".
    column_is_ours = old_balance is not None and held is not None and held == round(old_balance)
    built = build_estimate(pm, row.get("raw_payload"), row.get("property_value"))
    note = {"repaired_at": now, "reason": REASON, "previous_balance": old_balance,
            "previous_dated": previous.get("loan_date"), "previous_label": previous.get("source_label")}
    plan: Dict[str, Any] = {"id": row["id"], "previous": previous, "held": row.get("mortgage_balance"),
                            "column_is_ours": column_is_ours, "origination": None}
    if built is None:
        plan.update(action="clear", estimate=None, balance=None, note={**note, "action": "cleared"})
        return plan
    origination, estimate, balance = built
    promote = estimate["confidence"] >= 0.65 and origination["source"] in PROMOTE_SOURCES
    plan.update(action="recompute", estimate=estimate, origination=origination,
                balance=int(round(balance)) if promote else None,
                note={**note, "action": "recomputed", "now_from": origination["source"]})
    return plan


def apply_plan(client, table: str, plan: Dict[str, Any]) -> bool:
    """One conditional write. False when the row changed since it was read."""
    # The whole phone_metadata is written, so take it as it stands this moment
    # and change only our two keys: another bot's key written since the scan
    # is carried, not overwritten.
    fresh = full_rows(client, table, "id,phone_metadata,mortgage_balance", [plan["id"]]).get(plan["id"])
    pm = fresh.get("phone_metadata") if fresh else None
    stamp = plan["previous"].get("computed_at")
    if not stamp or not isinstance(pm, dict) or pm.get(KEY) != plan["previous"]:
        return False
    if plan["column_is_ours"] and _to_float(fresh.get("mortgage_balance")) != _to_float(plan["held"]):
        return False
    pm = dict(pm)
    if plan["estimate"] is None:
        pm.pop(KEY, None)
    else:
        pm[KEY] = plan["estimate"]
    pm[NOTE_KEY] = plan["note"]
    update: Dict[str, Any] = {"phone_metadata": pm}
    if plan["column_is_ours"]:
        update["mortgage_balance"] = plan["balance"]
    q = client.table(table).update(update).eq("id", plan["id"])
    # The estimate must still be the one that was read...
    q = q.eq(_AMORT + "computed_at", stamp)
    q = q.eq(_AMORT + "source", RECORDED_DOT)
    # ...and so must the balance, when it is about to be replaced.
    if plan["column_is_ours"]:
        q = q.eq("mortgage_balance", plan["held"])
    if not (getattr(q.execute(), "data", None) or []):
        return False
    if table == LIVE and plan["column_is_ours"]:
        if plan["balance"] is not None:
            record_field(client, plan["id"], "mortgage_balance", plan["balance"],
                         "amortized:" + plan["origination"]["source"], confidence=plan["estimate"]["confidence"],
                         metadata=provenance_metadata(plan["origination"]))
        else:
            # The latest history line for this field would otherwise still be
            # the wrong figure. A line with no value says it was withdrawn.
            record_field(client, plan["id"], "mortgage_balance", None, "amortized:" + RECORDED_DOT,
                         confidence=0.0, metadata={"withdrawn": REASON})
    return True


def _ids(client, table: str, after: Optional[str], limit: int) -> List[str]:
    q = client.table(table).select("id").order("id").limit(limit)
    if after:
        q = q.gt("id", after)
    return [r["id"] for r in (q.execute().data or [])]


def _settle(client, table: str, ids: List[str], now: str, write: bool, budget: Dict[str, int], counts: Counter) -> bool:
    """Probe up to 100 ids and settle the affected ones. False when the
    write limit stopped it before the end of the batch."""
    probe = client.table(table).select(PROBE).in_("id", ids).execute().data or []
    hits = [r["id"] for r in probe if aged_from_notice(
        {"source": r.get("am_source"), "method": r.get("am_method"), "source_label": r.get("am_label")})]
    rows = full_rows(client, table, FULL, hits) if hits else {}
    finished = True
    for row_id in hits:
        plan = plan_row(rows[row_id], now) if row_id in rows else None
        if plan is None:
            continue
        counts["affected"] += 1
        counts[plan["action"]] += 1
        counts["column_changes" if plan["column_is_ours"] else "column_left"] += 1
        if not write:
            continue
        if budget["left"] <= 0:
            counts["not_written_limit_reached"] += 1
            finished = False
        elif apply_plan(client, table, plan):
            counts["written"] += 1
            budget["left"] -= 1
        else:
            counts["skipped_changed_since_read"] += 1
    return finished


def run(write: bool = False, tables=TABLES, after: Optional[str] = None, max_scan: int = 10000,
        max_writes: int = 100, client=None) -> Dict[str, Any]:
    client = client or _supabase()
    if client is None:
        return {"status": "no_supabase"}
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    result: Dict[str, Any] = {"status": "ok", "write": write, "tables": {}}
    budget = {"left": max_writes}
    for table in tables:
        counts: Counter = Counter()
        cursor, complete, halted = after, False, False
        while counts["scanned"] < max_scan and not halted:
            want = min(1000, max_scan - counts["scanned"])
            page = _ids(client, table, cursor, want)
            for start in range(0, len(page), 100):
                part = page[start:start + 100]
                if not _settle(client, table, part, now, write, budget, counts):
                    # The cursor stays before this batch: its repaired rows no
                    # longer match, the ones left unwritten still do.
                    halted = True
                    break
                counts["scanned"] += len(part)
                cursor = part[-1]
            if len(page) < want:
                complete = not halted
                break
        result["tables"][table] = {**dict(counts), "complete": complete,
                                   "next": None if complete else {"table": table, "after": cursor}}
        if not complete:
            # One window at a time: the cursor is a position in this table.
            break
        after = None
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--write", action="store_true", help="apply the repair (default: dry run, counts only)")
    parser.add_argument("--table", choices=TABLES, help="one table only (default: staging, then live)")
    parser.add_argument("--after", help="resume after this row id (use with --table; printed as 'next')")
    parser.add_argument("--max-scan", type=int, default=10000, help="rows to look at per table in this run")
    parser.add_argument("--max-writes", type=int, default=100, help="rows to change in this run")
    args = parser.parse_args()
    if args.after and not args.table:
        parser.error("--after needs --table: a row id is a position in one table")
    print(json.dumps(run(write=args.write, tables=(args.table,) if args.table else TABLES, after=args.after,
                         max_scan=args.max_scan, max_writes=args.max_writes), indent=1, default=str))
