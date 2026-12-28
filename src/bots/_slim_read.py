"""Light columns first, the heavy JSON only for the rows that need it.

The staging table is about 50,000 rows at roughly 1 KB of raw_payload and
1 KB of phone_metadata each. A bot that selects both for every row downloads
over 100 MB to act on a handful. The pattern here: scan the same window with
plain columns and the few JSON paths the decision reads, then fetch the full
object by id for the rows that will actually be worked.
"""
from __future__ import annotations

from typing import Any, Dict, Iterable, Optional

STAGING = "homeowner_requests_staging"


def in_play(row: Dict[str, Any]) -> bool:
    """False for a rejected staging row. Live rows carry no staging_status."""
    return row.get("staging_status") != "rejected"


def live_only(query):
    """The same rule as in_play(), applied by the database: rejected staging
    rows are not sent at all. A row with no status stays in, as in_play()
    keeps it (a plain neq would drop it). Add it only where every rejected
    row was already discarded by the code that reads the result, and only
    to a scan that reads to the end: on a scan that stops after N rows it
    would change which rows the run reaches."""
    return query.or_("staging_status.is.null,staging_status.neq.rejected")


def full_rows(client, table: str, columns: str, ids: Iterable[str], batch: int = 100) -> Dict[str, Dict[str, Any]]:
    """{id: row} with `columns`, read in small batches by primary key."""
    ids = list(ids)
    out: Dict[str, Dict[str, Any]] = {}
    for start in range(0, len(ids), batch):
        page = client.table(table).select(columns).in_("id", ids[start:start + batch]).execute().data or []
        out.update((r["id"], r) for r in page)
    return out


def phone_metadata_now(client, table: str, row_id: str) -> Optional[Dict[str, Any]]:
    """The whole phone_metadata of one row as it stands now, for a bot whose
    scan carried only its own key and that is about to merge and write.
    {} when the column is empty, None when the row no longer exists."""
    row = full_rows(client, table, "id,phone_metadata", [row_id]).get(row_id)
    if row is None:
        return None
    meta = row.get("phone_metadata")
    return meta if isinstance(meta, dict) else {}


def paths(column: str, keys: Iterable[str], prefix: str) -> str:
    """Select-list entries "<prefix><key>:<column>-><key>" for each key."""
    return ",".join(f"{prefix}{k}:{column}->{k}" for k in keys)


def unpack(row: Dict[str, Any], keys: Iterable[str], prefix: str) -> Dict[str, Any]:
    """Pop the aliased paths off `row` and return them as the object they
    came from. A key that is absent or JSON null in the database is absent
    here, which is what `obj.get(key)` returned for it before."""
    out: Dict[str, Any] = {}
    for k in keys:
        value = row.pop(prefix + k, None)
        if value is not None:
            out[k] = value
    return out


def bounded_candidates(client, table, columns, predicate, *, name, max_rows=150, page_size=250, max_pages=8, state_dir=None, priority_dates=False):
    """Primary-key scans only; rotate bounded windows, filter locally, never hide read failures.

    Progress is a candidate-scan cursor, not a claim that matching work completed.
    A full cycle revisits failures and changed records. No record is deleted.
    """
    import json
    from pathlib import Path
    import time
    root = Path(state_dir or "data/candidate_cursors")
    root.mkdir(parents=True, exist_ok=True)
    path = root / (name + "-" + table + ".json")
    after = json.loads(path.read_text()).get("after") if path.exists() else None
    start = time.monotonic()
    selected, read, byte_count, pages = [], 0, 0, 0
    if priority_dates and table == STAGING:
        from datetime import date, timedelta
        priority = (client.table(table).select(columns).is_("property_value", "null")
                    .neq("staging_status", "rejected").gte("trustee_sale_date", date.today().isoformat())
                    .lte("trustee_sale_date", (date.today() + timedelta(days=30)).isoformat())
                    .order("trustee_sale_date").limit(page_size).execute().data or [])
        pages += 1
        read += len(priority)
        byte_count += len(json.dumps(priority, default=str).encode())
        selected.extend(r for r in priority if in_play(r) and predicate(r))
        selected = selected[:max(1, max_rows // 2)]
    selected_ids = {r["id"] for r in selected}
    for _ in range(max_pages):
        q = client.table(table).select(columns).order("id").limit(page_size)
        if after:
            q = q.gt("id", after)
        page = q.execute().data or []
        pages += 1
        read += len(page)
        byte_count += len(json.dumps(page, default=str).encode())
        if not page:
            after = None
            break
        for row in page:
            if after and row["id"] <= after:
                raise RuntimeError("Candidate cursor did not advance")
            after = row["id"]
            if row["id"] not in selected_ids and in_play(row) and predicate(row):
                selected.append(row)
                selected_ids.add(row["id"])
            if len(selected) >= max_rows:
                break
        if len(selected) >= max_rows:
            break
        if len(page) < page_size:
            after = None
            break
    # No checkpoint is advanced if any page throws.
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps({"after": after}))
    temp.replace(path)
    metrics = {"reader": name, "table": table, "rows": read, "pages": pages,
               "json_bytes": byte_count, "selected": len(selected), "seconds": round(time.monotonic() - start, 3),
               "cycle_complete": after is None}
    report = Path("out/reports/candidate_reads.jsonl")
    report.parent.mkdir(parents=True, exist_ok=True)
    with report.open("a", encoding="utf-8") as f:
        f.write(json.dumps(metrics) + "\n")
    print("[candidate_read] " + json.dumps(metrics))
    return selected
