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
    row was already discarded by the code that reads the result. On a scan
    that stops after N rows it changes which rows the run reaches: the N
    rows are all live ones, so anything the caller does per row must be
    capped by something other than the size of the scan (bounded_candidates
    caps it with max_rows)."""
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


def _save_cursor(path, after):
    import json
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps({"after": after}))
    temp.replace(path)


def bounded_candidates(client, table, columns, predicate, *, name, max_rows=150, page_size=250, max_pages=8, state_dir=None, priority_dates=False, refine=None, hold=None):
    """Primary-key scans only; rotate bounded windows, filter locally, never hide read failures.

    Progress is a candidate-scan cursor, not a claim that matching work completed.
    A full cycle revisits failures and changed records. No record is deleted.

    refine: applied to each window query (live_only, a not-null filter), so
    the pages hold only rows the caller can use. max_rows still caps what is
    returned. hold: a dict that receives the cursor file, where this window
    started and where it ended, in place of saving the cursor (WorkWindow).
    """
    import json
    from pathlib import Path
    import time
    root = Path(state_dir or "data/candidate_cursors")
    root.mkdir(parents=True, exist_ok=True)
    path = root / (name + "-" + table + ".json")
    after = json.loads(path.read_text()).get("after") if path.exists() else None
    began_after = after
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
        if refine:
            q = refine(q)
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
    if hold is None:
        _save_cursor(path, after)
    else:
        hold.update(path=path, start=began_after, after=after)
    metrics = {"reader": name, "table": table, "rows": read, "pages": pages,
               "json_bytes": byte_count, "selected": len(selected), "seconds": round(time.monotonic() - start, 3),
               "cycle_complete": after is None}
    report = Path("out/reports/candidate_reads.jsonl")
    report.parent.mkdir(parents=True, exist_ok=True)
    with report.open("a", encoding="utf-8") as f:
        f.write(json.dumps(metrics) + "\n")
    print("[candidate_read] " + json.dumps(metrics))
    return selected


class WorkWindow:
    """bounded_candidates for a reader that writes to the rows it is handed.

    Same windows and the same cursor file. The difference is when the cursor
    moves: only past rows the caller has finished, saved every `every` rows
    and at the end. A run stopped part way (the runner's per-bot cap, the
    caller's own write cap, a crash) starts the next run at the first
    unfinished row instead of skipping the rest of its window until the
    next cycle. Iterate it, or walk .rows and call done() and finish().
    """

    def __init__(self, client, table, columns, predicate, *, every=250, **kw):
        self._hold: Dict[str, Any] = {}
        self.rows = bounded_candidates(client, table, columns, predicate, hold=self._hold, **kw)
        self.reached = self._hold["start"]
        self._every, self._done = every, 0

    def __len__(self):
        return len(self.rows)

    def __iter__(self):
        for row in self.rows:
            yield row
            self.done(row["id"])
        self.finish()

    def done(self, row_id):
        """The caller has finished this row (asked for the next one)."""
        self.reached = row_id
        self._done += 1
        if self._done % self._every == 0:
            self.save()

    def finish(self):
        """Every row handed out is finished: move to where the scan ended
        (the start of the table again when it reached the end)."""
        self.reached = self._hold["after"]
        self.save()

    def save(self):
        _save_cursor(self._hold["path"], self.reached)


def window_pages(budget, page=1000):
    """(page_size, max_pages) that read at most `budget` rows a run."""
    size = max(1, min(page, budget))
    return size, max(1, budget // size)
