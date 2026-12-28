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


def _save_cursor(path, after, **counts):
    import json
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps({"after": after, **counts}))
    temp.replace(path)


def _cycle_counts(base, last, passed, at_end):
    """What the cursor file says about the pass through the table, so the
    CRM can show how far a scanner has walked without counting the table.

    cycle_rows: rows the cursor has passed since it last stood at the start.
    None when that was not counted from the start (a cursor file written
    before these counts existed): a part count would read as a small table.
    last_cycle_rows: how many rows the last pass counted end to end.
    """
    if at_end:
        return {"cycle_rows": 0, "last_cycle_rows": last if base is None else base + passed}
    return {"cycle_rows": None if base is None else base + passed, "last_cycle_rows": last}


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
    saved = json.loads(path.read_text()) if path.exists() else {}
    after = saved.get("after")
    began_after = after
    # Counted from the start of the table, or not counted at all.
    base = saved.get("cycle_rows", 0 if after is None else None)
    last_total = saved.get("last_cycle_rows")
    passed_ids = []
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
            passed_ids.append(after)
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
        _save_cursor(path, after, **_cycle_counts(base, last_total, len(passed_ids), after is None))
    else:
        hold.update(path=path, start=began_after, after=after, ids=passed_ids, base=base,
                    last_total=last_total, read=read)
    metrics = {"reader": name, "table": table, "rows": read, "pages": pages,
               "json_bytes": byte_count, "selected": len(selected), "seconds": round(time.monotonic() - start, 3),
               "cycle_complete": after is None}
    report = Path("out/reports/candidate_reads.jsonl")
    report.parent.mkdir(parents=True, exist_ok=True)
    with report.open("a", encoding="utf-8") as f:
        f.write(json.dumps(metrics) + "\n")
    print("[candidate_read] " + json.dumps(metrics))
    return selected


RECENT_HOURS = 48
RECENT_ROWS = 500          # new leads a reader takes first, a run, at most
# The new-lead pass asks for rows by staged_at. Without the index on
# (staged_at, id) that is a read of the whole table, so the pass stays off
# until the operator says the index is in place.
RECENT_SWITCH = "FALCO_NEW_LEAD_LANE"

# {reader name: how far its staging window got this run}. Ids and counts
# only. BotBase._report_health saves it with the run (notes.scan) and the
# CRM's Data health page reads it from there.
SCAN_STATS: Dict[str, Dict[str, Any]] = {}


def recent_lane_on() -> bool:
    import os
    return os.environ.get(RECENT_SWITCH, "").strip() == "1"


def _when(text):
    from datetime import datetime
    try:
        at = datetime.fromisoformat(str(text).replace("Z", "+00:00"))
    except ValueError:
        return None
    return at if at.tzinfo else None


class _RecentPass:
    """Staging rows staged in the last RECENT_HOURS that this reader has not
    been handed yet, oldest first, at most `limit` of them.

    Its own small cursor (the staged_at and id of the last row finished), so
    a row the reader could do nothing with is not read again every run and a
    busy day is worked through in order. The rotation cursor is not touched:
    these rows are met again when the rotation reaches them, like any other.
    Two reads at most, both on (staged_at, id).
    """

    def __init__(self, client, table, columns, predicate, *, name, limit, refine=None, state_dir=None):
        import json
        from datetime import datetime, timedelta, timezone
        from pathlib import Path
        root = Path(state_dir or "data/candidate_cursors")
        root.mkdir(parents=True, exist_ok=True)
        self.path = root / f"{name}-{table}-recent.json"
        saved = json.loads(self.path.read_text()) if self.path.exists() else {}
        cutoff = datetime.now(timezone.utc) - timedelta(hours=RECENT_HOURS)
        at, last_id = saved.get("staged_at"), saved.get("id")
        seen = _when(at) if at and last_id else None
        if seen is None or seen < cutoff:
            at = last_id = None

        def ask(shape, n):
            q = client.table(table).select(columns + ", staged_at")
            if refine:
                q = refine(q)
            return shape(q).limit(n).execute().data or []

        page = []
        if at:
            # Rows staged in one insert share a timestamp to the microsecond:
            # finish that timestamp by id before moving to later ones.
            page = ask(lambda q: q.eq("staged_at", at).gt("id", last_id).order("id"), limit)
        if len(page) < limit:
            later = (lambda q: q.gt("staged_at", at)) if at else (lambda q: q.gte("staged_at", cutoff.isoformat()))
            page += ask(lambda q: later(q).order("staged_at").order("id"), limit - len(page))
        self.read = len(page)
        self.rows, self.marks, self._place = [], {}, {}
        self.last = self.reached = None
        self.passed = 0
        for place, row in enumerate(page, 1):
            self.last = (row.pop("staged_at", None), row["id"])
            if in_play(row) and predicate(row):
                self.rows.append(row)
                self.marks[row["id"]], self._place[row["id"]] = self.last, place

    def done(self, row_id):
        self.reached, self.passed = self.marks[row_id], self._place[row_id]

    def finish(self):
        if self.last:
            self.reached, self.passed = self.last, self.read

    def save(self):
        if self.reached and self.reached[0]:
            import json
            temp = self.path.with_suffix(".tmp")
            temp.write_text(json.dumps({"staged_at": self.reached[0], "id": self.reached[1]}))
            temp.replace(self.path)


class WorkWindow:
    """bounded_candidates for a reader that writes to the rows it is handed.

    Same windows and the same cursor file. The difference is when the cursor
    moves: only past rows the caller has finished, saved every `every` rows
    and at the end. A run stopped part way (the runner's per-bot cap, the
    caller's own write cap, a crash) starts the next run at the first
    unfinished row instead of skipping the rest of its window until the
    next cycle. Iterate it, or walk .rows in order and call done() and
    finish().

    recent_rows: on staging, hand out up to this many rows staged in the
    last 48 hours first (_RecentPass), so a new lead does not wait a whole
    cycle. They count against the same budget: the rotation reads that many
    fewer rows this run, and never more than half the budget goes to new
    leads, so the rotation always moves. A row handed out there is left out
    of this run's rotation rows.
    """

    def __init__(self, client, table, columns, predicate, *, every=250, recent_rows=RECENT_ROWS, **kw):
        self._hold: Dict[str, Any] = {}
        self._name, self._staging = kw["name"], table == STAGING
        self._recent = None
        if self._staging:
            SCAN_STATS.pop(self._name, None)
        pages = kw.get("max_pages", 8)
        budget = kw.get("page_size", 250) * pages
        limit = min(recent_rows, budget // 2)
        if self._staging and limit > 0:
            if not recent_lane_on():
                print(f"[candidate_read] {self._name}: new-lead pass is off ({RECENT_SWITCH} is not 1)")
            else:
                try:
                    self._recent = _RecentPass(client, table, columns, predicate, name=self._name, limit=limit,
                                               refine=kw.get("refine"), state_dir=kw.get("state_dir"))
                except Exception as e:
                    # The rotation still runs and reaches these rows in turn.
                    print(f"[candidate_read] {self._name}: new-lead pass not read ({type(e).__name__})")
        first = self._recent.rows if self._recent else []
        if self._recent and self._recent.read:
            left = budget - self._recent.read
            kw["page_size"], kw["max_pages"] = (left // pages, pages) if left >= pages else (left, 1)
            kw["max_rows"] = max(1, kw.get("max_rows", 150) - len(first))
            taken, rule = set(self._recent.marks), predicate
            predicate = lambda r: r["id"] not in taken and rule(r)  # noqa: E731
        self.rows = first + bounded_candidates(client, table, columns, predicate, hold=self._hold, **kw)
        self.reached = self._hold["start"]
        self._every, self._done, self._finished = every, 0, False
        self._note(0, False)

    def __len__(self):
        return len(self.rows)

    def __iter__(self):
        for row in self.rows:
            yield row
            self.done(row["id"])
        self.finish()

    def done(self, row_id):
        """The caller has finished this row (asked for the next one)."""
        if self._recent and row_id in self._recent.marks:
            self._recent.done(row_id)
        else:
            if self._recent:
                self._recent.finish()       # every new-lead row came before this one
            self.reached = row_id
        self._done += 1
        if self._done % self._every == 0:
            self.save()

    def finish(self):
        """Every row handed out is finished: move to where the scan ended
        (the start of the table again when it reached the end)."""
        if self._recent:
            self._recent.finish()
        self.reached, self._finished = self._hold["after"], True
        self.save()

    def save(self):
        from bisect import bisect_right
        ids = self._hold["ids"]
        passed = len(ids) if self._finished else (bisect_right(ids, self.reached) if self.reached else 0)
        at_end = self._finished and self._hold["after"] is None
        _save_cursor(self._hold["path"], self.reached,
                     **_cycle_counts(self._hold["base"], self._hold["last_total"], passed, at_end))
        if self._recent:
            self._recent.save()
        self._note(passed, at_end)

    def _note(self, passed, at_end):
        if not self._staging:
            return
        counts = _cycle_counts(self._hold["base"], self._hold["last_total"], passed, at_end)
        SCAN_STATS[self._name] = {
            "after": self.reached, "at_end": at_end, "read": self._hold["read"], "passed": passed, **counts,
            "new_read": self._recent.read if self._recent else 0,
            "new_passed": self._recent.passed if self._recent else 0,
        }


def window_pages(budget, page=1000):
    """(page_size, max_pages) that read at most `budget` rows a run."""
    size = max(1, min(page, budget))
    return size, max(1, budget // size)
