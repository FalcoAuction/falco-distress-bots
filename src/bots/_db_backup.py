"""Weekly database backup: the export, the files and the storage bucket.

The Supabase project has no automatic backups, and no database password is
held anywhere a job can use, so this reads every table through the REST API
with the service key. The site's backup_manifest() function says what
exists (tables, columns, keys, row estimates, and the schema a table export
cannot hold). The restore drill is in _db_backup_drill.py; the command that
ties them together is db_backup.py.

The database is a small shared instance, so the export is gentle: one request
at a time, a page of rows per request ordered by the table's key, a pause
between pages, backoff on errors and a hard stop when errors repeat.

Nothing here prints a row. Job logs are public: table names, counts, sizes
and error codes only. A server's own error text can quote a value, so it is
never printed either.

It is not a single snapshot. Tables are read one after another while the
pipeline may be writing, so a row added behind the reader is missed until
next week, and rows in two tables may not agree with each other.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import re
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple
from urllib.parse import quote

BUCKET = "db-backups"
RUNS = "runs"
MANIFEST = "manifest.json"
PAGE_ROWS = 500
MIN_PAGE_ROWS = 25
PAGE_SLEEP = 0.25
MAX_PAGES = 20000                    # a reader that never reaches the end is stopped
PART_BYTES = 20 * 1024 * 1024        # Supabase Free storage rejects files over 50 MB
KEYLESS_MAX_ROWS = 20000             # a table with no key is only read whole when small
ATTEMPTS = 4
HARD_STOP_FAILURES = 12              # failed requests in a row before the run gives up
KEEP_RUNS = 4
BUCKET_LIMIT_BYTES = 800 * 1024 * 1024   # the Free plan holds 1 GB
STAMP = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{6}Z$")
MARKERS = {"COMPLETE.ok.json": "ok", "COMPLETE.partial.json": "partial"}
_RETRY_STATUS = {408, 425, 429}
_SIMPLE_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_CODE = re.compile(r"^[A-Za-z0-9_]{1,16}$")
# Column types whose values cannot be put in order through the REST API.
_UNORDERED = re.compile(r"^(json|jsonb|xml|point|line|lseg|box|path|polygon|circle)\b")


class BackupError(Exception):
    """Something this run cannot get past. The message is safe to log."""


class BackupStop(BackupError):
    """Too many failed requests in a row: stop asking the database."""


class RawNumber(str):
    """A JSON number that is not a whole number, kept as it was written."""


class Rest:
    """One request at a time to the project's REST and Storage APIs.

    `http(method, url, headers=, params=, data=, timeout=)` returns an object
    with status_code, content (bytes) and headers; requests.Session.request by
    default, a fake in tests.
    """

    def __init__(self, url: str, key: str, http: Optional[Callable[..., Any]] = None,
                 sleep: Callable[[float], None] = time.sleep, log: Callable[[str], None] = print):
        self.base = url.rstrip("/")
        self._key = key
        if http is None:
            import requests
            http = requests.Session().request
        self._http, self._sleep, self._log = http, sleep, log
        self.failures_in_a_row = 0
        self.requests = 0

    def call(self, method: str, path: str, *, params: Optional[Dict[str, str]] = None, body: Any = None,
             data: Optional[Callable[[], Any]] = None, headers: Optional[Dict[str, str]] = None, timeout: int = 120) -> Any:
        """The response, after retrying what may pass (network errors, 429 and
        5xx). Any other status is returned for the caller to judge. `data` is
        a function so a retry sends a fresh body."""
        sent = {"apikey": self._key, "Authorization": f"Bearer {self._key}", **(headers or {})}
        if body is not None:
            sent["Content-Type"] = "application/json"
        last: Any = None
        for attempt in range(ATTEMPTS):
            if attempt:
                self._sleep(_wait_seconds(last, attempt))
            self.requests += 1
            payload = json.dumps(body).encode("utf-8") if body is not None else (data() if data else None)
            try:
                last = self._http(method, self.base + path, headers=sent, params=params, data=payload, timeout=timeout)
            except Exception as e:  # the text of a network error can hold the address
                last = None
                self._log(f"[backup] request failed: {type(e).__name__}")
            finally:
                if hasattr(payload, "close"):
                    payload.close()
            if last is not None and last.status_code not in _RETRY_STATUS and last.status_code < 500:
                self.failures_in_a_row = 0
                return last
            self.failures_in_a_row += 1
            if self.failures_in_a_row >= HARD_STOP_FAILURES:
                raise BackupStop(f"{self.failures_in_a_row} requests failed in a row")
        if last is None:
            raise BackupError("the server could not be reached")
        return last


def _wait_seconds(last: Any, attempt: int) -> float:
    try:
        asked = float((last.headers or {}).get("Retry-After", ""))
        return max(1.0, min(asked, 60.0))
    except Exception:
        return float(2 ** attempt)


def text_of(response: Any) -> str:
    return (response.content or b"").decode("utf-8")


def error_code(response: Any) -> str:
    """HTTP status and the server's short error code. Never its message."""
    code = ""
    try:
        found = json.loads(text_of(response))
        code = str(found.get("code") or found.get("statusCode") or found.get("error") or "") if isinstance(found, dict) else ""
    except Exception:
        pass
    return f"HTTP {response.status_code}" + (f" {code}" if _CODE.match(code) else "")


# ── The manifest ────────────────────────────────────────────────────────────

def fetch_manifest(rest: Rest) -> Optional[Dict[str, Any]]:
    """What the database holds, or None when the site's migration that adds
    backup_manifest() has not been applied."""
    res = rest.call("POST", "/rest/v1/rpc/backup_manifest", body={})
    if res.status_code == 404 and "PGRST202" in error_code(res):
        return None
    if res.status_code != 200:
        raise BackupError(f"backup_manifest: {error_code(res)}")
    found = json.loads(text_of(res))
    if not isinstance(found, dict) or not isinstance(found.get("tables"), list):
        raise BackupError("backup_manifest: unexpected answer")
    return found


def row_key(table: Dict[str, Any]) -> List[str]:
    """Columns that put the table's rows in one fixed order: the primary key,
    else a unique index whose columns cannot be null."""
    return list(table.get("primary_key") or (table.get("unique_keys") or [[]])[0])


# ── Reading rows ────────────────────────────────────────────────────────────

_DECODER = json.JSONDecoder(parse_float=RawNumber)
_WS = " \t\n\r"


def split_rows(text: str) -> List[Tuple[str, Dict[str, Any]]]:
    """A PostgREST answer as (the row's own text, the row). The text is kept
    as sent, so a long number or a decimal is stored exactly as the database
    wrote it instead of passing through Python's float."""
    i, n = 0, len(text)

    def skip(at: int) -> int:
        while at < n and text[at] in _WS:
            at += 1
        return at

    i = skip(i)
    if i >= n or text[i] != "[":
        raise ValueError("not a list of rows")
    i = skip(i + 1)
    out: List[Tuple[str, Dict[str, Any]]] = []
    while i < n and text[i] != "]":
        row, end = _DECODER.raw_decode(text, i)
        if not isinstance(row, dict):
            raise ValueError("a row is not an object")
        out.append((text[i:end], row))
        i = skip(end)
        if i < n and text[i] == ",":
            i = skip(i + 1)
        elif i >= n or text[i] != "]":
            raise ValueError("rows are not separated")
    if i >= n:
        raise ValueError("the list of rows is cut short")
    return out


def key_text(value: Any) -> str:
    """A key value as the database prints it in JSON. The restore drill builds
    the same text with to_json(column) #>> '{}'."""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (str, int)):
        return str(value)
    raise BackupError("a key value is not a plain value")


def key_part(values: Iterable[str]) -> int:
    """One row's share of the key checksum. Rows are summed, so the order they
    arrive in does not matter. _db_backup_drill.CHECK_SQL is the same sum."""
    return int(hashlib.md5("\x1f".join(values).encode("utf-8")).hexdigest()[:15], 16)


def _name(column: str) -> str:
    if _SIMPLE_NAME.match(column):
        return column
    return '"' + column.replace("\\", "\\\\").replace('"', '\\"') + '"'


def _value(text: str) -> str:
    return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'


def after_key(key: List[str], last: List[str]) -> Dict[str, str]:
    """The filter for "rows after this key", for a key of any width."""
    if len(key) == 1:
        return {_name(key[0]): f"gt.{last[0]}"}
    terms = []
    for i, column in enumerate(key):
        same = [f"{_name(c)}.eq.{_value(v)}" for c, v in zip(key[:i], last[:i])]
        step = f"{_name(column)}.gt.{_value(last[i])}"
        terms.append(f"and({','.join(same + [step])})" if same else step)
    return {"or": f"({','.join(terms)})"}


def _total(response: Any) -> Optional[int]:
    """The row count from Content-Range ("0-24/25" or "*/0")."""
    found = re.search(r"/(\d+)$", str((response.headers or {}).get("Content-Range", "")))
    return int(found.group(1)) if found else None


class PartWriter:
    """Rows as gzip NDJSON, cut into parts of about `part_bytes` each."""

    def __init__(self, folder: Path, stem: str, part_bytes: int = PART_BYTES):
        self.folder, self.stem, self.part_bytes = folder, stem, part_bytes
        self.flush_every = max(1, min(1024 * 1024, part_bytes // 4))
        self.parts: List[Dict[str, Any]] = []
        self.rows = 0
        self.plain_bytes = 0
        self._raw = self._gz = None
        self._part_rows = self._unflushed = 0

    def add(self, line: str) -> None:
        # A line end can only sit between JSON tokens, never inside a string.
        data = line.replace("\n", " ").replace("\r", " ").encode("utf-8") + b"\n"
        if self._gz is None:
            path = self.folder / f"{self.stem}.part{len(self.parts) + 1:04d}.ndjson.gz"
            self._raw = open(path, "wb")
            self._gz = gzip.GzipFile(filename="", fileobj=self._raw, mode="wb", mtime=0)
            self._path = path
        self._gz.write(data)
        self.rows += 1
        self._part_rows += 1
        self.plain_bytes += len(data)
        self._unflushed += len(data)
        if self._unflushed >= self.flush_every:
            self._gz.flush()
            self._unflushed = 0
            if self._raw.tell() >= self.part_bytes:
                self._finish_part()

    def _finish_part(self) -> None:
        self._gz.close()
        self._raw.close()
        self.parts.append({"file": self._path.name, "rows": self._part_rows, "bytes": self._path.stat().st_size, "sha256": sha256_file(self._path)})
        self._raw = self._gz = None
        self._part_rows = self._unflushed = 0

    def close(self) -> List[Dict[str, Any]]:
        if self._gz is not None:
            self._finish_part()
        return self.parts

    def abort(self) -> None:
        """Remove everything written for this table."""
        if self._gz is not None:
            self._gz.close()
            self._raw.close()
            self._raw = self._gz = None
        for path in self.folder.glob(f"{self.stem}.part*.ndjson.gz"):
            path.unlink()
        self.parts, self.rows, self.plain_bytes, self._part_rows, self._unflushed = [], 0, 0, 0, 0


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


class _Skip(Exception):
    """This table cannot be read safely. The message is safe to log."""


@dataclass
class Exporter:
    rest: Rest
    folder: Path
    page_rows: int = PAGE_ROWS
    page_sleep: float = PAGE_SLEEP
    part_bytes: int = PART_BYTES
    whole_rows: int = 1000           # the most rows one request may return
    sleep: Callable[[float], None] = time.sleep
    log: Callable[[str], None] = print
    pages: int = field(default=0, init=False)

    def _page(self, name: str, params: Dict[str, str], headers: Optional[Dict[str, str]] = None) -> Tuple[List[Tuple[str, Dict[str, Any]]], Any]:
        """One page of one table, asking for fewer rows when a full page fails
        (a wide table can outrun the server's time limit)."""
        limit = int(params["limit"])
        while True:
            if self.pages:
                self.sleep(self.page_sleep)
            self.pages += 1
            res = self.rest.call("GET", f"/rest/v1/{quote(name, safe='')}", params={**params, "limit": str(limit)}, headers=headers)
            if res.status_code in (200, 206):
                try:
                    return split_rows(text_of(res)), res
                except ValueError:
                    raise _Skip("an answer could not be read as rows")
            if res.status_code >= 500 and limit > MIN_PAGE_ROWS:
                limit = max(MIN_PAGE_ROWS, limit // 4)
                self.log(f"[backup] {name}: {error_code(res)}, asking for {limit} rows a page")
                continue
            raise _Skip(error_code(res))

    def _by_key(self, name: str, key: List[str], out: PartWriter) -> int:
        """Rows in key order, each page starting after the last key seen. The
        end is an empty page, not a short one: a server may cap a page below
        what was asked. A row added ahead of the reader is picked up; one added
        behind it waits for the next run."""
        order = ",".join(f"{_name(c)}.asc" for c in key)
        last: Optional[List[str]] = None
        checksum = 0
        for _ in range(MAX_PAGES):
            params = {"select": "*", "order": order, "limit": str(self.page_rows)}
            if last is not None:
                params.update(after_key(key, last))
            rows, _res = self._page(name, params)
            if not rows:
                return checksum
            for raw, row in rows:
                if any(c not in row for c in key):
                    raise _Skip("a key column is missing from the rows")
                here = [key_text(row[c]) for c in key]
                # A server that ignored the filter would hand back the same page for ever.
                if here == last:
                    raise _Skip("the reader stopped moving forward")
                out.add(raw)
                checksum += key_part(here)
                last = here
        raise _Skip("the table did not end")

    def _whole(self, name: str, table: Dict[str, Any], out: PartWriter) -> None:
        """A table with no key. One request holds it when it is small enough;
        otherwise it is paged in the order of all of its columns, and counted
        before and after so a change in between is noticed."""
        estimate = int(table.get("estimated_rows") or 0)
        if estimate > KEYLESS_MAX_ROWS:
            raise _Skip(f"no key, and about {estimate} rows")
        columns = table.get("columns") or []
        sortable = bool(columns) and not any(_UNORDERED.match(str(c.get("type") or "")) or c.get("type_kind") not in ("b", "e", "d") for c in columns)
        params = {"select": "*", "limit": str(self.whole_rows)}
        if sortable:
            params["order"] = ",".join(f"{_name(c['name'])}.asc" for c in columns)
        counted = {"Prefer": "count=exact"}
        rows, res = self._page(name, {**params, "offset": "0"}, counted)
        total = _total(res)
        if total is None:
            raise _Skip("no key, and the server gave no row count")
        if total > KEYLESS_MAX_ROWS:
            raise _Skip(f"no key, and {total} rows")
        got = 0
        while True:
            for raw, _row in rows:
                out.add(raw)
            got += len(rows)
            if got >= total or not rows:
                break
            if not sortable:
                raise _Skip("no key, more rows than one request holds, and a column that cannot be put in order")
            rows, res = self._page(name, {**params, "offset": str(got)}, counted)
            if _total(res) != total:
                raise _Skip("no key, and the table changed while it was read")
        if got != total:
            raise _Skip("no key, and the table changed while it was read")

    def table(self, index: int, table: Dict[str, Any]) -> Dict[str, Any]:
        """Export one table. The result is its manifest entry; a table that
        could not be read safely carries "skipped" and leaves no files."""
        name = str(table["name"])
        key = row_key(table)
        stem = f"t{index:04d}_" + re.sub(r"[^A-Za-z0-9_-]", "_", name)[:60]
        out = PartWriter(self.folder, stem, self.part_bytes)
        entry = {k: table.get(k) for k in ("name", "columns", "primary_key", "unique_keys", "estimated_rows", "total_bytes", "is_partition", "rls", "rls_forced", "policies", "acl")}
        entry.update({"key": key, "read_by": "key" if key else "whole", "key_checksum": None})
        try:
            if key:
                entry["key_checksum"] = str(self._by_key(name, key, out))
            else:
                self._whole(name, table, out)
        except (_Skip, BackupStop, BackupError) as e:
            out.abort()
            if isinstance(e, BackupStop):
                raise
            entry.update({"skipped": str(e), "rows": 0, "bytes": 0, "parts": [], "key_checksum": None})
            self.log(f"::warning::[backup] SKIPPED {name}: {e}")
            return entry
        except Exception:
            out.abort()
            raise
        parts = out.close()
        entry.update({"rows": out.rows, "plain_bytes": out.plain_bytes, "bytes": sum(p["bytes"] for p in parts), "parts": parts})
        self.log(f"[backup] {name}: {out.rows} rows, {len(parts)} file(s), {entry['bytes']} bytes")
        return entry


# ── Storage ─────────────────────────────────────────────────────────────────

@dataclass
class StoredRun:
    stamp: str
    files: Dict[str, int]

    @property
    def marker(self) -> Optional[str]:
        """"ok" or "partial" once the whole run was stored, else None."""
        return next((MARKERS[f] for f in sorted(self.files) if f in MARKERS), None)

    @property
    def bytes(self) -> int:
        return sum(self.files.values())


def ensure_private_bucket(rest: Rest, bucket: str = BUCKET) -> None:
    """Create the bucket private if it is missing, and refuse to go on unless
    the server says it is private. `bucket` is for page_capture.py, which
    keeps its files apart from the backups."""
    def read() -> Any:
        return rest.call("GET", f"/storage/v1/bucket/{bucket}")

    res = read()
    # Storage answers a missing bucket with 404, or with 400 and "404" or
    # "NoSuchBucket" in the body (the first real run, 2026-12-25).
    code = error_code(res)
    if res.status_code == 404 or (res.status_code == 400 and (code.endswith(" 404") or "NoSuchBucket" in code or "not found" in code.lower())):
        made = rest.call("POST", "/storage/v1/bucket", body={"id": bucket, "name": bucket, "public": False})
        if made.status_code not in (200, 201):
            raise BackupError(f"the {bucket} bucket could not be created: {error_code(made)}")
        res = read()
    if res.status_code != 200:
        raise BackupError(f"the {bucket} bucket could not be read: {error_code(res)}")
    try:
        public = json.loads(text_of(res)).get("public")
    except Exception:
        public = None
    if public is not False:
        raise BackupError(f"the {bucket} bucket is not private; nothing was uploaded")


def _list(rest: Rest, prefix: str, bucket: str = BUCKET) -> List[Dict[str, Any]]:
    found: List[Dict[str, Any]] = []
    for _ in range(100):
        res = rest.call("POST", f"/storage/v1/object/list/{bucket}",
                        body={"prefix": prefix, "limit": 1000, "offset": len(found), "sortBy": {"column": "name", "order": "asc"}})
        if res.status_code != 200:
            raise BackupError(f"the {bucket} bucket could not be listed: {error_code(res)}")
        page = json.loads(text_of(res))
        if not isinstance(page, list):
            raise BackupError(f"the {bucket} bucket could not be listed")
        found.extend(page)
        if len(page) < 1000:
            return found
    raise BackupError(f"the {bucket} bucket holds more files than expected")


def _size(entry: Dict[str, Any]) -> int:
    return int(((entry.get("metadata") or {}).get("size")) or 0)


def list_runs(rest: Rest) -> Tuple[List[StoredRun], int]:
    """Every run in the bucket, oldest first, and the bytes of anything else
    found there (which this code never deletes)."""
    other = sum(_size(e) for e in _list(rest, "") if e.get("id"))
    runs = []
    for entry in _list(rest, f"{RUNS}/"):
        name = str(entry.get("name") or "")
        if entry.get("id") or not STAMP.match(name):
            other += _size(entry)
            continue
        runs.append(StoredRun(name, {str(f.get("name")): _size(f) for f in _list(rest, f"{RUNS}/{name}/")}))
    return sorted(runs, key=lambda r: r.stamp), other


def runs_to_delete(runs: List[StoredRun], keep: int = KEEP_RUNS) -> List[str]:
    """Keep the newest `keep` stored runs, and the newest whole one if those
    are all partial. Half-uploaded runs older than the newest stored run go
    too; a newer one may still be uploading."""
    stored = sorted((r for r in runs if r.marker), key=lambda r: r.stamp, reverse=True)
    if not stored:
        return []
    kept = {r.stamp for r in stored[:keep]}
    kept.update([r.stamp for r in stored if r.marker == "ok"][:1])
    return sorted(r.stamp for r in runs if r.stamp not in kept and (r.marker or r.stamp < stored[0].stamp))


@dataclass
class StoragePlan:
    refuse: Optional[str]
    delete_first: List[str]


def storage_plan(runs: List[StoredRun], other_bytes: int, stamp: str, new_bytes: int, status: str,
                 keep: int = KEEP_RUNS, limit: int = BUCKET_LIMIT_BYTES) -> StoragePlan:
    """Whether this run fits. It is refused when what would be kept after the
    old runs are removed passes the limit. When only the moment in between
    would pass it, the runs that are leaving anyway are removed first."""
    after = runs + [StoredRun(stamp, {MANIFEST: new_bytes, f"COMPLETE.{status}.json": 0})]
    leaving = set(runs_to_delete(after, keep))
    kept = other_bytes + sum(r.bytes for r in after if r.stamp not in leaving)
    mb = lambda n: f"{n / 1048576:.0f} MB"
    if kept > limit:
        return StoragePlan(f"keeping this {mb(new_bytes)} run would put {mb(kept)} in the bucket, over the {mb(limit)} line; nothing was uploaded", [])
    everything = other_bytes + sum(r.bytes for r in after)
    return StoragePlan(None, sorted(leaving) if everything > limit else [])


def delete_run(rest: Rest, run: StoredRun) -> None:
    paths = [f"{RUNS}/{run.stamp}/{name}" for name in sorted(run.files)]
    for i in range(0, len(paths), 100):
        res = rest.call("DELETE", f"/storage/v1/object/{BUCKET}", body={"prefixes": paths[i:i + 100]})
        if res.status_code != 200:
            raise BackupError(f"an old run could not be removed: {error_code(res)}")


def upload_run(rest: Rest, folder: Path, stamp: str, files: List[str], marker: str, marker_body: Dict[str, Any]) -> int:
    """Upload the files, check the bucket holds each at its full size, then
    write the marker that makes the run count. Returns the bytes stored."""
    for name in files:
        path = folder / name
        res = rest.call("POST", f"/storage/v1/object/{BUCKET}/{RUNS}/{stamp}/{name}", data=lambda p=path: open(p, "rb"),
                        headers={"Content-Type": "application/octet-stream", "x-upsert": "true"}, timeout=600)
        if res.status_code != 200:
            raise BackupError(f"upload failed: {error_code(res)}")
    held = {str(e.get("name")): _size(e) for e in _list(rest, f"{RUNS}/{stamp}/")}
    wrong = [n for n in files if held.get(n) != (folder / n).stat().st_size]
    if wrong:
        raise BackupError(f"{len(wrong)} uploaded file(s) are missing or the wrong size")
    body = json.dumps(marker_body).encode("utf-8")
    res = rest.call("POST", f"/storage/v1/object/{BUCKET}/{RUNS}/{stamp}/{marker}", data=lambda: body,
                    headers={"Content-Type": "application/json", "x-upsert": "true"})
    if res.status_code != 200:
        raise BackupError(f"the run was uploaded but could not be marked complete: {error_code(res)}")
    return sum(held[n] for n in files)


def download(rest: Rest, stamp: str, name: str) -> bytes:
    res = rest.call("GET", f"/storage/v1/object/{BUCKET}/{RUNS}/{stamp}/{name}", timeout=600)
    if res.status_code != 200:
        raise BackupError(f"download failed: {error_code(res)}")
    return res.content or b""
