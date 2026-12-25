"""Weekly database backup with a restore drill.

    python -m src.bots.db_backup                 # the weekly job (.github/workflows/backup.yml)
    python -m src.bots.db_backup fetch FOLDER    # copy the newest stored run to this computer

The job, in order:
  1. asks the database what it holds (backup_manifest, a site migration). If
     that function is not there yet the run records "skipped" and ends clean.
  2. exports every table through the REST API to gzip NDJSON (_db_backup.py).
  3. restores those files into a scratch Postgres on the runner and compares
     them with the export (_db_backup_drill.py).
  4. only if the drill passed, uploads the run to the private db-backups
     storage bucket and removes runs beyond the newest four.
  5. writes one bot_run_health row (db_backup) the site reads.

Status: ok (every table stored), partial (stored, but some table could not be
exported safely), failed (nothing stored), skipped (not set up yet).

The stored copy sits in the same Supabase project as the database. It covers
a bad migration or a deleted table. It does not cover losing the project, so
run `fetch` from time to time: that is the only copy held anywhere else.

Job logs are public. This prints table names, counts and error codes, never
a row, a key or an address. The export exists as plain files only on the
runner's disk, and they are removed before the job ends.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import sys
import tempfile
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

try:
    from dotenv import load_dotenv
    _here = Path(__file__).resolve()
    for _parent in [_here.parent, *_here.parents]:
        if (_parent / ".env").exists():
            load_dotenv(_parent / ".env", override=False)
            break
except ImportError:
    pass

from . import _db_backup as core
from . import _db_backup_drill as drill

SOURCE = "db_backup"
DEFAULT_BUDGET_MIN = 40
_SAFE_FILE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")


def _rest(env: Dict[str, str], http: Any, sleep: Callable[[float], None], log: Callable[[str], None]) -> Optional[core.Rest]:
    url = (env.get("NEXT_PUBLIC_SUPABASE_URL") or env.get("SUPABASE_URL") or "").strip()
    key = (env.get("SUPABASE_SERVICE_ROLE_KEY") or "").strip()
    return core.Rest(url, key, http=http, sleep=sleep, log=log) if url and key else None


def _record(rest: core.Rest, status: str, started: datetime, notes: Dict[str, Any], reason: Optional[str], log: Callable[[str], None]) -> bool:
    row = {
        "bot_source": SOURCE, "run_id": str(uuid.uuid4()), "started_at": started.isoformat(),
        "finished_at": datetime.now(timezone.utc).isoformat(), "status": status,
        "fetched_count": int(notes.get("tables") or 0), "parsed_count": int(notes.get("rows") or 0), "staged_count": 0, "duplicate_count": 0,
        "error_message": None if status == "ok" else (reason or status)[:5000], "notes": notes,
    }
    try:
        res = rest.call("POST", "/rest/v1/bot_run_health", body=row, headers={"Prefer": "return=minimal"})
        if res.status_code in (200, 201, 204):
            return True
        log(f"::error::[backup] the bot_run_health row was not written: {core.error_code(res)}")
    except core.BackupError as e:
        log(f"::error::[backup] the bot_run_health row was not written: {e}")
    return False


def backup(env: Dict[str, str], *, http: Any = None, runner: Any = None, sleep: Callable[[float], None] = time.sleep,
           log: Callable[[str], None] = print, clock: Callable[[], float] = time.monotonic,
           started: Optional[datetime] = None, options: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Run the whole job. Returns {"status", "reason", "notes", "recorded"}.
    `http`, `runner`, `sleep` and `clock` are replaced in tests."""
    started = started or datetime.now(timezone.utc)
    rest = _rest(env, http, sleep, log)
    if rest is None:
        log("[backup] NEXT_PUBLIC_SUPABASE_URL or SUPABASE_SERVICE_ROLE_KEY is not set; nothing to do")
        return {"status": "not_configured", "reason": "no credentials", "notes": {}, "recorded": False}
    stamp = started.strftime("%Y-%m-%dT%H%M%SZ")
    notes: Dict[str, Any] = {"tables": 0, "rows": 0, "bytes": 0, "drill": "not_run", "skipped": [], "prefix": None}
    status, reason = "failed", None
    began = clock()
    folder = Path(tempfile.mkdtemp(prefix="falco-backup-", dir=env.get("RUNNER_TEMP") or None))
    try:
        manifest = core.fetch_manifest(rest)
        if manifest is None:
            status, reason = "skipped", "backup_manifest() is not in the database yet (site migration 20261226000600 not applied)"
            notes["reason"] = "manifest_function_missing"
            log(f"[backup] {reason}; nothing was exported")
        else:
            status, reason = _run(rest, manifest, folder, stamp, started, notes, env, runner, sleep, log, clock, began, options or {})
    except core.BackupError as e:
        status, reason = "failed", str(e)
    except Exception as e:  # the text of an unexpected error is not known to be free of row values
        status, reason = "failed", f"unexpected {type(e).__name__}"
    finally:
        shutil.rmtree(folder, ignore_errors=True)
    notes["seconds"] = int(clock() - began)
    notes["requests"] = rest.requests
    if reason:
        notes["reason_text"] = reason[:500]
        log(f"{'::error::' if status == 'failed' else ''}[backup] {status}: {reason}")
    log(f"[backup] {status}: {notes['tables']} tables, {notes['rows']} rows, {notes['bytes']} bytes, drill {notes['drill']}, "
        f"{len(notes['skipped'])} skipped, stored at {notes['prefix'] or 'nowhere'}")
    return {"status": status, "reason": reason, "notes": notes, "recorded": _record(rest, status, started, notes, reason, log)}


# Rate-limit counters: minutes old, of no use after a restore, and closed to
# the service key on purpose. Leaving them out keeps a whole run whole.
NOT_BACKED_UP = frozenset({"request_rate_buckets"})


def _run(rest: core.Rest, source: Dict[str, Any], folder: Path, stamp: str, started: datetime, notes: Dict[str, Any], env: Dict[str, str],
         runner: Any, sleep: Callable[[float], None], log: Callable[[str], None], clock: Callable[[], float], began: float,
         options: Dict[str, Any]) -> tuple:
    try:
        budget = float(env.get("FALCO_BACKUP_BUDGET_MIN") or DEFAULT_BUDGET_MIN) * 60
    except ValueError:
        budget = DEFAULT_BUDGET_MIN * 60
    exporter = core.Exporter(rest, folder, sleep=sleep, log=log, **options)
    entries: List[Dict[str, Any]] = []
    wanted = [t for t in source["tables"] if str(t.get("name")) not in NOT_BACKED_UP]
    for name in sorted(NOT_BACKED_UP & {str(t.get("name")) for t in source["tables"]}):
        log(f"[backup] {name}: left out on purpose (short-lived counters)")
    notes["left_out"] = sorted(NOT_BACKED_UP & {str(t.get("name")) for t in source["tables"]})
    for index, table in enumerate(sorted(wanted, key=lambda t: str(t.get("name"))), start=1):
        if clock() - began > budget:
            entries.append({**{k: table.get(k) for k in ("name", "columns", "primary_key", "unique_keys", "estimated_rows", "total_bytes")},
                            "skipped": "the time budget ran out before this table", "rows": 0, "bytes": 0, "parts": [], "key": [], "key_checksum": None})
            log(f"::warning::[backup] SKIPPED {table.get('name')}: the time budget ran out")
            continue
        entries.append(exporter.table(index, table))
    done = [e for e in entries if not e.get("skipped")]
    skipped = {str(e["name"]): str(e["skipped"]) for e in entries if e.get("skipped")}
    notes.update({"tables": len(done), "rows": sum(e["rows"] for e in done), "bytes": sum(e["bytes"] for e in done),
                  "skipped": sorted(skipped)[:60], "skipped_why": dict(sorted(skipped.items())[:60])})
    if not done:
        return "failed", "no table could be exported"
    finished = datetime.now(timezone.utc)
    (folder / core.MANIFEST).write_text(json.dumps({
        "format": 1, "stamp": stamp, "started_at": started.isoformat(), "finished_at": finished.isoformat(),
        "note": "Tables were read one after another, not in one snapshot. Each file is gzip NDJSON, one row a line, as PostgREST sent it.",
        "settings": source.get("settings") or {}, "totals": {"tables": notes["tables"], "rows": notes["rows"], "bytes": notes["bytes"]},
        "skipped": skipped, "tables": entries, "schema": source.get("schema") or {},
    }, ensure_ascii=False), encoding="utf-8")

    if runner is None:
        blocked = drill.local_target(env)
        if blocked:
            return "failed", f"the restore drill did not run: {blocked}; nothing was uploaded"
        runner = drill.Psql(env)
    result = drill.run_drill(folder, runner, log)
    notes["drill"] = result["result"]
    notes["restored_as_text"] = len(result["stand_ins"])
    notes["count_only"] = result["count_only"][:60]
    if result["result"] != "passed":
        notes["drill_failures"] = dict(sorted(result["failures"].items())[:30])
        return "failed", f"the restore drill failed for {len(result['failures'])} table(s); nothing was uploaded"

    status = "partial" if skipped else "ok"
    files = sorted(p["file"] for e in done for p in e["parts"]) + [core.MANIFEST]
    size = sum((folder / f).stat().st_size for f in files)
    notes["bytes"] = size
    core.ensure_private_bucket(rest)
    runs, other = core.list_runs(rest)
    plan = core.storage_plan(runs, other, stamp, size, status)
    if plan.refuse:
        return "failed", plan.refuse
    by_stamp = {r.stamp: r for r in runs}
    for old in plan.delete_first:
        core.delete_run(rest, by_stamp[old])
    marker = f"COMPLETE.{status}.json"
    try:
        core.upload_run(rest, folder, stamp, files, marker, {
            "stamp": stamp, "status": status, "finished_at": finished.isoformat(), "files": len(files), "bytes": size,
            "manifest_sha256": core.sha256_file(folder / core.MANIFEST), "tables": notes["tables"], "rows": notes["rows"],
            "skipped": sorted(skipped), "drill": {k: result[k] for k in ("result", "tables", "rows", "stand_ins", "count_only")}})
    except core.BackupError:
        # A half-stored run would only use up the bucket.
        try:
            left = core.StoredRun(stamp, {f: 0 for f in files})
            core.delete_run(rest, left)
        except core.BackupError:
            log("::warning::[backup] the half-uploaded run could not be removed; the next run removes it")
        raise
    notes["prefix"] = f"{core.BUCKET}/{core.RUNS}/{stamp}"
    try:
        now_held, _ = core.list_runs(rest)
        leaving = core.runs_to_delete(now_held)
        for run in now_held:
            if run.stamp in leaving and run.stamp != stamp:
                core.delete_run(rest, run)
        notes["runs_kept"] = len(now_held) - len([s for s in leaving if s != stamp])
    except core.BackupError as e:
        notes["retention"] = "old runs were not removed"
        log(f"::warning::[backup] old runs were not removed: {e}")
    reason = f"{len(skipped)} table(s) could not be exported safely: {', '.join(sorted(skipped)[:20])}" if skipped else None
    return status, reason


def fetch(env: Dict[str, str], target: Path, *, http: Any = None, sleep: Callable[[float], None] = time.sleep,
          log: Callable[[str], None] = print) -> int:
    """Download the newest stored run into target/<stamp>/ and check every
    file against its sha256. Returns the exit code."""
    rest = _rest(env, http, sleep, log)
    if rest is None:
        log("[backup] NEXT_PUBLIC_SUPABASE_URL or SUPABASE_SERVICE_ROLE_KEY is not set (looked in the environment and the repo's .env)")
        return 1
    try:
        runs, _other = core.list_runs(rest)
        stored = [r for r in runs if r.marker]
        if not stored:
            log("[backup] no stored run in the bucket yet")
            return 1
        run = stored[-1]
        marker_name = next(f for f in sorted(run.files) if f in core.MARKERS)
        marker = json.loads(core.download(rest, run.stamp, marker_name).decode("utf-8"))
        out = target / run.stamp
        out.mkdir(parents=True, exist_ok=True)
        manifest_bytes = core.download(rest, run.stamp, core.MANIFEST)
        (out / core.MANIFEST).write_bytes(manifest_bytes)
        (out / marker_name).write_text(json.dumps(marker), encoding="utf-8")
        bad = [] if core.sha256_file(out / core.MANIFEST) == marker.get("manifest_sha256") else [core.MANIFEST]
        manifest = json.loads(manifest_bytes.decode("utf-8"))
        files = rows = size = 0
        for table in manifest.get("tables") or []:
            for part in table.get("parts") or []:
                name = str(part.get("file") or "")
                if not _SAFE_FILE.match(name):
                    bad.append("(a file name that is not allowed)")
                    continue
                (out / name).write_bytes(core.download(rest, run.stamp, name))
                files += 1
                rows += int(part.get("rows") or 0)
                size += (out / name).stat().st_size
                if core.sha256_file(out / name) != part.get("sha256"):
                    bad.append(name)
        if bad:
            log(f"[backup] FAILED: {len(bad)} file(s) do not match their sha256: {', '.join(bad[:20])}")
            return 1
        log(f"[backup] run {run.stamp} ({run.marker}): {files} data file(s), {rows} rows, {size} bytes, every sha256 matches")
        log(f"[backup] saved to {out}")
        if run.marker != "ok":
            log(f"[backup] note: this run left out {len(marker.get('skipped') or [])} table(s): {', '.join((marker.get('skipped') or [])[:20])}")
        return 0
    except core.BackupError as e:
        log(f"[backup] FAILED: {e}")
        return 1


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description="Weekly database backup with a restore drill")
    sub = ap.add_subparsers(dest="command")
    get = sub.add_parser("fetch", help="download the newest stored run and verify it")
    get.add_argument("folder", help="where to put it; a folder named after the run is made inside")
    args = ap.parse_args(argv)
    if args.command == "fetch":
        return fetch(dict(os.environ), Path(args.folder))
    result = backup(dict(os.environ))
    # A run with nothing to do (no credentials, or not set up yet) is not a failed job.
    if result["status"] == "failed" or (result["status"] in ("ok", "partial", "skipped") and not result["recorded"]):
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
