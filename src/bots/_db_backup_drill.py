"""Weekly database backup: the restore drill.

A backup nobody has restored is a guess. Before a run is stored, the files it
just wrote are loaded into a fresh, empty Postgres on the job's own machine:
each table is created from the column types in the manifest, every row is
loaded from the NDJSON, and the row count and the set of keys are compared
with what the export counted. Any difference fails the run.

What it proves: the files are whole (sha256), every row parses, every value
fits its column's type, and no row was lost or doubled on the way through the
files. What it does not do: rebuild indexes, constraints, views, functions or
row security. Those are text in the manifest's schema snapshot, and the full
restore in _db_restore.py rebuilds them.

It drives psql, which the GitHub runner has; this repo has no Postgres driver.
psql is told to print only error codes, and its output is never echoed: a
Postgres error message can quote the value that caused it.
"""

from __future__ import annotations

import gzip
import json
import os
import re
import subprocess
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

from ._db_backup import MANIFEST, sha256_file

SCHEMA = "backup_drill"
STAGE = "backup_drill_stage"
LOCAL_HOSTS = {"localhost", "127.0.0.1", "::1"}
# Types that are created as they are. Anything else (an enum, a domain, an
# extension's type) becomes text, which takes any value, and is reported.
_BUILT_IN = re.compile(
    r"^(?:text|character varying(?:\(\d+\))?|character(?:\(\d+\))?|smallint|integer|bigint|numeric(?:\(\d+(?:,-?\d+)?\))?"
    r"|real|double precision|boolean|uuid|json|jsonb|bytea|date|interval|inet|cidr|macaddr"
    r"|time(?:\(\d\))? with(?:out)? time zone|timestamp(?:\(\d\))? with(?:out)? time zone)(?:\[\])*$")


class DrillError(Exception):
    """A psql step failed. The message holds error codes only."""


def ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def column_type(column: Dict[str, Any]) -> Tuple[str, bool]:
    """(the type to create, whether it is a stand-in for the real one)."""
    declared = str(column.get("type") or "")
    return (declared, False) if _BUILT_IN.match(declared) else ("text", True)


def create_sql(table: Dict[str, Any]) -> str:
    columns = ", ".join(f"{ident(str(c['name']))} {column_type(c)[0]}" for c in table["columns"])
    # The stage is emptied here too: a load that failed half way leaves lines behind.
    return f"create table {SCHEMA}.{ident(str(table['name']))} ({columns}); truncate {STAGE}.lines;"


def load_sql(table: Dict[str, Any]) -> str:
    """Stage lines into the table. json, not jsonb, so a json column keeps its
    text and a number keeps every digit."""
    target = f"{SCHEMA}.{ident(str(table['name']))}"
    return (f"insert into {target} select r.* from {STAGE}.lines s cross join lateral json_populate_record(null::{target}, s.line::json) r; "
            f"truncate {STAGE}.lines;")


def check_sql(table: Dict[str, Any], timezone: str, schema: str = SCHEMA) -> str:
    """One line: the row count, and for a keyed table the same key checksum
    _db_backup.key_part adds up during the export. The session's time zone is
    set to the export's so a timestamp key prints with the same offset.
    `schema` is where the table was restored (the full restore uses public)."""
    target = f"{schema}.{ident(str(table['name']))}"
    key = table.get("key") or []
    if not key:
        return f"select count(*)::text || '|' from {target};"
    parts = ", ".join(f"to_json({ident(c)}) #>> '{{}}'" for c in key)
    return (f"set timezone = {literal(timezone)}; select count(*)::text || '|' || "
            f"coalesce(sum(('x' || substr(md5(concat_ws(chr(31), {parts})), 1, 15))::bit(60)::bigint), 0)::text from {target};")


def copy_lines(part: Path) -> Iterable[bytes]:
    """A part's rows in COPY text form: one value a line, with backslash and
    tab escaped. A row holds no line end (see PartWriter.add)."""
    with gzip.open(part, "rb") as f:
        for line in f:
            line = line.rstrip(b"\r\n")
            if line:
                yield line.replace(b"\\", b"\\\\").replace(b"\t", b"\\t") + b"\n"


def local_target(env: Dict[str, str]) -> Optional[str]:
    """None when the drill may run, else why not. The drill drops and creates
    schemas, so it only ever talks to a database on this machine, named by
    PGHOST. A connection string or service file could point anywhere."""
    host = (env.get("PGHOST") or "").strip()
    if not host:
        return "PGHOST is not set, so there is no scratch database to restore into"
    if host not in LOCAL_HOSTS:
        return "PGHOST is not this machine"
    if any((env.get(k) or "").strip() for k in ("PGSERVICE", "PGSERVICEFILE", "PGHOSTADDR", "DATABASE_URL")):
        return "another connection setting is present beside PGHOST"
    return None


class Psql:
    """Runs psql against the database named by the PG* environment."""

    def __init__(self, env: Optional[Dict[str, str]] = None, timeout: int = 900):
        self.env = {**(env if env is not None else os.environ), "PGCLIENTENCODING": "UTF8", "PGCONNECT_TIMEOUT": "15"}
        self.timeout = timeout
        self._base = ["psql", "-X", "-q", "-At", "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=sqlstate"]

    @staticmethod
    def _codes(stderr: bytes) -> str:
        found = re.findall(r"(?:ERROR|FATAL|PANIC):\s+([0-9A-Z]{5})\b", stderr.decode("utf-8", "replace"))
        return ",".join(sorted(set(found))) or "no error code"

    def sql(self, text: str) -> str:
        try:
            done = subprocess.run(self._base + ["-f", "-"], input=text.encode("utf-8"), capture_output=True, env=self.env, timeout=self.timeout)
        except (OSError, subprocess.SubprocessError) as e:
            raise DrillError(type(e).__name__)
        if done.returncode != 0:
            raise DrillError(self._codes(done.stderr))
        return done.stdout.decode("utf-8")

    def copy(self, target: str, lines: Iterable[bytes]) -> None:
        try:
            proc = subprocess.Popen(self._base + ["-c", f"copy {target} from stdin"], stdin=subprocess.PIPE,
                                    stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, env=self.env)
        except OSError as e:
            raise DrillError(type(e).__name__)
        try:
            for line in lines:
                proc.stdin.write(line)
            proc.stdin.close()
        except (BrokenPipeError, OSError):
            pass      # psql stopped reading; its exit code says why
        try:
            stderr = proc.stderr.read()
            code = proc.wait(timeout=self.timeout)
        except subprocess.SubprocessError as e:
            proc.kill()
            raise DrillError(type(e).__name__)
        if code != 0:
            raise DrillError(self._codes(stderr))


def run_drill(folder: Path, runner: Any, log: Callable[[str], None] = print) -> Dict[str, Any]:
    """Restore the run in `folder` and compare it with its manifest.

    `runner` has sql(text) -> output and copy(target, lines). Returns
    {"result": "passed" or "failed", "tables", "rows", "failures": {table: why},
     "stand_ins": ["table.column type", ...], "count_only": [tables with no key]}.
    """
    manifest = json.loads((folder / MANIFEST).read_text(encoding="utf-8"))
    timezone = str((manifest.get("settings") or {}).get("timezone") or "UTC")
    tables = [t for t in manifest.get("tables") or [] if not t.get("skipped")]
    out: Dict[str, Any] = {"result": "failed", "tables": 0, "rows": 0, "failures": {}, "stand_ins": [], "count_only": []}
    try:
        encoding = runner.sql("show server_encoding;").strip().splitlines()[-1:]
        if encoding != ["UTF8"]:
            out["failures"]["(setup)"] = "the scratch database is not UTF8"
            return out
        runner.sql(f"drop schema if exists {SCHEMA} cascade; drop schema if exists {STAGE} cascade; "
                   f"create schema {SCHEMA}; create schema {STAGE}; create table {STAGE}.lines (line text);")
    except DrillError as e:
        out["failures"]["(setup)"] = f"the scratch database could not be prepared ({e})"
        return out
    try:
        for table in tables:
            name = str(table["name"])
            why = _restore_table(folder, table, timezone, runner)
            if why:
                out["failures"][name] = why
                log(f"::error::[drill] {name}: {why}")
                continue
            out["tables"] += 1
            out["rows"] += int(table.get("rows") or 0)
            out["stand_ins"] += [f"{name}.{c['name']} {c.get('type')}" for c in table["columns"] if column_type(c)[1]]
            if not table.get("key"):
                out["count_only"].append(name)
        if not out["failures"] and out["tables"] == len(tables) and tables:
            out["result"] = "passed"
        elif not tables:
            out["failures"]["(setup)"] = "the run holds no tables"
    finally:
        try:
            runner.sql(f"drop schema if exists {SCHEMA} cascade; drop schema if exists {STAGE} cascade;")
        except DrillError:
            pass
    log(f"[drill] {out['result']}: {out['tables']} of {len(tables)} tables, {out['rows']} rows, "
        f"{len(out['stand_ins'])} column(s) restored as text, {len(out['count_only'])} table(s) checked by count only")
    return out


def _restore_table(folder: Path, table: Dict[str, Any], timezone: str, runner: Any) -> Optional[str]:
    """None when the table restored and matched, else why not."""
    for part in table.get("parts") or []:
        path = folder / str(part["file"])
        if not path.is_file() or sha256_file(path) != part.get("sha256"):
            return "a file is missing or does not match its sha256"
    try:
        runner.sql(create_sql(table))
    except DrillError as e:
        return f"the table could not be created ({e})"
    try:
        for part in table.get("parts") or []:
            runner.copy(f"{STAGE}.lines (line)", copy_lines(folder / str(part["file"])))
            runner.sql(load_sql(table))
    except DrillError as e:
        return f"its rows could not be loaded ({e})"
    try:
        answer = (runner.sql(check_sql(table, timezone)).strip().splitlines() or [""])[-1]
    except DrillError as e:
        return f"it could not be counted ({e})"
    count, _, checksum = answer.partition("|")
    if count != str(int(table.get("rows") or 0)):
        return f"row count {count or '?'} after restore, {table.get('rows')} exported"
    if table.get("key") and checksum != str(table.get("key_checksum")):
        return "the keys after restore are not the keys exported"
    return None
