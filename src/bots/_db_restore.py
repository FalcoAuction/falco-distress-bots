"""Weekly database backup: the full restore.

    python -m src.bots.db_backup restore FOLDER

Rebuilds a working database from a fetched run: not only the rows (the drill
in _db_backup_drill.py proves those) but the schema the manifest carries as
text. It goes into the Postgres named by the PG* environment variables.

Two rules it never bends:
  * It only writes into a database whose schema public is empty. It drops
    nothing and overwrites nothing of the operator's.
  * It will not touch the production project, and it only leaves this
    computer when the operator names the host and types a phrase.

Order. Extensions, roles (only when asked), enums, tables, sequences, rows,
serial counters, primary keys and unique constraints, other constraints,
indexes, functions, views, column defaults, triggers, row security, policies,
grants. Two things differ from the obvious order, on purpose:
  * Sequences come after tables. An identity column makes its own sequence,
    and the manifest does not say which listed sequence that is; making the
    tables first lets the database say it.
  * Column defaults are set after functions, because a default may call one.
    Rows carry every value, so loading does not need the defaults.
Every step after the rows runs in its own transaction. A step that fails is
tried again after the rest (an index may need a function, a view another
view) until a whole pass fixes nothing; what still fails is reported with
its SQLSTATE and the restore goes on.

It never guesses. NOT_IN_MANIFEST lists what the manifest does not carry;
those things are not rebuilt and the summary says so.

Like the drill it drives psql and prints error codes and object names only,
never a row and never Postgres's own message.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Set, Tuple

from . import _db_backup_drill as drill
from ._db_backup import MANIFEST, sha256_file
from ._db_backup_drill import DrillError, ident, literal

STAGE = "backup_restore_stage"
DRILL_DATABASE = "falco_restore_drill"
SUPABASE_ROLES = ("anon", "authenticated", "service_role")
KINDS = ["extensions", "roles", "enums", "tables", "sequences", "data", "counters", "keys", "constraints", "indexes",
         "functions", "views", "defaults", "triggers", "row security", "policies", "grants"]
TABLE_PRIVILEGES = {"r": "select", "a": "insert", "w": "update", "d": "delete", "D": "truncate", "x": "references", "t": "trigger", "m": "maintain"}
ROUTINE_PRIVILEGES = {"X": "execute"}
_ACL = re.compile(r'^(?:"((?:[^"]|"")*)"|([^=]*))=([A-Za-z*]*)/')
_NEXTVAL = re.compile(r"^nextval\('((?:[^']|'')+)'::regclass\)$")
_WHOLE_NUMBER = {"smallint", "integer", "bigint"}
_OPTION = re.compile(r"^([A-Za-z_][A-Za-z0-9_.]*)=(.*)$", re.S)
_PLAIN_VALUE = re.compile(r"^[A-Za-z0-9_.+-]+$")

# What backup_manifest() (site migration 20261226000600) does not carry, so a
# restore cannot rebuild it. Printed after every restore.
NOT_IN_MANIFEST = [
    "identity columns: ALWAYS or BY DEFAULT (restored as BY DEFAULT) and the identity sequence's options",
    "sequences: data type, start, min, max, cache, cycle, the column that owns each, and grants on them",
    "partitioned tables: the parent's columns and each partition's bounds (partitions come back as separate tables)",
    "who owns each object, and who granted each privilege (everything belongs to the role that ran the restore)",
    "column-level grants, default privileges and grants on the schema itself",
    "domains, composite types, range types, aggregates, window functions and operators in schema public",
    "column collations, comments, table storage options, unlogged tables, whether a materialized view was filled",
    "anything outside schema public: sign-in users (auth), stored files (storage), secrets (vault), scheduled jobs (cron), publications, event triggers",
    "tables the backup leaves out on purpose or had to skip come back empty",
]


def q(name: str) -> str:
    return "public." + ident(name)


@dataclass
class Step:
    kind: str
    name: str
    sql: str


class Tally:
    def __init__(self) -> None:
        self.made: Dict[str, int] = {k: 0 for k in KINDS}
        self.failed: Dict[str, int] = {k: 0 for k in KINDS}
        self.skipped: Dict[str, int] = {k: 0 for k in KINDS}
        self.failures: List[Dict[str, str]] = []
        self.skips: List[Dict[str, str]] = []

    def ok(self, kind: str) -> None:
        self.made[kind] += 1

    def fail(self, kind: str, name: str, code: str, note: str = "") -> None:
        self.failed[kind] += 1
        self.failures.append({"kind": kind, "name": name, "code": code, **({"note": note} if note else {})})

    def skip(self, kind: str, name: str, why: str) -> None:
        self.skipped[kind] += 1
        self.skips.append({"kind": kind, "name": name, "why": why})


# ── Where a restore may go ──────────────────────────────────────────────────

def _project_ref(env: Dict[str, str]) -> str:
    found = re.match(r"^https?://([a-z0-9]{12,})\.", (env.get("NEXT_PUBLIC_SUPABASE_URL") or env.get("SUPABASE_URL") or "").strip().lower())
    return found.group(1) if found else ""


def restore_target(env: Dict[str, str], allow_host: Optional[str] = None, ask: Optional[Callable[[str], str]] = None) -> Optional[str]:
    """None when the restore may connect, else why not."""
    host = (env.get("PGHOST") or "").strip()
    if not host:
        return "PGHOST is not set. Point PGHOST, PGPORT, PGUSER, PGPASSWORD and PGDATABASE at an empty database first"
    if any((env.get(k) or "").strip() for k in ("PGSERVICE", "PGSERVICEFILE", "PGHOSTADDR")):
        return "PGSERVICE, PGSERVICEFILE or PGHOSTADDR is set, so PGHOST does not say where psql would connect"
    ref = _project_ref(env)
    if ref and (ref in host.lower() or ref in (env.get("PGUSER") or "").lower()):
        return "that is the production project. A restore never goes there"
    if host in drill.LOCAL_HOSTS:
        return None
    if (allow_host or "").strip() != host:
        return "PGHOST is not this computer. To restore into another server on purpose, pass --allow-host with exactly that host"
    phrase = f"restore into {host}"
    typed = ask(f'This will create tables on {host}. Type "{phrase}" to go on: ') if ask else ""
    if (typed or "").strip() != phrase:
        return "the confirmation phrase was not typed; nothing was done"
    return None


# ── SQL for each kind of object (pure) ──────────────────────────────────────

def column_sql(column: Dict[str, Any]) -> str:
    declared = str(column.get("type") or "").strip()
    if not declared:
        raise ValueError("no type")
    text = f"{ident(str(column['name']))} {declared}"
    if column.get("generated"):
        if not column.get("default"):
            raise ValueError("no expression")
        text += f" generated always as ({column['default']}) stored"
    elif column.get("identity"):
        # The manifest does not say ALWAYS or BY DEFAULT. BY DEFAULT accepts the saved values.
        text += " generated by default as identity"
    return text + (" not null" if column.get("not_null") else "")


def table_sql(table: Dict[str, Any]) -> Optional[str]:
    """The table as the manifest describes it, or None when a column cannot be written."""
    try:
        return f"create table {q(str(table['name']))} ({', '.join(column_sql(c) for c in table.get('columns') or [])});"
    except (ValueError, KeyError):
        return None


def plain_table_sql(table: Dict[str, Any]) -> str:
    """The fallback when the real table cannot be made (a type from an
    extension this server lacks, say): the drill's stand-in columns, so the
    rows are still restored. It is reported as a failure, not a success."""
    return f"create table {q(str(table['name']))} ({', '.join(ident(str(c['name'])) + ' ' + drill.column_type(c)[0] for c in table.get('columns') or [])});"


def load_sql(table: Dict[str, Any], columns: List[str]) -> str:
    target = q(str(table["name"]))
    return (f"insert into {target} ({', '.join(ident(c) for c in columns)}) select {', '.join('r.' + ident(c) for c in columns)} "
            f"from {STAGE}.lines s cross join lateral json_populate_record(null::{target}, s.line::json) r; truncate {STAGE}.lines;")


def counter_sql(table: str, column: str, sequence: str) -> str:
    """Move a serial or identity counter past the rows just loaded. The
    manifest was read before the tables, so a row added in between can sit
    above the saved counter."""
    return (f"do $restore$ declare s regclass := {sequence}; m bigint; cur bigint; called boolean; begin "
            f"if s is null then return; end if; "
            f"select max({ident(column)})::bigint into m from {q(table)}; "
            f"execute format('select last_value, is_called from %s', s) into cur, called; "
            f"if m is not null and (m > cur or not called) then perform setval(s, greatest(m, cur)); end if; end $restore$;")


def counter_steps(table: Dict[str, Any]) -> List[Step]:
    name, out = str(table["name"]), []
    for c in table.get("columns") or []:
        if str(c.get("type")) not in _WHOLE_NUMBER or c.get("generated"):
            continue
        named = _NEXTVAL.match(str(c.get("default") or ""))
        if c.get("identity"):
            sequence = f"pg_get_serial_sequence({literal(q(name))}, {literal(str(c['name']))})::regclass"
        elif named:
            sequence = f"'{named.group(1)}'::regclass"
        else:
            continue
        out.append(Step("counters", f"{name}.{c['name']}", counter_sql(name, str(c["name"]), sequence)))
    return out


def parse_acl(items: Iterable[str], letters: Dict[str, str]) -> List[Tuple[str, List[str], List[str]]]:
    """Postgres ACL entries ("role=rw*/grantor") as (role, privileges,
    privileges held with grant option). The role "" is PUBLIC. Raises
    ValueError on anything it does not know rather than grant the wrong thing."""
    out = []
    for item in items:
        found = _ACL.match(str(item))
        if not found:
            raise ValueError("unreadable entry")
        role = found.group(1).replace('""', '"') if found.group(1) is not None else found.group(2)
        plain: List[str] = []
        option: List[str] = []
        for letter, star in re.findall(r"([A-Za-z])(\*?)", found.group(3)):
            if letter not in letters:
                raise ValueError(f"privilege {letter}")
            (option if star else plain).append(letters[letter])
        out.append((role, plain, option))
    return out


def grant_step(what: str, name: str, acl: List[str], letters: Dict[str, str], roles: Set[str], tally: Tally) -> Optional[Step]:
    """One step that sets an object's privileges to what the manifest holds.
    A new Supabase project hands anon, authenticated and service_role rights
    on every new object, so those are taken away first: a table that was
    closed must not come back open."""
    try:
        entries = parse_acl(acl, letters)
    except ValueError as e:
        tally.fail("grants", name, "none", f"not applied: {e}")
        return None
    reset = ", ".join(["public"] + [ident(r) for r in SUPABASE_ROLES if r in roles])
    lines = [f"revoke all on {what} from {reset};"]
    for role, plain, option in entries:
        if role and role not in roles:
            tally.skip("grants", f"{name} to {role}", "that role is not on this server")
            continue
        to = ident(role) if role else "public"
        if plain:
            lines.append(f"grant {', '.join(plain)} on {what} to {to};")
        if option:
            lines.append(f"grant {', '.join(option)} on {what} to {to} with grant option;")
    return Step("grants", name, "\n".join(lines))


def view_sql(view: Dict[str, Any]) -> str:
    options = []
    for item in view.get("options") or []:
        found = _OPTION.match(str(item))
        if not found:
            raise ValueError("option")
        options.append(f"{found.group(1)}={found.group(2) if _PLAIN_VALUE.match(found.group(2)) else literal(found.group(2))}")
    body = str(view.get("definition") or "").strip().rstrip(";").strip()
    if not body:
        raise ValueError("no definition")
    return (f"create {'materialized ' if view.get('materialized') else ''}view {q(str(view['name']))}"
            f"{' with (' + ', '.join(options) + ')' if options else ''} as\n{body};")


def policy_sql(table: str, policy: Dict[str, Any]) -> str:
    kind, command = str(policy.get("permissive") or "PERMISSIVE").upper(), str(policy.get("command") or "ALL").upper()
    if kind not in ("PERMISSIVE", "RESTRICTIVE") or command not in ("ALL", "SELECT", "INSERT", "UPDATE", "DELETE"):
        raise ValueError("kind or command")
    roles = ", ".join("public" if r == "public" else ident(str(r)) for r in policy.get("roles") or ["public"])
    text = f"create policy {ident(str(policy['name']))} on {q(table)} as {kind.lower()} for {command.lower()} to {roles}"
    if policy.get("using") is not None:
        text += f" using ({policy['using']})"
    if policy.get("check") is not None:
        text += f" with check ({policy['check']})"
    return text + ";"


def schema_steps(manifest: Dict[str, Any], tables: List[Dict[str, Any]], roles: Set[str], tally: Tally) -> List[Step]:
    """Everything after the rows, in order. Objects that cannot be attempted
    (their table is not in the run, their role is not on the server) are
    counted on `tally` here and get no step."""
    schema = manifest.get("schema") or {}
    known = {str(t["name"]) for t in tables}
    parents = {str(p.get("name")) for p in schema.get("partitioned") or []}
    views = [v for v in schema.get("views") or [] if v.get("name")]
    relations = known | {str(v["name"]) for v in views}
    steps: List[Step] = []

    def reachable(kind: str, table: str, name: str) -> bool:
        if table in relations:
            return True
        tally.skip(kind, name, "its partitioned parent table cannot be rebuilt" if table in parents else "its table is not in the restored database")
        return False

    constraints = [c for c in schema.get("constraints") or [] if c.get("name") and c.get("definition")]
    # n (not null) is on the column already; t (constraint trigger) is among the triggers.
    order = [("keys", ("p", "u")), ("constraints", ("c", "x")), ("constraints", ("f",))]
    listed = {t for _kind, types in order for t in types} | {"n", "t"}
    order.append(("constraints", tuple(sorted({str(c.get("type")) for c in constraints} - listed))))
    for kind, types in order:
        for c in constraints:
            name = f"{c.get('table')}.{c['name']}"
            if str(c.get("type")) in types and reachable(kind, str(c.get("table")), name):
                steps.append(Step(kind, name, f"alter table {q(str(c['table']))} add constraint {ident(str(c['name']))} {c['definition']};"))
    # A primary key, unique or exclusion constraint made its own index, under its own name.
    backed = {(str(c.get("table")), str(c["name"])) for c in constraints if str(c.get("type")) in ("p", "u", "x")}
    for x in schema.get("indexes") or []:
        name = f"{x.get('table')}.{x.get('name')}"
        if x.get("definition") and (str(x.get("table")), str(x.get("name"))) not in backed and reachable("indexes", str(x.get("table")), name):
            steps.append(Step("indexes", name, str(x["definition"]).rstrip().rstrip(";") + ";"))
    for f in schema.get("functions") or []:
        if f.get("definition"):
            # Bodies are checked when they run, not here: a function may name a view that comes later.
            steps.append(Step("functions", f"{f.get('name')}({f.get('arguments') or ''})",
                              "set local check_function_bodies = off;\n" + str(f["definition"]).rstrip().rstrip(";") + ";"))
    for v in views:
        try:
            steps.append(Step("views", str(v["name"]), view_sql(v)))
        except ValueError as e:
            tally.fail("views", str(v["name"]), "none", f"not attempted: {e}")
    for t in tables:
        for c in t.get("columns") or []:
            if c.get("default") and not c.get("generated") and not c.get("identity"):
                steps.append(Step("defaults", f"{t['name']}.{c['name']}",
                                  f"alter table {q(str(t['name']))} alter column {ident(str(c['name']))} set default {c['default']};"))
    state = {"D": "disable trigger", "R": "enable replica trigger", "A": "enable always trigger"}
    for g in schema.get("triggers") or []:
        name = f"{g.get('table')}.{g.get('name')}"
        if g.get("definition") and reachable("triggers", str(g.get("table")), name):
            text = str(g["definition"]).rstrip().rstrip(";") + ";"
            if str(g.get("enabled")) in state:
                text += f"\nalter table {q(str(g['table']))} {state[str(g['enabled'])]} {ident(str(g['name']))};"
            steps.append(Step("triggers", name, text))
    for t in tables:
        if t.get("rls") or t.get("rls_forced"):
            text = f"alter table {q(str(t['name']))} enable row level security;" if t.get("rls") else ""
            text += f" alter table {q(str(t['name']))} force row level security;" if t.get("rls_forced") else ""
            steps.append(Step("row security", str(t["name"]), text.strip()))
    for t in tables:
        for p in t.get("policies") or []:
            name = f"{t['name']}.{p.get('name')}"
            absent = [str(r) for r in p.get("roles") or [] if r != "public" and str(r) not in roles]
            if absent:
                tally.skip("policies", name, f"role {absent[0]} is not on this server")
                continue
            try:
                steps.append(Step("policies", name, policy_sql(str(t["name"]), p)))
            except (ValueError, KeyError) as e:
                tally.fail("policies", name, "none", f"not attempted: {e}")
    # A table's or view's privileges are always set, so it ends as closed as it was.
    # A function with no entries keeps the default (anyone may run it), as it had.
    for kind_name, items in (("table", tables), ("view", views)):
        for item in items:
            step = grant_step(f"table {q(str(item['name']))}", f"{kind_name} {item['name']}", list(item.get("acl") or []), TABLE_PRIVILEGES, roles, tally)
            if step:
                steps.append(step)
    for f in schema.get("functions") or []:
        if f.get("acl") and f.get("definition"):
            signature = f"{f.get('name')}({f.get('arguments') or ''})"
            step = grant_step(f"routine {q(str(f['name']))}({f.get('arguments') or ''})", f"function {signature}", list(f["acl"]), ROUTINE_PRIVILEGES, roles, tally)
            if step:
                steps.append(step)
    return steps


# ── Running it ──────────────────────────────────────────────────────────────

def _attempt(runner: Any, sql: str) -> Optional[str]:
    """Run one step in its own transaction. None, or the error code."""
    try:
        runner.sql(f"begin;\n{sql}\ncommit;")
        return None
    except DrillError as e:
        return str(e)


def _answer(runner: Any, sql: str) -> List[str]:
    return [line.strip() for line in runner.sql(sql).splitlines() if line.strip()]


def run_steps(runner: Any, steps: List[Step], tally: Tally) -> None:
    """Run the steps in order, then keep retrying the ones that failed, in
    order, until a whole pass fixes none of them."""
    waiting: List[Tuple[Step, str]] = []
    for step in steps:
        code = _attempt(runner, step.sql)
        if code is None:
            tally.ok(step.kind)
        else:
            waiting.append((step, code))
    while waiting:
        still: List[Tuple[Step, str]] = []
        for step, _old in waiting:
            code = _attempt(runner, step.sql)
            if code is None:
                tally.ok(step.kind)
            else:
                still.append((step, code))
        if len(still) == len(waiting):
            break
        waiting = still
    for step, code in waiting:
        tally.fail(step.kind, step.name, code)


def _load_rows(folder: Path, table: Dict[str, Any], columns: List[str], timezone: str, runner: Any) -> Optional[Tuple[str, str]]:
    """None when the rows are in and match the export, else (code, what happened)."""
    target = q(str(table["name"]))
    for part in table.get("parts") or []:
        path = folder / str(part["file"])
        if not path.is_file() or sha256_file(path) != part.get("sha256"):
            return "none", "a file is missing or does not match its sha256"
    try:
        runner.sql(f"truncate {STAGE}.lines;")
        for part in table.get("parts") or []:
            runner.copy(f"{STAGE}.lines (line)", drill.copy_lines(folder / str(part["file"])))
            runner.sql(f"begin;\n{load_sql(table, columns)}\ncommit;")
        answer = (_answer(runner, drill.check_sql(table, timezone, "public")) or [""])[-1]
    except DrillError as e:
        try:
            # Half a table is worse than an empty one that is reported.
            runner.sql(f"truncate {target};")
        except DrillError:
            pass
        return str(e), "its rows could not be loaded; the table was left empty"
    count, _, checksum = answer.partition("|")
    if count != str(int(table.get("rows") or 0)):
        return "none", f"row count {count or '?'} after restore, {table.get('rows')} exported"
    if table.get("key") and checksum != str(table.get("key_checksum")):
        return "none", "the keys after restore are not the keys exported"
    return None


def restore(folder: Path, runner: Any, log: Callable[[str], None] = print, create_roles: bool = False) -> Dict[str, Any]:
    """Rebuild the run in `folder` in the database `runner` talks to.

    `runner` has sql(text) -> output and copy(target, lines), like the drill's.
    Returns {"result": "refused" or "done", "reason", "made", "failed",
    "skipped" (each {kind: count}), "failures", "skips", "rows", "tables",
    "identity_by_default": [table.column]}.
    """
    tally = Tally()
    out: Dict[str, Any] = {"result": "refused", "reason": None, "made": tally.made, "failed": tally.failed, "skipped": tally.skipped,
                           "failures": tally.failures, "skips": tally.skips, "rows": 0, "tables": 0, "identity_by_default": []}
    try:
        manifest = json.loads((folder / MANIFEST).read_text(encoding="utf-8"))
        entries = list(manifest["tables"])
    except (OSError, ValueError, KeyError, TypeError):
        out["reason"] = f"{MANIFEST} is missing from that folder or cannot be read"
        return out
    schema = manifest.get("schema") or {}
    timezone = str((manifest.get("settings") or {}).get("timezone") or "UTC")
    # Tables the backup leaves out on purpose are carried without rows from format 1 runs made after 2026-12-26.
    tables = sorted(entries + [t for t in manifest.get("left_out") or [] if isinstance(t, dict) and t.get("name")], key=lambda t: str(t.get("name")))
    try:
        if (_answer(runner, "show server_encoding;") or [""])[-1] != "UTF8":
            out["reason"] = "the target database is not UTF8"
            return out
        held = (_answer(runner, "select count(*) from pg_class c join pg_namespace n on n.oid = c.relnamespace "
                                "where n.nspname = 'public' and c.relkind in ('r', 'p', 'v', 'm', 'f', 'S');") or ["?"])[-1]
        if held != "0":
            out["reason"] = f"the target database already has {held} table(s) or other relations in schema public. A restore never overwrites, so nothing was done"
            return out
        available = set(_answer(runner, "select name from pg_available_extensions;"))
        roles = set(_answer(runner, "select rolname from pg_roles;"))
        # Fails if a schema of this name is already there, which is the point.
        runner.sql(f"create schema {STAGE}; create table {STAGE}.lines (line text);")
    except DrillError as e:
        out["reason"] = f"the target database could not be prepared ({e})"
        return out
    out["result"] = "done"

    try:
        for ext in schema.get("extensions") or []:
            name, home = str(ext.get("name")), str(ext.get("schema") or "public")
            if name not in available:
                tally.skip("extensions", name, "not available on this server")
                log(f"[restore] extension {name}: not available on this server, skipped")
                continue
            make = "" if home in ("pg_catalog", "public") else f"create schema if not exists {ident(home)};\n"
            code = _attempt(runner, f"{make}create extension if not exists {ident(name)} with schema {ident(home)};")
            tally.ok("extensions") if code is None else tally.fail("extensions", name, code)
        for role in SUPABASE_ROLES:
            if role in roles or not create_roles:
                continue
            code = _attempt(runner, f"create role {ident(role)} nologin;")
            if code is None:
                tally.ok("roles")
                roles.add(role)
            else:
                tally.fail("roles", role, code)
        for enum in schema.get("enums") or []:
            labels = ", ".join(literal(str(x)) for x in enum.get("labels") or [])
            code = _attempt(runner, f"create type {q(str(enum.get('name')))} as enum ({labels});")
            tally.ok("enums") if code is None else tally.fail("enums", str(enum.get("name")), code)

        exact: Set[str] = set()
        made: List[Dict[str, Any]] = []
        for table in tables:
            name = str(table["name"])
            real, plain = table_sql(table), plain_table_sql(table)
            code = _attempt(runner, real) if real else "none"
            if code is None:
                tally.ok("tables")
                exact.add(name)
                made.append(table)
                out["identity_by_default"] += [f"{name}.{c['name']}" for c in table.get("columns") or [] if c.get("identity")]
                continue
            if plain != real and _attempt(runner, plain) is None:
                tally.fail("tables", name, code, "made with plain columns instead, so its rows still load")
                made.append(table)
            else:
                tally.fail("tables", name, code)
        for parent in schema.get("partitioned") or []:
            tally.fail("tables", str(parent.get("name")), "none", "a partitioned table: its columns and bounds are not in the manifest")

        present = set(_answer(runner, "select sequencename from pg_sequences where schemaname = 'public';"))
        for seq in schema.get("sequences") or []:
            name = str(seq.get("name"))
            text = "" if name in present else f"create sequence {q(name)} increment by {int(seq.get('increment') or 1)};\n"
            if seq.get("last_value") is not None:
                text += f"select setval({literal(q(name))}::regclass, {int(seq['last_value'])}, true);"
            code = _attempt(runner, text) if text else None
            tally.ok("sequences") if code is None else tally.fail("sequences", name, code)

        for table in made:
            name = str(table["name"])
            if table.get("skipped") or "parts" not in table:
                tally.skip("data", name, "its rows are not in this run")
                continue
            columns = [str(c["name"]) for c in table.get("columns") or [] if not (name in exact and c.get("generated"))]
            wrong = _load_rows(folder, table, columns, timezone, runner) if columns else None
            if wrong:
                tally.fail("data", name, wrong[0], wrong[1])
                continue
            tally.ok("data")
            out["tables"] += 1
            out["rows"] += int(table.get("rows") or 0)

        steps = [s for t in made if str(t["name"]) in exact for s in counter_steps(t)]
        run_steps(runner, steps + schema_steps(manifest, made, roles, tally), tally)
    except DrillError as e:
        # Only the bookkeeping queries can land here; every object step is caught where it runs.
        out["reason"] = f"the restore stopped part way ({e})"
        tally.fail("data", "(restore)", str(e), "stopped part way")
    finally:
        try:
            runner.sql(f"drop schema if exists {STAGE} cascade;")
        except DrillError:
            pass
    return out


def totals(result: Dict[str, Any]) -> Tuple[int, int, int]:
    return tuple(sum((result.get(k) or {}).values()) for k in ("made", "failed", "skipped"))  # type: ignore[return-value]


def summary(result: Dict[str, Any]) -> List[str]:
    """What to print: counts by kind, then every failure and skip by name."""
    if result["result"] == "refused":
        return [f"[restore] REFUSED: {result['reason']}"]
    lines = [f"[restore] {result['tables']} table(s) of rows loaded and checked, {result['rows']} rows", "[restore] kind: made / failed / skipped"]
    for kind in KINDS:
        counts = [result[k].get(kind, 0) for k in ("made", "failed", "skipped")]
        if any(counts):
            lines.append(f"[restore]   {kind}: {counts[0]} / {counts[1]} / {counts[2]}")
    for f in result["failures"]:
        lines.append(f"[restore] FAILED {f['kind']} {f['name']}: SQLSTATE {f['code']}" + (f" ({f['note']})" if f.get("note") else ""))
    for s in result["skips"]:
        lines.append(f"[restore] skipped {s['kind']} {s['name']}: {s['why']}")
    if result["identity_by_default"]:
        lines.append(f"[restore] {len(result['identity_by_default'])} identity column(s) restored as BY DEFAULT (the manifest does not say which kind)")
    made, failed, skipped = totals(result)
    lines.append(f"[restore] {'DONE WITH FAILURES' if failed else 'done'}: {made} made, {failed} failed, {skipped} skipped")
    return lines


def health_notes(result: Dict[str, Any]) -> Dict[str, Any]:
    """The few numbers the health row keeps. Object names and codes only."""
    if result["result"] == "refused":
        return {"result": "refused", "why": str(result["reason"])[:200]}
    made, failed, skipped = totals(result)
    return {"result": "done", "made": made, "failed": failed, "skipped": skipped, "rows": result["rows"],
            "failed_by_kind": {k: n for k, n in result["failed"].items() if n},
            "first_failures": [f"{f['kind']} {f['name']} {f['code']}"[:120] for f in result["failures"][:12]]}


def drill_restore(folder: Path, env: Dict[str, str], log: Callable[[str], None] = print, connect: Callable[[Dict[str, str]], Any] = drill.Psql) -> Dict[str, Any]:
    """The weekly proof: a full restore into a scratch database of its own on
    the job's Postgres, removed afterwards. Only ever this machine."""
    blocked = drill.local_target(env)
    if blocked:
        return {"result": "refused", "reason": blocked}
    admin = connect(env)
    try:
        admin.sql(f"drop database if exists {DRILL_DATABASE} with (force);")
        admin.sql(f"create database {DRILL_DATABASE} template template0 encoding 'UTF8';")
    except DrillError as e:
        return {"result": "refused", "reason": f"the scratch database could not be made ({e})"}
    try:
        result = restore(folder, connect({**env, "PGDATABASE": DRILL_DATABASE}), log, create_roles=True)
    finally:
        try:
            admin.sql(f"drop database if exists {DRILL_DATABASE} with (force);")
        except DrillError:
            pass
    for line in summary(result):
        log(line)
    return result
