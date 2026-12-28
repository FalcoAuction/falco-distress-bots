"""In-memory stand-in for the Supabase client, for reader tests.

Implements the PostgREST pieces the bots use: select lists with aliases and
JSON paths ("alias:raw_payload->key->>field"), eq / neq / in_ / is_ / not_.is_ / or_
/ gt / gte / lt / lte, select(count="exact"), order by one or more columns, range and limit, update with filters, and
rpc("apply_staging_enrichment"). Every executed read is recorded in
`client.reads` as {"table", "select", "filters", "rows", "ids"} so a test can
assert what a bot asked for.

SeededClient, further down, is the strict version for a whole cycle of bots
over one database: it stores inserts, upserts and deletes, knows each table's
columns and constraints, and keeps a list of everything it could not answer.
"""
from __future__ import annotations

import copy
import json
import re


def _split(select):
    return [p.strip() for p in select.split(",") if p.strip()]


def _path(row, expr):
    """Value of "col", "col->a->b" or "col->a->>b" on a row."""
    steps = re.split(r"(->>|->)", expr.strip())
    value = row.get(steps[0].strip())
    for op, key in zip(steps[1::2], steps[2::2]):
        value = value.get(key.strip()) if isinstance(value, dict) else None
        if op == "->>" and value is not None and not isinstance(value, str):
            value = json.dumps(value)
    return value


def project(row, select):
    if select.strip() == "*":
        return copy.deepcopy(row)
    out = {}
    for part in _split(select):
        alias, expr = part.split(":", 1) if ":" in part else (None, part)
        name = (alias or re.split(r"->>|->", expr)[-1]).strip()
        out[name] = copy.deepcopy(_path(row, expr))
    return out


class _Result:
    def __init__(self, data, count=None):
        self.data = data
        self.count = count


class _Not:
    def __init__(self, query):
        self.query = query

    def is_(self, column, value):
        return self.query._add(("not.is", column, value), lambda r: _path(r, column) is not None)


class Query:
    def __init__(self, client, table):
        self.client, self.table = client, table
        self.select_text = None
        self.filters, self.tests = [], []
        self.order_by, self.desc = None, False
        self.window = None
        self.patch = None

    def _add(self, record, test):
        self.filters.append(record)
        self.tests.append(test)
        return self

    def select(self, columns="*", count=None, **_):
        self.select_text = columns
        self.count = count
        return self

    def update(self, patch):
        self.patch = patch
        return self

    def insert(self, rows, **_):
        self.client.inserts.append((self.table, rows))
        return self

    upsert = insert

    def eq(self, column, value):
        return self._add(("eq", column, value), lambda r: _path(r, column) == value)

    def neq(self, column, value):
        # SQL semantics: NULL <> 'x' is not true.
        return self._add(("neq", column, value),
                         lambda r: _path(r, column) is not None and _path(r, column) != value)

    def in_(self, column, values):
        values = list(values)
        return self._add(("in", column, values), lambda r: _path(r, column) in values)

    def is_(self, column, value):
        return self._add(("is", column, value), lambda r: _path(r, column) is None)

    @property
    def not_(self):
        return _Not(self)

    def gt(self, column, value):
        return self._add(("gt", column, value), lambda r: _path(r, column) is not None and _path(r, column) > value)

    def lt(self, column, value):
        return self._add(("lt", column, value), lambda r: _path(r, column) is not None and _path(r, column) < value)

    def gte(self, column, value):
        return self._add(("gte", column, value), lambda r: _path(r, column) is not None and _path(r, column) >= value)

    def lte(self, column, value):
        return self._add(("lte", column, value), lambda r: _path(r, column) is not None and _path(r, column) <= value)

    def or_(self, text):
        """Any of "col.is.null", "col.eq.v", "col.neq.v", comma separated."""
        tests = []
        for part in text.split(","):
            column, op, value = part.strip().split(".", 2)
            if (op, value) == ("is", "null"):
                tests.append(lambda r, c=column: _path(r, c) is None)
            elif op == "eq":
                tests.append(lambda r, c=column, v=value: _path(r, c) == v)
            elif op == "neq":
                tests.append(lambda r, c=column, v=value: _path(r, c) is not None and _path(r, c) != v)
            else:
                raise AssertionError(f"or_ part not modelled: {part}")
        return self._add(("or", text), lambda r: any(t(r) for t in tests))

    def filter(self, column, op, value):
        assert op == "eq"
        return self._add(("filter.eq", column, value),
                         lambda r: json.dumps(_path(r, column), separators=(",", ":")) == value)

    def order(self, column, desc=False, **_):
        # The first column is the one tests look at; a second order() call
        # breaks ties, as PostgREST does.
        self.orders = getattr(self, "orders", []) + [column]
        self.order_by, self.desc = self.orders[0], desc
        return self

    def range(self, start, end):
        self.window = (start, end + 1)
        return self

    def limit(self, n):
        self.window = (0, n)
        return self

    def execute(self):
        rows = [r for r in self.client.tables.setdefault(self.table, []) if all(t(r) for t in self.tests)]
        if self.patch is not None:
            for r in rows:
                r.update(copy.deepcopy(self.patch))
            self.client.updates.append({"table": self.table, "patch": copy.deepcopy(self.patch),
                                        "ids": [r.get("id") for r in rows], "filters": list(self.filters)})
            return _Result([copy.deepcopy(r) for r in rows])
        if self.select_text is None:
            return _Result([])
        total = len(rows) if getattr(self, "count", None) == "exact" else None
        if self.order_by:
            rows.sort(key=lambda r: [(_path(r, c) is None, _path(r, c)) for c in self.orders], reverse=self.desc)
        if self.window:
            rows = rows[self.window[0]:self.window[1]]
        rows = rows[:self.client.max_rows]
        self.client.reads.append({"table": self.table, "select": self.select_text,
                                  "filters": list(self.filters), "rows": len(rows),
                                  "ids": [r.get("id") for r in rows]})
        return _Result([project(r, self.select_text) for r in rows], total)


class _Rpc:
    def __init__(self, client, name, args):
        self.client, self.name, self.args = client, name, args

    def execute(self):
        self.client.rpcs.append((self.name, copy.deepcopy(self.args)))
        done = 0
        for item in self.args.get("p_rows", []):
            for r in self.client.tables.get("homeowner_requests_staging", []):
                if r.get("id") == item["id"]:
                    for src, dest in (("raw_patch", "raw_payload"), ("meta_patch", "phone_metadata")):
                        if item.get(src):
                            r[dest] = {**(r.get(dest) or {}), **copy.deepcopy(item[src])}
                    done += 1
        return _Result(done)


class FakeClient:
    def __init__(self, staging=(), live=(), max_rows=1000):
        self.tables = {"homeowner_requests_staging": [copy.deepcopy(r) for r in staging],
                       "homeowner_requests": [copy.deepcopy(r) for r in live]}
        self.max_rows = max_rows
        self.reads, self.updates, self.inserts, self.rpcs = [], [], [], []

    def table(self, name):
        return Query(self, name)

    def rpc(self, name, args):
        return _Rpc(self, name, args)

    # helpers for assertions
    def row(self, row_id, table="homeowner_requests_staging"):
        return next(r for r in self.tables[table] if r.get("id") == row_id)

    def staging_reads(self):
        return [r for r in self.reads if r["table"] == "homeowner_requests_staging"]

    def written_ids(self, table="homeowner_requests_staging"):
        ids = {i for u in self.updates if u["table"] == table for i in u["ids"]}
        if table == "homeowner_requests_staging":
            ids |= {item["id"] for _, args in self.rpcs for item in args.get("p_rows", [])}
        return sorted(ids)

    def heavy_ids(self, column, table="homeowner_requests_staging"):
        """Ids whose whole `column` object was downloaded."""
        out = set()
        for r in self.reads:
            if r["table"] == table and (r["select"].strip() == "*" or column in _split(r["select"])):
                out.update(r["ids"])
        return sorted(out)


# ── Strict stand-in for the seeded cycle test (tests/test_seeded_cycle.py) ──
#
# FakeClient above answers what it can and is lenient about the rest: an insert
# is logged but not stored, a table nobody seeded springs into being, an unknown
# builder method is an AttributeError that a bot's own `except Exception` hides.
# That is fine for a test that hands one bot one table. A whole cycle of bots
# over one database needs the opposite: writes that later bots can read back,
# and a record of every question the stand-in could not answer, kept where a
# swallowed exception cannot hide it (`client.faults`). A test must fail on a
# fault: it means the result below it was not produced the way production
# would produce it.

class Unanswerable(Exception):
    """The seeded database was asked something it does not model."""


class _StrictNot:
    def __init__(self, query):
        self.query = query

    def is_(self, column, value):
        if value not in ("null", None):
            self.query._fault(f"not_.is_({column!r}, {value!r})")
        self.query._column(column)
        return self.query._add(("not.is", column, value), lambda r: _path(r, column) is not None)

    def in_(self, column, values):
        values = list(values)
        self.query._column(column)
        return self.query._add(("not.in", column, values),
                               lambda r: _path(r, column) is not None and _path(r, column) not in values)

    def __getattr__(self, name):
        self.query._fault(f"not_.{name}()")


class StrictQuery(Query):
    """Query that stores inserts, upserts and deletes, checks every column
    against the seeded table's columns, and records what it cannot answer."""

    def __init__(self, client, table):
        super().__init__(client, table)
        self.count = None
        self.op, self.rows_in, self.conflict = "select", None, None
        self.orders = []

    # -- faults ---------------------------------------------------------------
    def _fault(self, what):
        text = f"{self.client.actor}: {self.table}.{what}"
        self.client.faults.append(text)
        raise Unanswerable(text)

    def __getattr__(self, name):
        # Only reached for a builder method this class does not have.
        if name.startswith("__"):
            raise AttributeError(name)
        self._fault(f"{name}()")

    def _column(self, expr):
        base = re.split(r"->>|->", expr.strip())[0].strip()
        if base not in self.client.columns[self.table]:
            self._fault(f"column {base!r}")
        return expr

    def _add(self, record, test):
        def safe(row):
            try:
                return test(row)
            except TypeError:
                # Postgres would compare (or refuse) by column type; a Python
                # TypeError here means the seed and the question disagree.
                self._fault(f"{record[0]} compares unlike types on {record[1]!r}")
        self.filters.append(record)
        self.tests.append(safe)
        return self

    # -- reads ----------------------------------------------------------------
    def select(self, columns="*", count=None, **other):
        if other or count not in (None, "exact"):
            self._fault(f"select(count={count!r}, {sorted(other)})")
        if columns.strip() != "*":
            for part in _split(columns):
                if "(" in part:
                    self._fault(f"select of an embedded resource or function {part!r}")
                self._column(part.split(":", 1)[1] if ":" in part else part)
        self.select_text, self.count = columns, count
        return self

    def eq(self, column, value):
        return super().eq(self._column(column), value)

    def neq(self, column, value):
        return super().neq(self._column(column), value)

    def in_(self, column, values):
        return super().in_(self._column(column), values)

    def is_(self, column, value):
        self._column(column)
        if value in ("null", None):
            return self._add(("is", column, value), lambda r: _path(r, column) is None)
        if value in (True, False, "true", "false"):
            want = value in (True, "true")
            return self._add(("is", column, value), lambda r: _path(r, column) is want)
        self._fault(f"is_({column!r}, {value!r})")

    @property
    def not_(self):
        return _StrictNot(self)

    def gt(self, column, value):
        return super().gt(self._column(column), value)

    def lt(self, column, value):
        return super().lt(self._column(column), value)

    def gte(self, column, value):
        return super().gte(self._column(column), value)

    def lte(self, column, value):
        return super().lte(self._column(column), value)

    def ilike(self, column, pattern):
        self._column(column)
        rx = re.compile("^" + ".*".join(re.escape(p) for p in str(pattern).split("%")) + "$", re.I | re.S)
        return self._add(("ilike", column, pattern),
                         lambda r: isinstance(_path(r, column), str) and bool(rx.match(_path(r, column))))

    def or_(self, text):
        """Comma separated "column.op.value" terms: is.null, not.is.null, eq,
        neq, gt, gte, lt, lte, in.(a,b). A column may be a JSON path. Values
        compare as text, as they arrive in a PostgREST URL: right for the
        text, date and ->> text columns the bots use here, and a fault for a
        number, which text would order wrongly."""
        terms, depth, start = [], 0, 0
        for i, ch in enumerate(text + ","):
            depth += (ch == "(") - (ch == ")")
            if ch == "," and depth == 0:
                terms.append(text[start:i].strip())
                start = i + 1
        compare = {"gt": lambda a, b: a > b, "gte": lambda a, b: a >= b, "lt": lambda a, b: a < b, "lte": lambda a, b: a <= b}
        tests = []
        for term in terms:
            m = re.fullmatch(r"([^.()]+)\.(not\.is|is|eq|neq|in|gte|gt|lte|lt)\.(.*)", term)
            if not m or (m[2] in ("is", "not.is") and m[3] != "null") or (m[2] == "in" and not re.fullmatch(r"\([^()]*\)", m[3])):
                self._fault(f"or_ term {term!r}")
            column, op, value = self._column(m[1]), m[2], m[3]

            def text_of(r, c=column, op=op, term=term):
                found = _path(r, c)
                if op in compare and isinstance(found, (int, float)) and not isinstance(found, bool):
                    self._fault(f"or_ term {term!r} orders a number")
                return None if found is None else str(found)
            if op == "is":
                tests.append(lambda r, t=text_of: t(r) is None)
            elif op == "not.is":
                tests.append(lambda r, t=text_of: t(r) is not None)
            elif op == "eq":
                tests.append(lambda r, t=text_of, v=value: t(r) == v)
            elif op == "neq":
                tests.append(lambda r, t=text_of, v=value: t(r) is not None and t(r) != v)
            elif op in compare:
                tests.append(lambda r, t=text_of, v=value, f=compare[op]: t(r) is not None and f(t(r), v))
            else:
                wanted = [v.strip() for v in value[1:-1].split(",")]
                tests.append(lambda r, t=text_of, w=wanted: t(r) in w)
        return self._add(("or", text), lambda r: any(t(r) for t in tests))

    def filter(self, column, op, value):
        if op != "eq":
            self._fault(f"filter({column!r}, {op!r})")
        return super().filter(self._column(column), op, value)

    def order(self, column, desc=False, **other):
        if set(other) - {"nullsfirst"}:
            self._fault(f"order({column!r}, {sorted(other)})")
        self.orders.append((self._column(column), bool(desc), other.get("nullsfirst")))
        return self

    def range(self, start, end):
        self.window = (start, end + 1)
        return self

    def limit(self, n):
        self.window = (0, n)
        return self

    # -- writes ---------------------------------------------------------------
    def _write(self, op, rows, conflict=None):
        if self.op != "select" or self.select_text is not None:
            self._fault(f"{op}() after {self.op}()")
        many = isinstance(rows, list)
        rows = rows if many else [rows]
        for row in rows:
            if not isinstance(row, dict):
                self._fault(f"{op}() of a {type(row).__name__}")
            for column in row:
                self._column(column)
        self.op, self.rows_in, self.conflict = op, copy.deepcopy(rows), conflict
        return self

    def update(self, patch):
        self._write("update", patch)
        self.patch = self.rows_in[0]
        return self

    def insert(self, rows, **other):
        if other:
            self._fault(f"insert({sorted(other)})")
        return self._write("insert", rows)

    def upsert(self, rows, on_conflict=None, **other):
        if set(other) - {"ignore_duplicates"} or other.get("ignore_duplicates"):
            self._fault(f"upsert({sorted(other)})")
        keys = [k.strip() for k in (on_conflict or self.client.primary.get(self.table, "id")).split(",")]
        if keys not in self.client.unique.get(self.table, [["id"]]):
            # Postgres refuses ON CONFLICT on columns with no unique index.
            self._fault(f"upsert(on_conflict={','.join(keys)!r}) has no unique index in the seed")
        return self._write("upsert", rows, keys)

    def delete(self):
        self.op = "delete"
        return self

    # -- execute --------------------------------------------------------------
    def _sorted(self, rows):
        for column, desc, nullsfirst in reversed(self.orders):
            first = desc if nullsfirst is None else nullsfirst      # Postgres: NULLS FIRST on DESC by default
            present = [r for r in rows if _path(r, column) is not None]
            absent = [r for r in rows if _path(r, column) is None]
            try:
                present.sort(key=lambda r: _path(r, column), reverse=desc)
            except TypeError:
                self._fault(f"order by {column!r} over unlike types")
            rows = absent + present if first else present + absent
        return rows

    def _check(self, row):
        """Refuse what the table's constraints refuse. Kept in `refused`: a bot
        that catches the error and reports success has still lost the write."""
        check = self.client.checks.get(self.table)
        problem = check(row) if check else None
        if problem:
            self.client.refused.append(f"{self.client.actor}: {self.table}: {problem}")
            raise RuntimeError(f"new row for relation {self.table} violates check constraint ({problem})")

    def _log(self, op, before, after):
        """One entry per row written: who, where, and which columns changed."""
        for old, new in zip(before, after):
            row = new if new is not None else old
            changed = sorted(k for k in set(old or {}) | set(new or {}) if (old or {}).get(k) != (new or {}).get(k))
            self.client.writes.append({"bot": self.client.actor, "table": self.table, "op": op,
                                       "id": row.get(self.client.primary.get(self.table, "id")),
                                       "changed": changed, "before": old, "after": copy.deepcopy(new)})

    def execute(self):
        client = self.client
        if self.table not in client.tables:
            self._fault("(no such table in the seed)")
        client.asked.append((client.actor, self.table, self.op))
        table = client.tables[self.table]
        if self.op in ("insert", "upsert"):
            if self.filters:
                self._fault(f"{self.op}() with filters")
            before, after = [], []
            for incoming in self.rows_in:
                found = None
                if self.op == "upsert":
                    found = next((r for r in table if all(r.get(k) == incoming.get(k) for k in self.conflict)), None)
                if found is None:
                    row = client.new_row(self.table, incoming)
                    for keys in client.unique.get(self.table, []):
                        if all(row.get(k) is not None for k in keys) and any(
                                all(r.get(k) == row.get(k) for k in keys) for r in table):
                            # A bot may catch this and go on, as it may in production: not a fault.
                            raise RuntimeError(f"duplicate key value violates unique constraint on {self.table}({','.join(keys)})")
                    self._check(row)
                    table.append(row)
                    before.append(None)
                else:
                    self._check({**found, **incoming})
                    before.append(copy.deepcopy(found))
                    found.update(copy.deepcopy(incoming))
                    row = found
                after.append(row)
            self._log(self.op, before, after)
            client.inserts.append((self.table, copy.deepcopy(self.rows_in)))
            return _Result([copy.deepcopy(r) for r in after])
        rows = [r for r in table if all(t(r) for t in self.tests)]
        if self.op in ("update", "delete"):
            if not self.filters:
                self._fault(f"{self.op}() with no filter")      # PostgREST refuses it too
            before = [copy.deepcopy(r) for r in rows]
            if self.op == "delete":
                for r in rows:
                    table.remove(r)
                self._log("delete", before, [None] * len(before))
                return _Result(before)
            for r in rows:
                self._check({**r, **self.patch})
            for r in rows:
                r.update(copy.deepcopy(self.patch))
            self._log("update", before, rows)
            client.updates.append({"table": self.table, "patch": copy.deepcopy(self.patch),
                                   "ids": [r.get("id") for r in rows], "filters": list(self.filters)})
            return _Result([copy.deepcopy(r) for r in rows])
        if self.select_text is None:
            self._fault("execute() with nothing to do")
        total = len(rows) if self.count == "exact" else None
        rows = self._sorted(rows)
        if self.window:
            rows = rows[self.window[0]:self.window[1]]
        rows = rows[:client.max_rows]
        client.reads.append({"table": self.table, "select": self.select_text, "filters": list(self.filters),
                             "rows": len(rows), "ids": [r.get("id") for r in rows], "bot": client.actor,
                             "ordered": [o[0] for o in self.orders], "window": self.window})
        return _Result([project(r, self.select_text) for r in rows], total)


class _StrictRpc:
    def __init__(self, client, name, args):
        self.client, self.name, self.args = client, name, args

    def execute(self):
        client = self.client
        handler = client.functions.get(self.name)
        if handler is None:
            text = f"{client.actor}: rpc {self.name}"
            client.faults.append(text)
            raise Unanswerable(text)
        client.asked.append((client.actor, f"rpc {self.name}", "rpc"))
        client.rpcs.append((self.name, copy.deepcopy(self.args)))
        return _Result(handler(client, copy.deepcopy(self.args or {})))


def apply_staging_enrichment(client, args):
    """What the database function does: merge each row's raw_patch into
    raw_payload and meta_patch into phone_metadata, top-level keys only."""
    done = 0
    for item in args.get("p_rows", []):
        for r in client.tables["homeowner_requests_staging"]:
            if r.get("id") == item["id"]:
                old = copy.deepcopy(r)
                for src, dest in (("raw_patch", "raw_payload"), ("meta_patch", "phone_metadata")):
                    if item.get(src):
                        r[dest] = {**(r.get(dest) or {}), **copy.deepcopy(item[src])}
                client.writes.append({"bot": client.actor, "table": "homeowner_requests_staging", "op": "rpc",
                                      "id": r["id"], "changed": sorted(k for k in r if r[k] != old.get(k)),
                                      "before": old, "after": copy.deepcopy(r)})
                done += 1
    return done


class SeededClient(FakeClient):
    """One in-memory database for a whole cycle of bots.

    tables:    {table: [rows]}. Every table a bot may touch must be here, even
               if empty, and `columns` must name its columns: a table or column
               outside the seed is a fault, not an empty answer.
    unique:    {table: [[column, ...], ...]} unique indexes, for upserts.
    checks:    {table: row -> None or what is wrong}: the table's constraints.
               A refused write raises and is kept in `refused`.
    functions: {rpc name: handler(client, args)}.
    actor:     set by the test to the bot that is running; every write in
               `writes` and every fault carries it.
    """

    def __init__(self, tables, columns, *, unique=None, functions=None, primary=None, defaults=None, checks=None,
                 max_rows=1000):
        self.tables = {name: [copy.deepcopy(r) for r in rows] for name, rows in tables.items()}
        self.columns = {name: set(cols) for name, cols in columns.items()}
        self.unique = unique or {}
        self.primary = primary or {}
        self.functions = dict(functions or {})
        self.max_rows = max_rows
        self.actor = "test"
        self.reads, self.updates, self.inserts, self.rpcs = [], [], [], []
        self.defaults, self.checks = defaults or {}, checks or {}
        self.writes, self.faults, self.asked, self.refused = [], [], [], []
        self._serial = 0

    def new_row(self, table, incoming):
        """Column defaults the database would supply on insert."""
        self._serial += 1
        row = {column: None for column in self.columns[table]}
        if "id" in row:
            row["id"] = f"f0000000-0000-4000-8000-{self._serial:012d}"
        for stamp in ("created_at", "staged_at", "updated_at", "seen_at", "fetched_at"):
            if stamp in row:
                row[stamp] = self.clock()
        row.update(copy.deepcopy(self.defaults.get(table, {})))
        row.update(copy.deepcopy(incoming))
        return row

    @staticmethod
    def clock():
        from datetime import datetime, timezone
        return datetime.now(timezone.utc).isoformat()

    def table(self, name):
        if name not in self.tables:
            text = f"{self.actor}: table {name}"
            self.faults.append(text)
            raise Unanswerable(text)
        return StrictQuery(self, name)

    def rpc(self, name, args=None):
        return _StrictRpc(self, name, args)

    def snapshot(self):
        return copy.deepcopy(self.tables)
