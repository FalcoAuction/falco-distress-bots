"""Weekly database backup: export paging, files, the restore drill, storage.

Everything outside the process is faked: FakeProject answers the REST and
Storage calls the backup makes, FakePg stands in for psql. What the fakes
cannot show (real PostgREST quoting, real COPY and json_populate_record) is
covered by the site repo's tests/backup-manifest-sql.cjs and by a first run.
Every row here is invented.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import re
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import unquote

from src.bots import _db_backup as core
from src.bots import _db_backup_drill as drill
from src.bots import db_backup

SECRET = "ZZSECRET"          # in every fixture row; must never reach a log or a health row
ENV = {"NEXT_PUBLIC_SUPABASE_URL": "https://project.invalid", "SUPABASE_SERVICE_ROLE_KEY": "KEYVALUE-not-real"}
STARTED = datetime(2026, 12, 27, 8, 0, 0, tzinfo=timezone.utc)


class Response:
    def __init__(self, status=200, body=b"", headers=None):
        self.status_code = status
        self.content = body if isinstance(body, bytes) else json.dumps(body).encode("utf-8")
        self.headers = headers or {}


def column(name, type_="text", kind="b"):
    return {"name": name, "type": type_, "type_kind": kind, "type_schema": "pg_catalog", "not_null": False, "default": None, "generated": False, "identity": False}


def _tree(text, at):
    """Parse "(a.gt."1",and(a.eq."1",b.gt."x"))" into nested lists."""
    assert text[at] == "(", text
    at += 1
    terms = []
    while True:
        if text.startswith("and(", at):
            inner, at = _tree(text, at + 3)
            terms.append(("and", inner))
        else:
            found = re.compile(r'("(?:[^"\\]|\\.)*"|[A-Za-z_][A-Za-z0-9_]*)\.(gt|eq)\."((?:[^"\\]|\\.)*)"').match(text, at)
            assert found, text[at:]
            name = found.group(1)
            name = re.sub(r"\\(.)", r"\1", name[1:-1]) if name.startswith('"') else name
            terms.append((name, found.group(2), re.sub(r"\\(.)", r"\1", found.group(3))))
            at = found.end()
        if text[at] == ",":
            at += 1
        else:
            assert text[at] == ")", text[at:]
            return terms, at + 1


def _typed(row_value, text):
    return int(text) if isinstance(row_value, int) and not isinstance(row_value, bool) else text


def _holds(row, term):
    if term[0] == "and":
        return all(_holds(row, t) for t in term[1])
    name, op, text = term
    value = _typed(row[name], text)
    return row[name] > value if op == "gt" else row[name] == value


class FakeProject:
    """The REST and Storage answers the backup relies on, held in memory."""

    def __init__(self):
        self.tables = {}          # name -> {"meta": manifest entry, "rows": [raw JSON text]}
        self.has_manifest = True
        self.bucket = None        # None (missing) or {"public": bool}
        self.created_public = False
        self.objects = {}         # path inside the bucket -> bytes
        self.health = []
        self.calls = []
        self.fail = []            # [(test(method, path, params), Response, times)]
        self.on_page = None       # called before every table read
        self.max_rows = 1000

    def add(self, name, rows, primary_key=(), unique_keys=(), columns=None, estimate=None):
        raw = [r if isinstance(r, str) else json.dumps(r) for r in rows]
        names = list(json.loads(raw[0])) if raw else list(primary_key) or ["id"]
        self.tables[name] = {"rows": raw, "meta": {
            "name": name, "columns": columns or [column(n) for n in names], "primary_key": list(primary_key), "unique_keys": [list(k) for k in unique_keys],
            "estimated_rows": len(raw) if estimate is None else estimate, "total_bytes": 8192, "is_partition": False,
            "rls": True, "rls_forced": False, "policies": [], "acl": []}}

    def manifest(self):
        return {"version": 1, "settings": {"timezone": "UTC", "server_encoding": "UTF8"}, "tables": [t["meta"] for t in self.tables.values()],
                "schema": {"views": [{"name": "a_view", "definition": "SELECT 1"}], "functions": [], "indexes": [], "constraints": [], "triggers": [], "enums": []}}

    def __call__(self, method, url, headers=None, params=None, data=None, timeout=None):
        assert url.startswith(ENV["NEXT_PUBLIC_SUPABASE_URL"] + "/")
        assert headers["apikey"] == ENV["SUPABASE_SERVICE_ROLE_KEY"]
        path = url[len(ENV["NEXT_PUBLIC_SUPABASE_URL"]):]
        params = dict(params or {})
        body = data.read() if hasattr(data, "read") else data
        self.calls.append((method, path, params))
        for i, (test, response, times) in enumerate(self.fail):
            if test(method, path, params):
                if times <= 1:
                    self.fail.pop(i)
                else:
                    self.fail[i] = (test, response, times - 1)
                if isinstance(response, Exception):
                    raise response
                return response
        if path == "/rest/v1/rpc/backup_manifest":
            return Response(200, self.manifest()) if self.has_manifest else Response(404, {"code": "PGRST202", "message": "no function"})
        if path == "/rest/v1/bot_run_health":
            self.health.append(json.loads(body))
            return Response(201)
        if path.startswith("/rest/v1/"):
            return self._rows(unquote(path[len("/rest/v1/"):]), params, headers)
        return self._storage(method, path, body)

    def _rows(self, name, params, headers):
        if self.on_page:
            self.on_page(name, params)
        rows = [json.loads(r) for r in self.tables[name]["rows"]]
        raw = dict(zip(map(id, rows), self.tables[name]["rows"]))
        for key, value in params.items():
            if key == "or":
                terms, _ = _tree(value, 0)
                rows = [r for r in rows if any(_holds(r, t) for t in terms)]
            elif key not in ("select", "order", "limit", "offset"):
                op, text = value.split(".", 1)
                assert op == "gt"
                rows = [r for r in rows if r[key] > _typed(r[key], text)]
        if params.get("order"):
            columns = [c.rsplit(".", 1)[0].strip('"') for c in params["order"].split(",")]
            rows.sort(key=lambda r: tuple(r[c] for c in columns))
        total = len(rows)
        start = int(params.get("offset", 0))
        rows = rows[start:start + min(int(params["limit"]), self.max_rows)]
        # Postgres puts a line end between the rows of json_agg.
        text = "[" + ", \n ".join(raw[id(r)] for r in rows) + "]"
        sent = {"Content-Range": f"{start}-{start + len(rows) - 1}/{total}" if rows else f"*/{total}"} if "count=exact" in (headers.get("Prefer") or "") else {}
        return Response(200, text.encode("utf-8"), sent)

    def _storage(self, method, path, body):
        if path == f"/storage/v1/bucket/{core.BUCKET}":
            return Response(200, {"id": core.BUCKET, **self.bucket}) if self.bucket else Response(400, getattr(self, "missing_bucket", None) or {"statusCode": "404", "error": "Bucket not found"})
        if path == "/storage/v1/bucket":
            self.bucket = {"public": bool(json.loads(body)["public"]) or self.created_public}
            return Response(200, {"name": core.BUCKET})
        if path == f"/storage/v1/object/list/{core.BUCKET}":
            prefix = json.loads(body)["prefix"]
            names = {}
            for held, content in self.objects.items():
                if held.startswith(prefix):
                    first, _, rest = held[len(prefix):].partition("/")
                    names[first] = None if rest else len(content)
            return Response(200, [{"name": n, "id": None if size is None else "file", "metadata": None if size is None else {"size": size}} for n, size in sorted(names.items())])
        prefix = f"/storage/v1/object/{core.BUCKET}"
        if method == "DELETE" and path == prefix:
            for held in json.loads(body)["prefixes"]:
                self.objects.pop(held, None)
            return Response(200, [])
        if method == "POST" and path.startswith(prefix + "/"):
            self.objects[path[len(prefix) + 1:]] = body
            return Response(200, {"Key": "stored"})
        if method == "GET" and path.startswith(prefix + "/"):
            held = self.objects.get(path[len(prefix) + 1:])
            return Response(200, held) if held is not None else Response(400, {"statusCode": "404", "error": "not_found"})
        raise AssertionError(f"unexpected call {method} {path}")

    def stored_run(self, stamp, marker="ok", size=1000):
        self.bucket = self.bucket or {"public": False}
        self.objects[f"runs/{stamp}/manifest.json"] = b"x" * size
        if marker:
            self.objects[f"runs/{stamp}/COMPLETE.{marker}.json"] = b"{}"

    def stamps(self):
        return sorted({p.split("/")[1] for p in self.objects if p.startswith("runs/")})


class FakePg:
    """Stands in for psql: keeps staged lines and loaded rows, and answers
    the count and key checksum the way the real SQL would."""

    def __init__(self):
        self.stage, self.tables, self.statements = [], {}, []
        self.encoding = "UTF8"
        self.spoil = None         # (table, change(rows)) applied as the rows are loaded
        self.fail_on = None       # raise DrillError when a statement contains this

    def sql(self, text):
        self.statements.append(text)
        if self.fail_on and self.fail_on in text:
            raise drill.DrillError("22P02")
        if text.startswith("show server_encoding"):
            return self.encoding + "\n"
        made = re.match(r'create table backup_drill\."(.+?)" \(', text)
        if made:
            self.tables[made.group(1)], self.stage = [], []
        loaded = re.match(r'insert into backup_drill\."(.+?)" select', text)
        if loaded:
            rows = [json.loads(line, parse_float=core.RawNumber) for line in self.stage]
            if self.spoil and self.spoil[0] == loaded.group(1):
                rows = self.spoil[1](rows)
            self.tables[loaded.group(1)] += rows
            self.stage = []
        counted = re.search(r'from backup_drill\."(.+?)";$', text) if "select count(*)" in text else None
        if counted:
            rows, key = self.tables[counted.group(1)], re.findall(r'to_json\("(.+?)"\)', text)
            return f"{len(rows)}|" + (str(sum(core.key_part([core.key_text(r[c]) for c in key]) for r in rows)) if key else "") + "\n"
        return ""

    def copy(self, target, lines):
        assert target == "backup_drill_stage.lines (line)"
        for line in lines:
            assert line.endswith(b"\n") and b"\t" not in line
            self.stage.append(re.sub(rb"\\(.)", lambda m: b"\t" if m.group(1) == b"t" else m.group(1), line[:-1]).decode("utf-8"))


def lines_of(folder, entry):
    out = []
    for part in entry["parts"]:
        with gzip.open(Path(folder) / part["file"], "rb") as f:
            out += f.read().decode("utf-8").splitlines()
    return out


class Harness(unittest.TestCase):
    def setUp(self):
        self.project, self.pg = FakeProject(), FakePg()
        self.logs, self.sleeps = [], []
        self.tick = 0.0

    def run_backup(self, options=None, env=None, runner="fake"):
        return db_backup.backup(dict(ENV if env is None else env), http=self.project, runner=self.pg if runner == "fake" else runner,
                                sleep=self.sleeps.append, log=self.logs.append, clock=lambda: self.tick, started=STARTED,
                                options={"page_rows": 3, **(options or {})})

    def stored_manifest(self, stamp="2026-12-27T080000Z"):
        return json.loads(self.project.objects[f"runs/{stamp}/manifest.json"])

    def stored_lines(self, name, stamp="2026-12-27T080000Z"):
        entry = next(t for t in self.stored_manifest(stamp)["tables"] if t["name"] == name)
        out = []
        for part in entry["parts"]:
            content = self.project.objects[f"runs/{stamp}/{part['file']}"]
            self.assertEqual(hashlib.sha256(content).hexdigest(), part["sha256"])
            self.assertEqual(len(content), part["bytes"])
            out += gzip.decompress(content).decode("utf-8").splitlines()
        return out

    def assert_nothing_private_logged(self):
        said = "\n".join(self.logs) + json.dumps(self.project.health)
        self.assertNotIn(SECRET, said)
        self.assertNotIn(ENV["SUPABASE_SERVICE_ROLE_KEY"], said)
        self.assertNotIn("project.invalid", said)


def people(n, start=1):
    return [{"id": i, "note": f"{SECRET} row {i}"} for i in range(start, start + n)]


class ExportPaging(Harness):
    def test_every_shape_of_table_is_exported_restored_and_stored(self):
        p = self.project
        p.add("exactly_one_page", people(3), primary_key=["id"])
        p.add("empty", [], primary_key=["id"])
        p.add("many_pages", people(8), primary_key=["id"])
        pairs = [{"day": d, "source": s, "n": f"{SECRET} {d} {s}"} for d in ("2026-12-01", "2026-12-02", "2026-12-03")
                 for s in ("a,b", 'quo"te', "back\\slash", "par(en)", "z.dot")]
        p.add("pair_key", pairs, primary_key=["day", "source"])
        p.add("unique_only", [{"code": c, "v": SECRET} for c in ("k1", "k2", "k3", "k4")], unique_keys=[["code"]])
        p.add("keyless_small", [{"line": f"{SECRET} {i}"} for i in range(5)])
        # A long number and a decimal must be stored as the database wrote them.
        p.add("exact_numbers", ['{"id": 12345678901234567890, "amount": 0.10, "big": 123456789.123456789012345678, "note": "' + SECRET + ' \\u00e9 tab\\there"}'], primary_key=["id"])
        result = self.run_backup()
        self.assertEqual((result["status"], result["reason"], result["recorded"]), ("ok", None, True))

        m = self.stored_manifest()
        by_name = {t["name"]: t for t in m["tables"]}
        self.assertEqual({n: t["rows"] for n, t in by_name.items()},
                         {"exactly_one_page": 3, "empty": 0, "many_pages": 8, "pair_key": 15, "unique_only": 4, "keyless_small": 5, "exact_numbers": 1})
        self.assertEqual(by_name["empty"]["parts"], [])
        self.assertEqual([json.loads(x)["id"] for x in self.stored_lines("many_pages")], list(range(1, 9)))
        self.assertEqual(sorted((json.loads(x)["day"], json.loads(x)["source"]) for x in self.stored_lines("pair_key")), sorted((r["day"], r["source"]) for r in pairs))
        self.assertEqual(len(set(self.stored_lines("pair_key"))), 15)
        self.assertEqual(self.stored_lines("exact_numbers"), [p.tables["exact_numbers"]["rows"][0]])
        self.assertEqual((by_name["pair_key"]["read_by"], by_name["unique_only"]["key"], by_name["keyless_small"]["read_by"]), ("key", ["code"], "whole"))
        self.assertEqual(m["schema"]["views"][0]["name"], "a_view")
        self.assertEqual((m["started_at"], m["totals"]["rows"]), (STARTED.isoformat(), 36))
        self.assertTrue(m["finished_at"])

        # Paging: a full page is followed by one more request, which comes back empty.
        reads = lambda name: [c for c in p.calls if c[1] == f"/rest/v1/{name}"]
        self.assertEqual(len(reads("exactly_one_page")), 2)
        self.assertEqual(len(reads("empty")), 1)
        self.assertEqual(len(reads("many_pages")), 4)
        self.assertEqual(reads("many_pages")[1][2], {"select": "*", "order": "id.asc", "limit": "3", "id": "gt.3"})
        self.assertEqual(reads("pair_key")[1][2]["or"], '(day.gt."2026-12-01",and(day.eq."2026-12-01",source.gt."par(en)"))')
        self.assertEqual(reads("pair_key")[0][2]["order"], "day.asc,source.asc")
        # Gentle: a pause before every page but the first.
        self.assertEqual(self.sleeps.count(core.PAGE_SLEEP), len([c for c in p.calls if c[0] == "GET" and c[1].startswith("/rest/v1/")]) - 1)

        # The drill loaded what was exported, and the run was stored whole.
        self.assertEqual({n: len(rows) for n, rows in self.pg.tables.items()}, {n: t["rows"] for n, t in by_name.items()})
        self.assertIn("drop schema if exists backup_drill cascade", self.pg.statements[-1])
        self.assertEqual(p.bucket, {"public": False})
        self.assertIn("runs/2026-12-27T080000Z/COMPLETE.ok.json", p.objects)
        marker = json.loads(p.objects["runs/2026-12-27T080000Z/COMPLETE.ok.json"])
        self.assertEqual(marker["manifest_sha256"], hashlib.sha256(p.objects["runs/2026-12-27T080000Z/manifest.json"]).hexdigest())
        self.assertEqual(marker["drill"]["count_only"], ["keyless_small"])

        row = p.health[0]
        self.assertEqual((row["bot_source"], row["status"], row["fetched_count"], row["parsed_count"], row["error_message"]), ("db_backup", "ok", 7, 36, None))
        notes = row["notes"]
        self.assertEqual((notes["tables"], notes["rows"], notes["drill"], notes["skipped"], notes["prefix"]), (7, 36, "passed", [], "db-backups/runs/2026-12-27T080000Z"))
        self.assertEqual(notes["bytes"], sum(len(v) for k, v in p.objects.items() if not k.endswith("COMPLETE.ok.json")))
        self.assertLess(len(json.dumps(row)), 2000)
        self.assert_nothing_private_logged()
        self.assertTrue(any("many_pages: 8 rows" in line for line in self.logs))

    def test_a_page_that_fails_is_retried_and_the_table_is_still_whole(self):
        self.project.add("flaky", people(7), primary_key=["id"])
        self.project.fail = [(lambda m, path, q: path == "/rest/v1/flaky" and q.get("id") == "gt.3", Response(503, {"message": f"{SECRET} upstream"}), 2),
                             (lambda m, path, q: path == "/rest/v1/flaky" and q.get("id") == "gt.6", ConnectionError(f"{SECRET} reset"), 1)]
        result = self.run_backup()
        self.assertEqual(result["status"], "ok")
        self.assertEqual([json.loads(x)["id"] for x in self.stored_lines("flaky")], list(range(1, 8)))
        self.assertEqual([s for s in self.sleeps if s != core.PAGE_SLEEP], [2.0, 4.0, 2.0])
        self.assert_nothing_private_logged()

    def test_a_wide_page_that_keeps_failing_is_asked_for_in_smaller_pages(self):
        self.project.add("wide", people(60), primary_key=["id"])
        self.project.fail = [(lambda m, path, q: path == "/rest/v1/wide" and int(q["limit"]) > 25, Response(500, {"code": "57014"}), 10 ** 6)]
        result = self.run_backup({"page_rows": 100})
        self.assertEqual((result["status"], len(self.stored_lines("wide"))), ("ok", 60))
        self.assertTrue(any("wide: HTTP 500 57014, asking for 25 rows a page" in line for line in self.logs))

    def test_a_table_that_grows_during_the_export_gives_no_doubles_and_no_gaps_ahead(self):
        self.project.add("growing", [{"id": i, "note": SECRET} for i in (10, 20, 30, 40, 50)], primary_key=["id"])
        seen = []

        def grow(name, params):
            seen.append(params)
            if len(seen) == 2:      # after the first page: one row behind the reader, two ahead
                self.project.tables["growing"]["rows"] += [json.dumps({"id": i, "note": SECRET}) for i in (5, 45, 60)]
        self.project.on_page = grow
        result = self.run_backup()
        ids = [json.loads(x)["id"] for x in self.stored_lines("growing")]
        self.assertEqual(ids, [10, 20, 30, 40, 45, 50, 60])
        self.assertEqual((result["status"], result["notes"]["rows"], len(self.pg.tables["growing"])), ("ok", 7, 7))

    def test_a_server_that_caps_pages_below_the_page_size_loses_nothing(self):
        self.project.add("capped", people(10), primary_key=["id"])
        self.project.max_rows = 2
        self.run_backup({"page_rows": 5})
        self.assertEqual(len(self.stored_lines("capped")), 10)

    def test_a_keyless_table_is_paged_in_full_column_order_and_counted(self):
        rows = [{"a": i % 3, "b": f"{SECRET}{i:02d}"} for i in range(11)]
        self.project.add("keyless", rows, columns=[column("a", "integer"), column("b")])
        result = self.run_backup({"whole_rows": 4})
        self.assertEqual(result["status"], "ok")
        self.assertEqual(sorted(self.stored_lines("keyless")), sorted(json.dumps(r) for r in rows))
        reads = [c[2] for c in self.project.calls if c[1] == "/rest/v1/keyless"]
        self.assertEqual([(r["order"], r["offset"]) for r in reads], [("a.asc,b.asc", "0"), ("a.asc,b.asc", "4"), ("a.asc,b.asc", "8")])

    def test_tables_that_cannot_be_read_safely_are_skipped_loudly_and_the_run_is_partial(self):
        p = self.project
        p.add("fine", people(2), primary_key=["id"])
        p.add("denied", people(2), primary_key=["id"])
        p.add("keyless_huge", [{"line": SECRET}], estimate=core.KEYLESS_MAX_ROWS + 1)
        p.add("keyless_json", [{"doc": {"k": SECRET + str(i)}} for i in range(6)], columns=[column("doc", "jsonb")])
        p.add("keyless_changing", [{"a": i} for i in range(9)], columns=[column("a", "integer")])
        p.fail = [(lambda m, path, q: path == "/rest/v1/denied", Response(403, {"code": "42501", "message": f"permission denied {SECRET}"}), 10 ** 6)]

        def change(name, params):
            if name == "keyless_changing" and params.get("offset") == "4":
                p.tables[name]["rows"].append(json.dumps({"a": 99}))
        p.on_page = change
        result = self.run_backup({"whole_rows": 4})
        self.assertEqual(result["status"], "partial")
        self.assertEqual(result["notes"]["skipped"], ["denied", "keyless_changing", "keyless_huge", "keyless_json"])
        why = result["notes"]["skipped_why"]
        self.assertEqual(why["denied"], "HTTP 403 42501")
        self.assertIn("changed while it was read", why["keyless_changing"])
        self.assertIn(f"about {core.KEYLESS_MAX_ROWS + 1} rows", why["keyless_huge"])
        self.assertIn("cannot be put in order", why["keyless_json"])
        self.assertEqual(len([line for line in self.logs if line.startswith("::warning::[backup] SKIPPED ")]), 4)
        # Stored, marked partial, with no file left from a skipped table.
        self.assertIn("runs/2026-12-27T080000Z/COMPLETE.partial.json", p.objects)
        self.assertEqual(len([k for k in p.objects if k.endswith(".ndjson.gz")]), 1)
        self.assertEqual(self.stored_manifest()["skipped"], why)
        self.assertEqual((p.health[0]["status"], p.health[0]["fetched_count"]), ("partial", 1))
        self.assertIn("4 table(s) could not be exported safely", p.health[0]["error_message"])
        self.assert_nothing_private_logged()

    def test_repeated_errors_stop_the_run_instead_of_hammering_the_database(self):
        for i in range(8):
            self.project.add(f"t{i}", people(2), primary_key=["id"])
        self.project.fail = [(lambda m, path, q: m == "GET" and path.startswith("/rest/v1/t"), Response(500, {"message": SECRET}), 10 ** 6)]
        result = self.run_backup()
        self.assertEqual((result["status"], result["reason"]), ("failed", f"{core.HARD_STOP_FAILURES} requests failed in a row"))
        self.assertEqual(len([c for c in self.project.calls if c[0] == "GET"]), core.HARD_STOP_FAILURES)
        self.assertEqual((self.project.objects, self.project.health[0]["status"]), ({}, "failed"))
        self.assert_nothing_private_logged()

    def test_the_time_budget_skips_the_remaining_tables(self):
        self.project.add("a_first", people(2), primary_key=["id"])
        self.project.add("b_late", people(2), primary_key=["id"])
        self.project.on_page = lambda name, params: setattr(self, "tick", 41 * 60)
        result = self.run_backup()
        self.assertEqual((result["status"], result["notes"]["skipped"]), ("partial", ["b_late"]))


class Files(unittest.TestCase):
    def test_rows_are_split_into_parts_under_the_size_limit(self):
        with tempfile.TemporaryDirectory() as folder:
            out = core.PartWriter(Path(folder), "t0001_x", part_bytes=4000)
            rows = [json.dumps({"id": i, "pad": hashlib.sha256(str(i).encode()).hexdigest() * 4}) for i in range(400)]
            for row in rows:
                out.add(row)
            parts = out.close()
            self.assertGreater(len(parts), 3)
            self.assertEqual(sum(p["rows"] for p in parts), 400)
            # A part may run past the line by what was written since the last check, no more.
            self.assertTrue(all(p["bytes"] < 4000 + out.flush_every + 600 for p in parts), [p["bytes"] for p in parts])
            self.assertEqual([p["file"] for p in parts], [f"t0001_x.part{i:04d}.ndjson.gz" for i in range(1, len(parts) + 1)])
            self.assertEqual(lines_of(folder, {"parts": parts}), rows)
            for p in parts:
                self.assertEqual(core.sha256_file(Path(folder) / p["file"]), p["sha256"])
            out.abort()
            self.assertEqual(list(Path(folder).iterdir()), [])

    def test_a_row_is_stored_as_sent_on_one_line(self):
        text = '[{"id": 1, "n": 1.50, "big": 9007199254740993, "doc": {"a":\n [1,\r\n 2]}}, \n {"id": 2, "n": 1e+20, "big": null, "doc": "]"}]'
        rows = core.split_rows(text)
        self.assertEqual(rows[0][0], '{"id": 1, "n": 1.50, "big": 9007199254740993, "doc": {"a":\n [1,\r\n 2]}}')
        self.assertEqual((rows[0][1]["n"], rows[0][1]["big"], rows[1][1]["n"]), ("1.50", 9007199254740993, "1e+20"))
        with tempfile.TemporaryDirectory() as folder:
            out = core.PartWriter(Path(folder), "t", 10 ** 6)
            for raw, _ in rows:
                out.add(raw)
            stored = lines_of(folder, {"parts": out.close()})
        self.assertEqual(len(stored), 2)
        self.assertEqual(json.loads(stored[0]), {"id": 1, "n": 1.5, "big": 9007199254740993, "doc": {"a": [1, 2]}})
        self.assertIn('"n": 1.50, "big": 9007199254740993', stored[0])
        self.assertEqual(core.split_rows(" [ ] "), [])
        for broken in ('{"id": 1}', '[{"id": 1}', '[1]', '[{"id": 1} {"id": 2}]', ""):
            with self.assertRaises(ValueError):
                core.split_rows(broken)

    def test_key_filters_and_checksums(self):
        self.assertEqual(core.after_key(["id"], ["41"]), {"id": "gt.41"})
        self.assertEqual(core.after_key(["Odd Name"], ["x"]), {'"Odd Name"': "gt.x"})
        self.assertEqual(core.after_key(["a", "b", "c"], ["1", 'q"\\', "3"]),
                         {"or": '(a.gt."1",and(a.eq."1",b.gt."q\\"\\\\"),and(a.eq."1",b.eq."q\\"\\\\",c.gt."3"))'})
        self.assertEqual([core.key_text(v) for v in (7, "x", True, core.RawNumber("1.50"))], ["7", "x", "true", "1.50"])
        for bad in (None, ["a"], {"a": 1}):
            with self.assertRaises(core.BackupError):
                core.key_text(bad)
        self.assertEqual(core.key_part(["a", "b"]), int(hashlib.md5(b"a\x1fb").hexdigest()[:15], 16))
        self.assertNotEqual(core.key_part(["ab", ""]), core.key_part(["a", "b"]))
        self.assertEqual(core.row_key({"primary_key": [], "unique_keys": [["x", "y"], ["z"]]}), ["x", "y"])
        self.assertEqual(core.row_key({"primary_key": ["id"], "unique_keys": [["z"]]}), ["id"])


class Drill(Harness):
    def test_a_lost_row_fails_the_drill_and_nothing_is_uploaded(self):
        self.project.add("solid", people(4), primary_key=["id"])
        self.project.add("leaky", people(5), primary_key=["id"])
        self.pg.spoil = ("leaky", lambda rows: rows[:-1])
        result = self.run_backup()
        self.assertEqual((result["status"], result["notes"]["drill"]), ("failed", "failed"))
        self.assertEqual(result["notes"]["drill_failures"], {"leaky": "row count 4 after restore, 5 exported"})
        self.assertEqual((self.project.objects, self.project.bucket), ({}, None))
        self.assertEqual((self.project.health[0]["status"], self.project.health[0]["notes"]["prefix"]), ("failed", None))
        self.assertIn("nothing was uploaded", self.project.health[0]["error_message"])
        self.assert_nothing_private_logged()

    def test_a_changed_key_fails_the_drill_even_when_the_count_matches(self):
        self.project.add("swapped", people(6), primary_key=["id"])
        self.pg.spoil = ("swapped", lambda rows: [{**r, "id": 999} if r["id"] == 5 else r for r in rows])
        result = self.run_backup()
        self.assertEqual(result["notes"]["drill_failures"], {"swapped": "the keys after restore are not the keys exported"})
        self.assertEqual(self.project.objects, {})

    def test_a_file_that_changed_after_it_was_hashed_fails_the_drill(self):
        with tempfile.TemporaryDirectory() as folder:
            folder = Path(folder)
            out = core.PartWriter(folder, "t0001_x")
            for row in people(3):
                out.add(json.dumps(row))
            table = {"name": "x", "columns": [column("id", "integer"), column("note")], "key": ["id"], "rows": 3, "parts": out.close(),
                     "key_checksum": str(sum(core.key_part([str(i)]) for i in (1, 2, 3)))}
            (folder / core.MANIFEST).write_text(json.dumps({"settings": {"timezone": "UTC"}, "tables": [table, {"name": "gone", "skipped": "x"}]}))
            good = drill.run_drill(folder, FakePg(), lambda s: None)
            self.assertEqual((good["result"], good["tables"], good["rows"], good["failures"]), ("passed", 1, 3, {}))
            part = folder / table["parts"][0]["file"]
            part.write_bytes(gzip.compress(b'{"id": 1, "note": "other"}\n'))
            logs = []
            bad = drill.run_drill(folder, FakePg(), logs.append)
            self.assertEqual((bad["result"], bad["failures"]), ("failed", {"x": "a file is missing or does not match its sha256"}))
            self.assertTrue(logs[0].startswith("::error::[drill] x:"))

    def test_psql_errors_are_reported_by_code_and_a_wrong_scratch_database_is_refused(self):
        self.project.add("typed", people(2), primary_key=["id"])
        self.pg.fail_on = "json_populate_record"
        result = self.run_backup()
        self.assertEqual(result["notes"]["drill_failures"], {"typed": "its rows could not be loaded (22P02)"})
        self.pg = FakePg()
        self.pg.encoding = "SQL_ASCII"
        self.assertEqual(self.run_backup()["notes"]["drill_failures"], {"(setup)": "the scratch database is not UTF8"})
        self.assertEqual(self.project.objects, {})

    def test_without_a_local_scratch_database_nothing_is_uploaded(self):
        self.project.add("solid", people(2), primary_key=["id"])
        for extra, why in [({}, "PGHOST is not set"), ({"PGHOST": "db.project.invalid"}, "PGHOST is not this machine"),
                           ({"PGHOST": "localhost", "DATABASE_URL": "postgres://elsewhere"}, "another connection setting")]:
            result = self.run_backup(env={**ENV, **extra}, runner=None)
            self.assertEqual(result["status"], "failed")
            self.assertIn(why, result["reason"])
        self.assertEqual(self.project.objects, {})
        self.assertIsNone(drill.local_target({"PGHOST": "127.0.0.1", "PGPORT": "5432"}))

    def test_the_sql_the_drill_sends(self):
        table = {"name": 'od"d', "key": ["day", 'so"urce'], "columns": [
            column("day", "date"), column('so"urce', "character varying(40)"), column("amount", "numeric(12,2)"), column("at", "timestamp with time zone"),
            column("tags", "text[]"), column("mood", "public.mood", "e"), column("shape", "extensions.vector(3)"), column("evil", "text); drop table x; --")]}
        self.assertEqual(drill.create_sql(table),
                         'create table backup_drill."od""d" ("day" date, "so""urce" character varying(40), "amount" numeric(12,2), "at" timestamp with time zone, '
                         '"tags" text[], "mood" text, "shape" text, "evil" text); truncate backup_drill_stage.lines;')
        self.assertEqual([drill.column_type(c)[1] for c in table["columns"]], [False, False, False, False, False, True, True, True])
        self.assertEqual(drill.check_sql(table, "America/Chi'cago"),
                         "set timezone = 'America/Chi''cago'; select count(*)::text || '|' || coalesce(sum(('x' || substr(md5(concat_ws(chr(31), "
                         "to_json(\"day\") #>> '{}', to_json(\"so\"\"urce\") #>> '{}')), 1, 15))::bit(60)::bigint), 0)::text from backup_drill.\"od\"\"d\";")
        self.assertEqual(drill.check_sql({"name": "k", "key": []}, "UTC"), "select count(*)::text || '|' from backup_drill.\"k\";")
        self.assertIn('json_populate_record(null::backup_drill."od""d", s.line::json)', drill.load_sql(table))
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "p.gz"
            path.write_bytes(gzip.compress('{"a": "x\\ty \\\\ z", "b":\t1}\n\n{"a": "\\u00e9"}\n'.encode("utf-8")))
            self.assertEqual(list(drill.copy_lines(path)), [b'{"a": "x\\\\ty \\\\\\\\ z", "b":\\t1}\n', b'{"a": "\\\\u00e9"}\n'])
        self.assertEqual(drill.Psql._codes(b"psql:<stdin>:1: ERROR:  22P02\nERROR:  23505\n"), "22P02,23505")
        self.assertEqual(drill.Psql._codes(f"psql: error: connection refused {SECRET}".encode()), "no error code")


class Storage(Harness):
    def test_a_public_bucket_is_refused(self):
        self.project.add("solid", people(2), primary_key=["id"])
        self.project.bucket = {"public": True}
        result = self.run_backup()
        self.assertEqual((result["status"], result["reason"]), ("failed", "the db-backups bucket is not private; nothing was uploaded"))
        self.assertEqual(self.project.objects, {})
        self.assertEqual(self.project.health[0]["notes"]["drill"], "passed")
        # A bucket that comes back public after being created private, or says nothing, is refused too.
        self.project.bucket, self.project.created_public = None, True
        self.assertEqual(self.run_backup()["status"], "failed")
        self.project.bucket = {"owner": "x"}
        self.assertEqual(self.run_backup()["status"], "failed")
        self.assertEqual(self.project.objects, {})

    def test_a_missing_bucket_is_created_private_however_storage_words_it(self):
        self.project.add("solid", people(2), primary_key=["id"])
        self.project.bucket, self.project.missing_bucket = None, {"statusCode": "400", "error": "NoSuchBucket", "code": "NoSuchBucket", "message": "Bucket not found"}
        result = self.run_backup()
        self.assertEqual(result["status"], "ok")
        self.assertEqual(self.project.bucket, {"public": False})

    def test_rate_limit_counters_are_left_out_on_purpose_and_the_run_stays_whole(self):
        self.project.add("solid", people(2), primary_key=["id"])
        self.project.add("request_rate_buckets", people(3), primary_key=["id"])
        result = self.run_backup()
        self.assertEqual(result["status"], "ok")
        self.assertEqual(result["notes"]["left_out"], ["request_rate_buckets"])
        self.assertFalse(any("request_rate_buckets" in name for name in self.project.objects))

    def test_only_the_newest_four_stored_runs_are_kept(self):
        self.project.add("solid", people(2), primary_key=["id"])
        for day in (22, 29):
            self.project.stored_run(f"2026-11-{day:02d}T080000Z")
        for day in (6, 13, 20):
            self.project.stored_run(f"2026-12-{day:02d}T080000Z")
        self.project.stored_run("2026-12-21T101500Z", marker=None)      # a run whose upload died
        self.project.objects["runs/notes.txt"] = b"not ours"
        result = self.run_backup()
        self.assertEqual(result["status"], "ok")
        self.assertEqual(self.project.stamps(), ["2026-12-06T080000Z", "2026-12-13T080000Z", "2026-12-20T080000Z", "2026-12-27T080000Z", "notes.txt"])
        self.assertEqual(result["notes"]["runs_kept"], 4)

    def test_which_runs_leave(self):
        run = lambda stamp, marker="ok", size=10: core.StoredRun(stamp, {"manifest.json": size, **({f"COMPLETE.{marker}.json": 0} if marker else {})})
        days = [f"2026-12-{d:02d}T080000Z" for d in range(1, 8)]
        self.assertEqual(core.runs_to_delete([run(d) for d in days]), days[:3])
        self.assertEqual(core.runs_to_delete([run(d) for d in days[:4]]), [])
        self.assertEqual(core.runs_to_delete([run(days[0], None)]), [])
        # Four partial runs do not push out the last whole one.
        self.assertEqual(core.runs_to_delete([run(days[0]), run(days[1])] + [run(d, "partial") for d in days[2:7]]), [days[0], days[2]])
        # A half-uploaded run older than the newest stored one goes; a newer one may still be uploading.
        self.assertEqual(core.runs_to_delete([run(days[0], None), run(days[1]), run(days[2], None)]), [days[0]])

    def test_a_run_that_would_overfill_the_bucket_is_refused_and_a_tight_fit_makes_room_first(self):
        mb = 1024 * 1024
        run = lambda stamp, size: core.StoredRun(stamp, {"manifest.json": size, "COMPLETE.ok.json": 0})
        held = [run(f"2026-12-{d:02d}T080000Z", 150 * mb) for d in (1, 8, 15, 22)]
        fits = core.storage_plan(held, 0, "2026-12-29T080000Z", 150 * mb, "ok")
        self.assertEqual((fits.refuse, fits.delete_first), (None, []))                       # 750 MB for a moment, 600 kept
        tight = core.storage_plan(held, 0, "2026-12-29T080000Z", 250 * mb, "ok")
        self.assertEqual((tight.refuse, tight.delete_first), (None, ["2026-12-01T080000Z"]))  # 850 for a moment, 700 kept
        over = core.storage_plan(held, 0, "2026-12-29T080000Z", 360 * mb, "ok")
        self.assertEqual(over.refuse, "keeping this 360 MB run would put 810 MB in the bucket, over the 800 MB line; nothing was uploaded")
        self.assertIsNotNone(core.storage_plan(held, 300 * mb, "2026-12-29T080000Z", 150 * mb, "ok").refuse)

        self.project.add("solid", people(2), primary_key=["id"])
        self.project.stored_run("2026-12-20T080000Z", size=core.BUCKET_LIMIT_BYTES)
        self.project.objects["loose-file"] = b"x" * 1000
        result = self.run_backup()
        self.assertEqual(result["status"], "failed")
        self.assertIn("over the 800 MB line", result["reason"])
        self.assertEqual(self.project.stamps(), ["2026-12-20T080000Z"])

    def test_a_failed_upload_leaves_no_half_run_and_stores_no_marker(self):
        self.project.add("a", people(2), primary_key=["id"])
        self.project.add("b", people(2), primary_key=["id"])
        self.project.fail = [(lambda m, path, q: m == "POST" and "t0002_b" in path, Response(413, {"statusCode": "413", "error": "Payload too large"}), 10 ** 6)]
        result = self.run_backup()
        self.assertEqual((result["status"], result["reason"]), ("failed", "upload failed: HTTP 413 413"))
        self.assertEqual(self.project.objects, {})

    def test_fetch_downloads_the_newest_run_and_checks_every_file(self):
        self.project.add("solid", people(5), primary_key=["id"])
        self.project.add("other", people(2), primary_key=["id"])
        self.project.stored_run("2026-12-20T080000Z")
        self.project.stored_run("2026-12-28T080000Z", marker=None)
        self.run_backup()
        with tempfile.TemporaryDirectory() as folder:
            logs = []
            code = db_backup.fetch(dict(ENV), Path(folder), http=self.project, sleep=lambda s: None, log=logs.append)
            self.assertEqual(code, 0, logs)
            saved = sorted(p.name for p in (Path(folder) / "2026-12-27T080000Z").iterdir())
            self.assertEqual(saved, ["COMPLETE.ok.json", "manifest.json", "t0001_other.part0001.ndjson.gz", "t0002_solid.part0001.ndjson.gz"])
            self.assertIn("2 data file(s), 7 rows", logs[0])
            self.assertIn("every sha256 matches", logs[0])
            said = "\n".join(logs)
            self.assertNotIn(SECRET, said)
            self.assertNotIn(ENV["SUPABASE_SERVICE_ROLE_KEY"], said)
            # A stored file that no longer matches is caught.
            self.project.objects["runs/2026-12-27T080000Z/t0002_solid.part0001.ndjson.gz"] = gzip.compress(b"{}\n")
            logs.clear()
            self.assertEqual(db_backup.fetch(dict(ENV), Path(folder), http=self.project, sleep=lambda s: None, log=logs.append), 1)
            self.assertIn("1 file(s) do not match their sha256: t0002_solid.part0001.ndjson.gz", logs[0])
        self.assertEqual(db_backup.fetch({}, Path("unused"), http=self.project, log=logs.append), 1)


class NotReady(Harness):
    def test_a_missing_manifest_function_is_recorded_and_is_not_a_failure(self):
        self.project.add("solid", people(2), primary_key=["id"])
        self.project.has_manifest = False
        result = self.run_backup()
        self.assertEqual((result["status"], result["recorded"]), ("skipped", True))
        self.assertEqual([c[1] for c in self.project.calls], ["/rest/v1/rpc/backup_manifest", "/rest/v1/bot_run_health"])
        row = self.project.health[0]
        self.assertEqual((row["status"], row["notes"]["reason"], row["notes"]["tables"]), ("skipped", "manifest_function_missing", 0))
        self.assertIn("20261226000600", row["error_message"])

    def test_without_credentials_nothing_is_asked(self):
        result = self.run_backup(env={})
        self.assertEqual((result["status"], result["recorded"], self.project.calls), ("not_configured", False, []))

    def test_another_manifest_error_is_a_failure_and_says_only_the_code(self):
        self.project.fail = [(lambda m, path, q: "backup_manifest" in path, Response(401, {"code": "PGRST301", "message": f"{SECRET} JWT"}), 1)]
        result = self.run_backup()
        self.assertEqual((result["status"], result["reason"]), ("failed", "backup_manifest: HTTP 401 PGRST301"))
        self.assert_nothing_private_logged()

    def test_exit_codes(self):
        real = db_backup.backup
        try:
            for status, recorded, code in [("ok", True, 0), ("partial", True, 0), ("skipped", True, 0), ("not_configured", False, 0),
                                           ("failed", True, 1), ("ok", False, 1)]:
                db_backup.backup = lambda env, s=status, r=recorded: {"status": s, "recorded": r}
                self.assertEqual(db_backup.main([]), code, status)
        finally:
            db_backup.backup = real


if __name__ == "__main__":
    unittest.main()
