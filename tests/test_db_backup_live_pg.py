"""The restore drill against a real, empty Postgres, on invented rows.

Skipped unless BACKUP_DRILL_LIVE=1, PGHOST names this machine and psql is
installed, which is how .github/workflows/backup.yml runs it before the
backup touches the real database. It shows that the drill's SQL works on a
real server, that every common column type survives the trip, and that a
drill handed a damaged run fails instead of passing.

LiveRestore does the same for the full restore (_db_restore.py): an invented
database with one of every kind of object is rebuilt in a scratch database of
its own, and the server is then asked what it holds.
"""
from __future__ import annotations

import gzip
import json
import os
import shutil
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from src.bots import _db_backup as core
from src.bots import _db_backup_drill as drill
from src.bots import _db_restore as rebuild
from tests.test_db_restore import ABSENT_ROLE, restore_fixture

LIVE = os.environ.get("BACKUP_DRILL_LIVE") == "1" and drill.local_target(dict(os.environ)) is None and shutil.which("psql") is not None


def col(name, type_, kind="b"):
    return {"name": name, "type": type_, "type_kind": kind}


# Rows as PostgREST prints them. Text is invented.
TYPES = [col("id", "uuid"), col("n", "bigint"), col("amount", "numeric(12,2)"), col("f", "double precision"), col("at", "timestamp with time zone"),
         col("d", "date"), col("doc", "jsonb"), col("j", "json"), col("tags", "text[]"), col("flag", "boolean"), col("mood", "public.mood", "e"),
         col("bin", "bytea"), col("note", "text"), col("code", "character varying(8)")]
ALL_TYPES = [
    '{"id":"0b0e7c1a-1111-4222-8333-444455556666","n":9007199254740993,"amount":0.10,"f":1e+20,"at":"2026-12-01T02:00:00-06:00","d":"2026-12-01",'
    '"doc":{"k": [1, 2.50, "tab\\there", "back\\\\slash", "quo\\"te", "caf\\u00e9"], "deep": {"x": null}},"j":{"b":1,  "a":2},"tags":["one","two words","with,comma"],'
    '"flag":true,"mood":"busy","bin":"\\\\x00ff10","note":"line one\\nline two\\ttabbed \\\\ back | pipe","code":"AB-1"}',
    '{"id":"0b0e7c1a-1111-4222-8333-444455556667","n":-5,"amount":null,"f":null,"at":null,"d":null,"doc":null,"j":null,"tags":[],"flag":false,"mood":null,"bin":null,"note":"","code":null}',
    '{"id":"0b0e7c1a-1111-4222-8333-444455556668","n":0,"amount":99999999.99,"f":-0.5,"at":"2026-06-15T13:30:00.123456-05:00","d":"1999-12-31",'
    '"doc":[],"j":"text","tags":null,"flag":null,"mood":"calm","bin":"\\\\x","note":"caf\u00e9 \u4e2d","code":"x"}',
]
PAIRS = ['{"day":"2026-12-01","source":"a,b","total":3}', '{"day":"2026-12-01","source":"quo\\"te \\\\ back","total":0}', '{"day":"2026-12-02","source":"a,b","total":7}']
STAMPS = ['{"at":"2026-12-01T02:00:00-06:00","v":1}', '{"at":"2026-07-04T23:59:59.5-05:00","v":2}']
FLOATS = ['{"x":1e+20,"v":1}', '{"x":1.5,"v":2}', '{"x":-0.25,"v":3}']
LOOSE = ['{"line":"first"}', '{"line":"first"}', '{"line":null}']


def write_run(folder, tables):
    """A run folder as the exporter leaves it: (name, columns, key, rows)."""
    entries = []
    for i, (name, columns, key, rows) in enumerate(tables, start=1):
        out = core.PartWriter(folder, f"t{i:04d}_{name}", part_bytes=200)      # small parts, so several per table
        checksum = 0
        for raw, row in core.split_rows("[" + ",".join(rows) + "]"):
            out.add(raw)
            if key:
                checksum += core.key_part([core.key_text(row[c]) for c in key])
        entries.append({"name": name, "columns": columns, "key": key, "rows": out.rows, "parts": out.close(), "key_checksum": str(checksum) if key else None})
    (folder / core.MANIFEST).write_text(json.dumps({"settings": {"timezone": "America/Chicago"}, "tables": entries}), encoding="utf-8")
    return entries


def tables():
    return [("all_types", TYPES, ["id"], ALL_TYPES),
            ("pair key", [col("day", "date"), col("source", "text"), col("total", "integer")], ["day", "source"], PAIRS),
            ("stamp_key", [col("at", "timestamp with time zone"), col("v", "integer")], ["at"], STAMPS),
            ("float_key", [col("x", "double precision"), col("v", "integer")], ["x"], FLOATS),
            ("no_key", [col("line", "text")], [], LOOSE),
            ("empty", [col("id", "bigint")], ["id"], [])]


@unittest.skipUnless(LIVE, "needs BACKUP_DRILL_LIVE=1, a local PGHOST and psql")
class LiveDrill(unittest.TestCase):
    def setUp(self):
        self.folder = Path(tempfile.mkdtemp(prefix="falco-drill-test-"))
        self.addCleanup(shutil.rmtree, self.folder, True)
        self.pg = drill.Psql(dict(os.environ))
        self.logs = []

    def drill(self):
        return drill.run_drill(self.folder, self.pg, self.logs.append)

    def rewrite(self, entry, lines):
        """Replace a table's files with these lines, hashes kept true, so only
        the count and key checks can notice."""
        for part in entry["parts"]:
            (self.folder / part["file"]).unlink()
        path = self.folder / entry["parts"][0]["file"]
        path.write_bytes(gzip.compress(("\n".join(lines) + "\n").encode("utf-8")))
        entry["parts"] = [{"file": path.name, "rows": len(lines), "bytes": path.stat().st_size, "sha256": core.sha256_file(path)}]

    def save(self, entries):
        (self.folder / core.MANIFEST).write_text(json.dumps({"settings": {"timezone": "America/Chicago"}, "tables": entries}), encoding="utf-8")

    def test_a_sound_run_passes_and_leaves_nothing_behind(self):
        entries = write_run(self.folder, tables())
        self.assertGreater(len(entries[0]["parts"]), 1)
        result = self.drill()
        self.assertEqual((result["result"], result["failures"]), ("passed", {}), self.logs)
        self.assertEqual((result["tables"], result["rows"]), (6, 14))
        self.assertEqual(result["stand_ins"], ["all_types.mood public.mood"])
        self.assertEqual(result["count_only"], ["no_key"])
        left = self.pg.sql("select count(*) from pg_namespace where nspname in ('backup_drill', 'backup_drill_stage');").strip()
        self.assertEqual(left, "0")

    def test_every_value_comes_back_as_it_went_in(self):
        entries = write_run(self.folder, tables())
        self.pg.sql(f"drop schema if exists {drill.SCHEMA} cascade; drop schema if exists {drill.STAGE} cascade; "
                    f"create schema {drill.SCHEMA}; create schema {drill.STAGE}; create table {drill.STAGE}.lines (line text);")
        self.addCleanup(self.pg.sql, f"drop schema if exists {drill.SCHEMA} cascade; drop schema if exists {drill.STAGE} cascade;")
        self.assertIsNone(drill._restore_table(self.folder, entries[0], "America/Chicago", self.pg))
        back = self.pg.sql(f"set timezone = 'America/Chicago'; select to_json(t)::text from {drill.SCHEMA}.all_types t order by id;").strip().splitlines()
        read = lambda text: json.loads(text, parse_float=Decimal)
        self.assertEqual([read(x) for x in back], [read(x) for x in ALL_TYPES])
        # The exact text of a decimal and of a json column survives, not just its value.
        self.assertIn('"amount":0.10', back[0])
        self.assertIn('"j":{"b":1,  "a":2}', back[0])

    def test_a_lost_row_a_changed_key_and_a_value_that_does_not_fit_each_fail(self):
        for name, change, expected in [
            ("pair key", lambda rows: rows[:-1], "row count 2 after restore, 3 exported"),
            ("pair key", lambda rows: rows[:-1] + [rows[-1].replace("2026-12-02", "2026-12-03")], "the keys after restore are not the keys exported"),
            ("stamp_key", lambda rows: [rows[0], rows[1].replace("23:59:59.5", "23:59:59.6")], "the keys after restore are not the keys exported"),
            ("all_types", lambda rows: rows[:2] + [rows[2].replace('"n":0', '"n":"not a number"')], "its rows could not be loaded (22P02)"),
            ("no_key", lambda rows: rows + rows[:1], "row count 4 after restore, 3 exported"),
        ]:
            with self.subTest(table=name, expected=expected):
                for old in self.folder.iterdir():
                    old.unlink()
                entries = write_run(self.folder, tables())
                entry = next(e for e in entries if e["name"] == name)
                source = next(t[3] for t in tables() if t[0] == name)
                self.rewrite(entry, change(list(source)))
                self.save(entries)
                result = self.drill()
                self.assertEqual((result["result"], result["failures"]), ("failed", {name: expected}))
                self.assertEqual(result["tables"], 5)

    def test_error_text_never_carries_a_value(self):
        with self.assertRaises(drill.DrillError) as caught:
            self.pg.sql("select 'ZZSECRET value'::integer;")
        self.assertEqual(str(caught.exception), "22P02")


@unittest.skipUnless(LIVE, "needs BACKUP_DRILL_LIVE=1, a local PGHOST and psql")
class LiveRestore(unittest.TestCase):
    DATABASE = "falco_restore_test"

    def setUp(self):
        self.folder = Path(tempfile.mkdtemp(prefix="falco-restore-test-"))
        self.addCleanup(shutil.rmtree, self.folder, True)
        env = dict(os.environ)
        self.admin = drill.Psql(env)
        self.admin.sql(f"drop database if exists {self.DATABASE} with (force);")
        self.admin.sql(f"create database {self.DATABASE} template template0 encoding 'UTF8';")
        self.addCleanup(self.admin.sql, f"drop database if exists {self.DATABASE} with (force);")
        self.pg = drill.Psql({**env, "PGDATABASE": self.DATABASE})
        self.logs = []
        restore_fixture(self.folder, owner=env.get("PGUSER") or "postgres")

    def one(self, sql):
        return (self.pg.sql(sql).strip().splitlines() or [""])[-1]

    def refused(self, sql):
        with self.assertRaises(drill.DrillError) as caught:
            self.pg.sql(sql)
        return str(caught.exception)

    def test_every_kind_of_object_is_there_and_works_after_a_restore(self):
        result = rebuild.restore(self.folder, self.pg, self.logs.append, create_roles=True)
        said = "\n".join(rebuild.summary(result))
        self.assertEqual(result["result"], "done", said)
        # The fixture holds two things that cannot be rebuilt, on purpose. Nothing else may fail.
        self.assertEqual(result["failures"], [
            {"kind": "tables", "name": "odd", "code": "42704", "note": "made with plain columns instead, so its rows still load"},
            {"kind": "tables", "name": "events", "code": "none", "note": "a partitioned table: its columns and bounds are not in the manifest"}], said)
        skipped = {(s["kind"], s["name"]) for s in result["skips"]}
        self.assertEqual(skipped, {("extensions", "not_a_real_extension"), ("data", "skipped_one"), ("data", "rate_things"), ("keys", "events.events_pkey"),
                                   ("indexes", "gone_table.gone_idx"), ("policies", "owners.absent may write"), ("grants", f"table owners to {ABSENT_ROLE}")})
        self.assertEqual((result["tables"], result["rows"]), (4, 13))
        public = "relnamespace = 'public'::regnamespace"

        # Tables, with their real column types, and their rows.
        counts = "|".join(self.one(f"select count(*) from public.{t};") for t in ("owners", "pets", "odd", '"Mixed Case"', "rate_things", "skipped_one"))
        self.assertEqual(counts, "3|7|1|2|0|0")
        self.assertEqual(self.one("select string_agg(attname || ':' || atttypid::regtype::text || ':' || attnotnull::text || ':' || attidentity::text || ':' || attgenerated::text, ',' order by attnum) "
                                  "from pg_attribute where attrelid = 'public.owners'::regclass and attnum > 0;"),
                         "id:bigint:true:d:,name:text:true::,mood:mood:false::,created:timestamp with time zone:false::,slug:text:false::s")
        self.assertEqual(self.one("select string_agg(slug, ',' order by id) from public.owners;"), "owner one,owner two,owner three")
        self.assertEqual(self.one("select string_agg(e.enumlabel::text, ',' order by e.enumsortorder) from pg_enum e where e.enumtypid = 'public.mood'::regtype;"), "calm,busy,it's fine")
        self.assertEqual(self.one("select count(*) from pg_extension where extname = 'pgcrypto';"), "1")

        # Keys, constraints, indexes.
        self.assertEqual(self.one("select string_agg(conname || ':' || contype::text, ',' order by conname) from pg_constraint "
                                  "where connamespace = 'public'::regnamespace and contype in ('p', 'u', 'c', 'f');"),
                         "odd_pkey:p,owners_name_check:c,owners_name_key:u,owners_pkey:p,pets_owner_fk:f,pets_pkey:p,rate_things_pkey:p")
        self.assertEqual(self.one("select string_agg(indexname::text, ',' order by indexname) from pg_indexes where schemaname = 'public';"),
                         "mood_counts_mood,odd_pkey,owners_name_key,owners_pkey,owners_shout,pets_owner,pets_pkey,rate_things_pkey")

        # Functions, views, triggers.
        self.assertEqual(self.one(f"select string_agg(proname::text, ',' order by proname) from pg_proc where pronamespace = 'public'::regnamespace;"), "shout,touch")
        self.assertEqual(self.one(f"select string_agg(relname || ':' || relkind::text, ',' order by relname) from pg_class where {public} and relkind in ('v', 'm');"),
                         "mood_counts:m,owner_names:v,owner_pets:v")
        self.assertEqual(self.one("select reloptions::text from pg_class where oid = 'public.owner_pets'::regclass;"), "{security_invoker=true}")
        self.assertEqual(self.one("select count(*)::text || '|' || (select n from public.mood_counts where mood = 'calm')::text from public.owner_names;"), "3|1")
        self.assertEqual(self.one("select string_agg(tgname || ':' || tgenabled::text, ',' order by tgname) from pg_trigger where not tgisinternal;"), "pets_touch:O,pets_touch_off:D")

        # Sequences and defaults: new rows carry on after the restored ones, and the trigger fires.
        self.assertEqual(self.one("insert into public.pets (owner_id) values (1) returning id::text || ':' || label;"), "8:none")
        self.assertEqual(self.one("insert into public.owners (name) values ('Owner Four') returning id::text || ':' || mood::text || ':' || slug || ':' || (created is not null)::text;"),
                         "4:calm:owner four:true")
        self.assertEqual(self.one("select nextval('public.never_used_seq')::text || ',' || nextval('public.never_used_seq')::text;"), "1,3")
        self.assertEqual(self.one("select pg_get_expr(adbin, adrelid) from pg_attrdef where adrelid = 'public.rate_things'::regclass;"), "0")
        # The constraints hold (checked last: a refused insert still uses up a counter value).
        self.assertEqual(self.refused("insert into public.pets (id, owner_id) values (900, 999);"), "23503")
        self.assertEqual(self.refused("insert into public.owners (name) values ('');"), "23514")
        self.assertEqual(self.refused("insert into public.owners (name) values ('Owner One');"), "23505")

        # Row security, policies, grants.
        self.assertEqual(self.one(f"select string_agg(relname || ':' || relforcerowsecurity::text, ',' order by relname) from pg_class where {public} and relkind = 'r' and relrowsecurity;"),
                         "Mixed Case:true,owners:false,rate_things:false")
        self.assertEqual(self.one("select string_agg(policyname || ':' || permissive || ':' || cmd || ':' || roles::text || ':' || qual, ',') from pg_policies where schemaname = 'public';"),
                         "owners read:PERMISSIVE:SELECT:{authenticated}:(mood = 'calm'::mood)")
        may = lambda checks: self.one("select concat_ws(',', " + ", ".join(f"{c}::text" for c in checks) + ");")
        self.assertEqual(may(["has_table_privilege('service_role', 'public.owners', 'select')", "has_table_privilege('service_role', 'public.owners', 'update')",
                              "has_table_privilege('service_role', 'public.owners', 'delete')", "has_table_privilege('anon', 'public.owners', 'select')",
                              "has_table_privilege('service_role', 'public.pets', 'select')"]), "true,true,false,false,false")
        self.assertEqual(may(["has_table_privilege('authenticated', 'public.owner_pets', 'select')", "has_table_privilege('anon', 'public.owner_pets', 'select')"]), "true,false")
        self.assertEqual(may(["has_function_privilege('service_role', 'public.shout(text)', 'execute')", "has_function_privilege('anon', 'public.shout(text)', 'execute')",
                              "has_function_privilege('anon', 'public.touch()', 'execute')"]), "true,false,true")
        self.assertEqual(self.one(f"select count(*) from pg_namespace where nspname = '{rebuild.STAGE}';"), "0")

        # A second restore into the same database is refused and changes nothing.
        again = rebuild.restore(self.folder, self.pg, self.logs.append, create_roles=True)
        self.assertEqual(again["result"], "refused")
        self.assertIn("already has", again["reason"])
        self.assertEqual(self.one("select count(*) from public.owners;"), "4")

    def test_the_weekly_restore_makes_and_removes_its_own_database(self):
        result = rebuild.drill_restore(self.folder, dict(os.environ), self.logs.append)
        self.assertEqual((result["result"], len(result["failures"])), ("done", 2), self.logs)
        self.assertEqual((self.admin.sql(f"select count(*) from pg_database where datname = '{rebuild.DRILL_DATABASE}';").strip().splitlines() or [""])[-1], "0")


if __name__ == "__main__":
    unittest.main()
