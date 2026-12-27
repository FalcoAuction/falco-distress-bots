"""Weekly database backup: the full restore, with psql faked.

FakeTarget stands in for psql: it records every statement, answers the few
questions the restore asks, and fails where a test tells it to. What a fake
cannot show (that Postgres accepts the SQL) is in test_db_backup_live_pg.py,
which restores the same invented database into a real server.
"""
from __future__ import annotations

import json
import re
import tempfile
import unittest
from pathlib import Path

from src.bots import _db_backup as core
from src.bots import _db_backup_drill as drill
from src.bots import _db_restore as rebuild
from src.bots import db_backup
from tests.test_db_backup import ENV, SECRET, STARTED, Harness, people

ABSENT_ROLE = "backup_test_absent_role"


def col(name, type_, kind="b", **more):
    return {"name": name, "type": type_, "type_kind": kind, "type_schema": "pg_catalog", "not_null": False, "default": None,
            "generated": False, "identity": False, **more}


def restore_fixture(folder, owner="postgres"):
    """An invented database with one of everything the manifest carries, as a
    run on disk. Definitions are written the way Postgres prints them."""
    all_of_it = [f"{owner}=arwdDxt/{owner}"]
    tables = [
        {"name": "owners", "key": ["id"], "rls": True, "rls_forced": False,
         "columns": [col("id", "bigint", not_null=True, identity=True), col("name", "text", not_null=True),
                     col("mood", "public.mood", "e", type_schema="public", default="'calm'::public.mood"),
                     col("created", "timestamp with time zone", default="now()"),
                     col("slug", "text", generated=True, default="lower(name)")],
         "policies": [{"name": "owners read", "permissive": "PERMISSIVE", "roles": ["authenticated"], "command": "SELECT",
                       "using": "(mood = 'calm'::public.mood)", "check": None},
                      {"name": "absent may write", "permissive": "RESTRICTIVE", "roles": [ABSENT_ROLE], "command": "INSERT", "using": None, "check": "true"}],
         "acl": all_of_it + [f"service_role=r*w/{owner}", f"{ABSENT_ROLE}=r/{owner}"],
         "lines": ['{"id":1,"name":"Owner One","mood":"calm","created":"2026-12-01T02:00:00-06:00","slug":"owner one"}',
                   '{"id":2,"name":"Owner Two","mood":"busy","created":null,"slug":"owner two"}',
                   '{"id":3,"name":"Owner Three","mood":null,"created":"2026-06-15T13:30:00.5-05:00","slug":"owner three"}']},
        {"name": "pets", "key": ["id"], "rls": False, "rls_forced": False,
         "columns": [col("id", "integer", not_null=True, default="nextval('public.pets_id_seq'::regclass)"), col("owner_id", "bigint"), col("label", "text")],
         "policies": [], "acl": [],
         "lines": ['{"id":%d,"owner_id":%d,"label":"pet %d"}' % (i, 1 + i % 3, i) for i in range(1, 8)]},
        # A type this server does not have: the table comes back with plain columns, and that is reported.
        {"name": "odd", "key": ["id"], "rls": False, "rls_forced": False, "columns": [col("id", "bigint", not_null=True), col("thing", "public.no_such_type", "b", type_schema="public")],
         "policies": [], "acl": [], "lines": ['{"id":1,"thing":"anything"}']},
        {"name": "Mixed Case", "key": [], "rls": True, "rls_forced": True, "columns": [col("a b", "text")], "policies": [], "acl": all_of_it, "lines": ['{"a b":"x"}', '{"a b":"x"}']},
    ]
    entries = []
    for i, table in enumerate(tables, start=1):
        out = core.PartWriter(folder, f"t{i:04d}_" + re.sub(r"[^A-Za-z0-9_-]", "_", table["name"]), part_bytes=150)
        checksum = 0
        for raw, row in core.split_rows("[" + ",".join(table.pop("lines")) + "]"):
            out.add(raw)
            if table["key"]:
                checksum += core.key_part([core.key_text(row[c]) for c in table["key"]])
        entries.append({**table, "primary_key": table["key"], "unique_keys": [], "is_partition": False, "rows": out.rows, "parts": out.close(),
                        "key_checksum": str(checksum) if table["key"] else None})
    # A table the export had to skip comes back empty.
    entries.append({"name": "skipped_one", "columns": [col("id", "bigint")], "key": ["id"], "rls": False, "rls_forced": False, "policies": [], "acl": [],
                    "skipped": "no key, and about 50000 rows", "rows": 0, "parts": [], "key_checksum": None})
    manifest = {
        "format": 1, "stamp": "2026-12-27T080000Z", "settings": {"timezone": "America/Chicago"}, "tables": entries,
        "left_out": [{"name": "rate_things", "columns": [col("bucket", "text", not_null=True), col("hits", "integer", default="0")],
                      "rls": True, "rls_forced": False, "policies": [], "acl": []}],
        "schema": {
            "extensions": [{"name": "plpgsql", "version": "1.0", "schema": "pg_catalog"}, {"name": "pgcrypto", "version": "1.3", "schema": "extensions"},
                           {"name": "not_a_real_extension", "version": "9", "schema": "extensions"}],
            "enums": [{"name": "mood", "labels": ["calm", "busy", "it's fine"]}],
            "sequences": [{"name": "owners_id_seq", "last_value": 3, "increment": 1}, {"name": "pets_id_seq", "last_value": 5, "increment": 1},
                          {"name": "never_used_seq", "last_value": None, "increment": 2}],
            "partitioned": [{"name": "events", "key": "RANGE (at)"}],
            "constraints": [
                {"table": "events", "name": "events_pkey", "type": "p", "definition": "PRIMARY KEY (id, at)"},
                {"table": "odd", "name": "odd_pkey", "type": "p", "definition": "PRIMARY KEY (id)"},
                {"table": "owners", "name": "owners_name_check", "type": "c", "definition": "CHECK ((length(name) > 0))"},
                {"table": "owners", "name": "owners_name_key", "type": "u", "definition": "UNIQUE (name)"},
                {"table": "owners", "name": "owners_pkey", "type": "p", "definition": "PRIMARY KEY (id)"},
                {"table": "pets", "name": "pets_owner_fk", "type": "f", "definition": "FOREIGN KEY (owner_id) REFERENCES public.owners(id) ON DELETE CASCADE"},
                {"table": "pets", "name": "pets_pkey", "type": "p", "definition": "PRIMARY KEY (id)"},
                {"table": "rate_things", "name": "rate_things_pkey", "type": "p", "definition": "PRIMARY KEY (bucket)"}],
            "indexes": [
                {"table": "gone_table", "name": "gone_idx", "definition": "CREATE INDEX gone_idx ON public.gone_table USING btree (x)"},
                {"table": "mood_counts", "name": "mood_counts_mood", "definition": "CREATE UNIQUE INDEX mood_counts_mood ON public.mood_counts USING btree (mood)"},
                {"table": "owners", "name": "owners_name_key", "definition": "CREATE UNIQUE INDEX owners_name_key ON public.owners USING btree (name)"},
                {"table": "owners", "name": "owners_pkey", "definition": "CREATE UNIQUE INDEX owners_pkey ON public.owners USING btree (id)"},
                # Needs a function that is only made later: fails first, then is tried again.
                {"table": "owners", "name": "owners_shout", "definition": "CREATE INDEX owners_shout ON public.owners USING btree (public.shout(name))"},
                {"table": "pets", "name": "pets_owner", "definition": "CREATE INDEX pets_owner ON public.pets USING btree (owner_id) WHERE (label IS NOT NULL)"},
                {"table": "pets", "name": "pets_pkey", "definition": "CREATE UNIQUE INDEX pets_pkey ON public.pets USING btree (id)"}],
            "functions": [
                {"name": "shout", "arguments": "t text", "acl": [f"{owner}=X/{owner}", f"service_role=X/{owner}"],
                 "definition": "CREATE OR REPLACE FUNCTION public.shout(t text)\n RETURNS text\n LANGUAGE sql\n IMMUTABLE\nAS $function$ select upper(t) $function$\n"},
                {"name": "touch", "arguments": "", "acl": [],
                 "definition": "CREATE OR REPLACE FUNCTION public.touch()\n RETURNS trigger\n LANGUAGE plpgsql\nAS $function$ begin new.label := coalesce(new.label, 'none'); return new; end $function$\n"}],
            "views": [
                {"name": "mood_counts", "materialized": True, "options": [], "acl": [],
                 "definition": " SELECT mood,\n    count(*) AS n\n   FROM public.owners\n  GROUP BY mood;"},
                # Reads the view after it, so it only works on the second try.
                {"name": "owner_names", "materialized": False, "options": [], "acl": [], "definition": " SELECT name\n   FROM public.owner_pets;"},
                {"name": "owner_pets", "materialized": False, "options": ["security_invoker=true"], "acl": all_of_it + [f"authenticated=r/{owner}"],
                 "definition": " SELECT o.id,\n    o.name,\n    count(p.id) AS pets\n   FROM (public.owners o\n     LEFT JOIN public.pets p ON ((p.owner_id = o.id)))\n  GROUP BY o.id, o.name;"}],
            "triggers": [
                {"table": "pets", "name": "pets_touch", "enabled": "O", "definition": "CREATE TRIGGER pets_touch BEFORE INSERT ON public.pets FOR EACH ROW EXECUTE FUNCTION public.touch()"},
                {"table": "pets", "name": "pets_touch_off", "enabled": "D",
                 "definition": "CREATE TRIGGER pets_touch_off BEFORE UPDATE ON public.pets FOR EACH ROW EXECUTE FUNCTION public.touch()"}],
        }}
    (folder / core.MANIFEST).write_text(json.dumps(manifest), encoding="utf-8")
    return manifest


class FakeTarget:
    def __init__(self):
        self.statements, self.stage, self.rows = [], [], {}
        self.encoding, self.relations = "UTF8", 0
        self.extensions, self.roles, self.sequences = {"plpgsql", "pgcrypto"}, {"postgres"}, set()
        self.fail = {}            # text a statement holds -> [SQLSTATE, times left or None for always]
        self.lose = None          # a table whose last loaded row goes missing

    def sql(self, text):
        self.statements.append(text)
        for needle, rule in list(self.fail.items()):
            if needle in text:
                if rule[1] is not None:
                    rule[1] -= 1
                    if rule[1] <= 0:
                        del self.fail[needle]
                raise drill.DrillError(rule[0])
        if text.startswith("show server_encoding"):
            return self.encoding + "\n"
        if "from pg_class c join pg_namespace" in text:
            return f"{self.relations}\n"
        for source, held in (("pg_available_extensions", self.extensions), ("from pg_roles", self.roles), ("from pg_sequences", self.sequences)):
            if source in text:
                return "".join(name + "\n" for name in sorted(held))
        role = re.search(r'create role "(.+?)" nologin', text)
        if role:
            self.roles.add(role.group(1))
        table = re.search(r'create table public\."(.+?)" \((.*)\);', text, re.S)
        if table:
            self.rows[table.group(1)] = []
            self.sequences |= {f"{table.group(1)}_{c}_seq" for c in re.findall(r'"([^"]+)" \w+ generated by default as identity', table.group(2))}
        if text.startswith(f"truncate {rebuild.STAGE}.lines"):
            self.stage = []
        emptied = re.match(r'truncate public\."(.+?)";', text)
        if emptied:
            self.rows[emptied.group(1)] = []
        loaded = re.search(r'insert into public\."(.+?)" \(', text)
        if loaded:
            self.rows[loaded.group(1)] += [json.loads(line) for line in self.stage]
            self.stage = []
        if "select count(*)" in text:
            name = re.search(r'from public\."(.+?)";$', text).group(1)
            rows, key = self.rows[name][:-1] if self.lose == name else self.rows[name], re.findall(r'to_json\("(.+?)"\)', text)
            return f"{len(rows)}|" + (str(sum(core.key_part([core.key_text(r[c]) for c in key]) for r in rows)) if key else "") + "\n"
        return ""

    def copy(self, target, lines):
        assert target == f"{rebuild.STAGE}.lines (line)"
        self.stage += [re.sub(rb"\\(.)", lambda m: b"\t" if m.group(1) == b"t" else m.group(1), line[:-1]).decode("utf-8") for line in lines]

    def position(self, needle):
        return next(i for i, s in enumerate(self.statements) if needle in s)

    def ran(self, needle):
        return [s for s in self.statements if needle in s]


class Case(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.folder = Path(self._tmp.name)
        self.manifest = restore_fixture(self.folder)
        self.pg, self.logs = FakeTarget(), []
        # What a real server would say about the fixture's deliberate gaps.
        self.pg.fail = {"public.no_such_type": ["42704", None], "public.gone_table": ["42P01", None],
                        "owners_shout ON": ["42883", 1], 'view public."owner_names"': ["42P01", 1], 'view public."mood_counts"': ["42P01", 1]}

    def restore(self, **more):
        return rebuild.restore(self.folder, self.pg, self.logs.append, **more)


class WhereItMayGo(unittest.TestCase):
    def test_only_this_computer_unless_the_host_is_named_and_the_phrase_typed(self):
        ok = rebuild.restore_target
        asked = []
        typing = lambda text: (lambda prompt: asked.append(prompt) or text)
        self.assertIn("PGHOST is not set", ok({}))
        for host in ("localhost", "127.0.0.1", "::1"):
            self.assertIsNone(ok({"PGHOST": host}))
        far = {"PGHOST": "db.elsewhere.invalid"}
        self.assertIn("PGHOST is not this computer", ok(far))
        self.assertIn("PGHOST is not this computer", ok(far, allow_host="db.other.invalid", ask=typing("restore into db.elsewhere.invalid")))
        self.assertEqual(asked, [])
        self.assertIn("phrase was not typed", ok(far, allow_host="db.elsewhere.invalid", ask=typing("yes")))
        self.assertIn("phrase was not typed", ok(far, allow_host="db.elsewhere.invalid"))
        self.assertIsNone(ok(far, allow_host="db.elsewhere.invalid", ask=typing("restore into db.elsewhere.invalid")))
        self.assertIn("does not say where psql would connect", ok({"PGHOST": "localhost", "PGHOSTADDR": "203.0.113.9"}))

    def test_the_production_project_is_refused_whatever_is_typed(self):
        env = {"NEXT_PUBLIC_SUPABASE_URL": "https://abcdefghijklmnopqrst.supabase.co"}
        typing = lambda prompt: "restore into db.abcdefghijklmnopqrst.supabase.co"
        for target in ({"PGHOST": "db.abcdefghijklmnopqrst.supabase.co"}, {"PGHOST": "pooler.elsewhere.invalid", "PGUSER": "postgres.abcdefghijklmnopqrst"}):
            self.assertIn("production project", rebuild.restore_target({**env, **target}, allow_host=target["PGHOST"], ask=typing))
        self.assertIsNone(rebuild.restore_target({**env, "PGHOST": "localhost"}))


class Refusals(Case):
    def test_a_database_that_already_has_tables_is_left_exactly_alone(self):
        self.pg.relations = 3
        result = self.restore()
        self.assertEqual(result["result"], "refused")
        self.assertIn("already has 3 table(s)", result["reason"])
        self.assertEqual(len(self.pg.statements), 2)        # two questions, no change
        self.assertEqual(rebuild.summary(result), [f"[restore] REFUSED: {result['reason']}"])

    def test_the_wrong_encoding_and_a_missing_manifest_are_refused(self):
        self.pg.encoding = "LATIN1"
        self.assertEqual(self.restore()["reason"], "the target database is not UTF8")
        (self.folder / core.MANIFEST).unlink()
        self.assertIn("manifest.json is missing", self.restore()["reason"])

    def test_the_command_refuses_before_connecting(self):
        made = []
        connect = lambda env: made.append(env) or self.pg
        run = lambda env, **more: db_backup.restore_run(env, self.folder, connect=connect, log=self.logs.append, **more)
        self.assertEqual(run({"PGHOST": "db.elsewhere.invalid"}), 2)
        part = next(p for p in self.folder.iterdir() if p.name.endswith(".ndjson.gz"))
        whole = part.read_bytes()
        part.write_bytes(b"changed")
        self.assertEqual(run({"PGHOST": "localhost"}), 2)
        self.assertIn("do not match their sha256", self.logs[-1])
        self.assertEqual((made, self.pg.statements), ([], []))
        part.write_bytes(whole)
        self.assertEqual(run({"PGHOST": "localhost"}), 1)       # the fixture holds things that cannot be rebuilt
        self.assertTrue(any("not in the backup's manifest" in line for line in self.logs))
        self.pg, self.logs = FakeTarget(), []
        clean = {**self.manifest, "tables": [t for t in self.manifest["tables"] if t["name"] == "pets"], "schema": {}, "left_out": []}
        (self.folder / core.MANIFEST).write_text(json.dumps(clean), encoding="utf-8")
        self.assertEqual(run({"PGHOST": "localhost"}), 0, self.logs)
        self.assertIn("[restore] done: 5 made, 0 failed, 0 skipped", self.logs)


class Rebuild(Case):
    def test_everything_is_made_in_order_and_what_fails_is_named(self):
        result = self.restore(create_roles=True)
        self.assertEqual(result["result"], "done")
        at = self.pg.position
        order = ['create extension if not exists "pgcrypto"', 'create role "anon" nologin', 'create type public."mood" as enum', 'create table public."owners"',
                 'create sequence public."pets_id_seq"', 'insert into public."owners"', "do $restore$", 'add constraint "owners_pkey"',
                 'add constraint "owners_name_check"', 'add constraint "pets_owner_fk"', "CREATE INDEX pets_owner", "FUNCTION public.shout",
                 'create view public."owner_pets"', "set default now()", "CREATE TRIGGER pets_touch", "enable row level security",
                 'create policy "owners read"', 'revoke all on table public."owners"']
        self.assertEqual([at(x) for x in order], sorted(at(x) for x in order))

        self.assertEqual(result["failures"], [
            {"kind": "tables", "name": "odd", "code": "42704", "note": "made with plain columns instead, so its rows still load"},
            {"kind": "tables", "name": "events", "code": "none", "note": "a partitioned table: its columns and bounds are not in the manifest"}])
        self.assertEqual(result["failed"]["tables"], 2)
        self.assertEqual(sum(result["failed"].values()), 2)
        self.assertEqual(result["made"], {"extensions": 2, "roles": 3, "enums": 1, "tables": 5, "sequences": 3, "data": 4, "counters": 2, "keys": 5,
                                          "constraints": 2, "indexes": 3, "functions": 2, "views": 3, "defaults": 4, "triggers": 2,
                                          "row security": 3, "policies": 1, "grants": 10})
        skipped = {(s["kind"], s["name"]): s["why"] for s in result["skips"]}
        self.assertEqual(skipped, {
            ("extensions", "not_a_real_extension"): "not available on this server",
            ("data", "skipped_one"): "its rows are not in this run",
            ("data", "rate_things"): "its rows are not in this run",
            ("keys", "events.events_pkey"): "its partitioned parent table cannot be rebuilt",
            ("indexes", "gone_table.gone_idx"): "its table is not in the restored database",
            ("policies", "owners.absent may write"): f"role {ABSENT_ROLE} is not on this server",
            ("grants", f"table owners to {ABSENT_ROLE}"): "that role is not on this server"})
        self.assertEqual((result["tables"], result["rows"]), (4, 13))
        self.assertEqual(result["identity_by_default"], ["owners.id"])

    def test_the_sql_it_sends(self):
        self.restore(create_roles=True)
        ran = lambda needle: self.pg.ran(needle)[-1]
        wrap = lambda text: f"begin;\n{text}\ncommit;"
        self.assertEqual(ran('create table public."owners"'), wrap(
            'create table public."owners" ("id" bigint generated by default as identity not null, "name" text not null, "mood" public.mood, '
            '"created" timestamp with time zone, "slug" text generated always as (lower(name)) stored);'))
        self.assertEqual(ran('create table public."pets"'), wrap('create table public."pets" ("id" integer not null, "owner_id" bigint, "label" text);'))
        self.assertEqual(self.pg.ran('create table public."odd"')[1], wrap('create table public."odd" ("id" bigint, "thing" text);'))
        self.assertEqual(ran("create extension if not exists \"pgcrypto\""), wrap('create schema if not exists "extensions";\ncreate extension if not exists "pgcrypto" with schema "extensions";'))
        self.assertEqual(ran("as enum"), wrap("create type public.\"mood\" as enum ('calm', 'busy', 'it''s fine');"))
        # The identity column made its own sequence; it is only set. The others are created.
        self.assertEqual(ran("owners_id_seq"), wrap("select setval('public.\"owners_id_seq\"'::regclass, 3, true);"))
        self.assertEqual(ran('create sequence public."pets_id_seq"'), wrap("create sequence public.\"pets_id_seq\" increment by 1;\nselect setval('public.\"pets_id_seq\"'::regclass, 5, true);"))
        self.assertEqual(ran("never_used_seq"), wrap('create sequence public."never_used_seq" increment by 2;\n'))
        # A generated column is computed, not loaded.
        self.assertEqual(ran('insert into public."owners"'), wrap(
            'insert into public."owners" ("id", "name", "mood", "created") select r."id", r."name", r."mood", r."created" from backup_restore_stage.lines s '
            'cross join lateral json_populate_record(null::public."owners", s.line::json) r; truncate backup_restore_stage.lines;'))
        counters = self.pg.ran("do $restore$")
        self.assertEqual(len(counters), 2)
        self.assertIn("s regclass := pg_get_serial_sequence('public.\"owners\"', 'id')::regclass;", counters[0])
        self.assertIn("s regclass := 'public.pets_id_seq'::regclass;", counters[1])
        self.assertIn('select max("id")::bigint into m from public."pets";', counters[1])
        self.assertEqual(ran('add constraint "pets_owner_fk"'), wrap('alter table public."pets" add constraint "pets_owner_fk" FOREIGN KEY (owner_id) REFERENCES public.owners(id) ON DELETE CASCADE;'))
        # An index a key made is not made twice.
        self.assertEqual(self.pg.ran("CREATE UNIQUE INDEX owners_pkey"), [])
        self.assertEqual(ran("FUNCTION public.shout"), wrap("set local check_function_bodies = off;\n" + self.manifest["schema"]["functions"][0]["definition"].rstrip() + ";"))
        self.assertEqual(ran('view public."owner_pets"'), wrap('create view public."owner_pets" with (security_invoker=true) as\n'
                                                               + self.manifest["schema"]["views"][2]["definition"].strip().rstrip(";") + ";"))
        self.assertTrue(ran('view public."mood_counts"').startswith('begin;\ncreate materialized view public."mood_counts" as\nSELECT mood,'))
        self.assertEqual(ran("set default nextval"), wrap('alter table public."pets" alter column "id" set default nextval(\'public.pets_id_seq\'::regclass);'))
        self.assertEqual(self.pg.ran('alter column "slug"') + self.pg.ran('"owners" alter column "id"'), [])
        self.assertEqual(ran("CREATE TRIGGER pets_touch_off"), wrap(self.manifest["schema"]["triggers"][1]["definition"] + ';\nalter table public."pets" disable trigger "pets_touch_off";'))
        self.assertEqual(ran('"Mixed Case" enable row level'), wrap('alter table public."Mixed Case" enable row level security; alter table public."Mixed Case" force row level security;'))
        self.assertEqual(ran('create policy "owners read"'), wrap('create policy "owners read" on public."owners" as permissive for select to "authenticated" using ((mood = \'calm\'::public.mood));'))
        self.assertEqual(ran('revoke all on table public."owners"'), wrap(
            'revoke all on table public."owners" from public, "anon", "authenticated", "service_role";\n'
            'grant insert, select, update, delete, truncate, references, trigger on table public."owners" to "postgres";\n'
            'grant update on table public."owners" to "service_role";\n'
            'grant select on table public."owners" to "service_role" with grant option;'))
        # A table with no entries had no rights for anyone but its owner, and ends that way.
        self.assertEqual(ran('revoke all on table public."pets"'), wrap('revoke all on table public."pets" from public, "anon", "authenticated", "service_role";'))
        self.assertEqual(ran('routine public."shout"'), wrap(
            'revoke all on routine public."shout"(t text) from public, "anon", "authenticated", "service_role";\n'
            'grant execute on routine public."shout"(t text) to "postgres";\ngrant execute on routine public."shout"(t text) to "service_role";'))
        self.assertEqual(self.pg.ran('routine public."touch"'), [])     # no entries: anyone may run it, as before

    def test_nothing_of_the_operators_is_dropped_or_overwritten(self):
        self.restore(create_roles=True)
        said = "\n".join(self.pg.statements).lower()
        self.assertEqual(re.findall(r"drop \w+[^;]*;", said), ["drop schema if exists backup_restore_stage cascade;"])
        self.assertEqual(re.findall(r"truncate (?!backup_restore_stage\.lines)[^;]*;", said), [])
        self.assertNotIn("create or replace view", said)
        self.assertNotIn("delete from", said)
        self.assertEqual(self.pg.ran(f"create schema {rebuild.STAGE};"), [f"create schema {rebuild.STAGE}; create table {rebuild.STAGE}.lines (line text);"])

    def test_a_step_that_needs_a_later_one_is_tried_again_and_one_that_never_works_is_reported_once(self):
        self.pg.fail["CREATE TRIGGER pets_touch "] = ["42883", None]
        self.pg.fail['add constraint "owners_name_check"'] = ["23514", None]
        result = self.restore(create_roles=True)
        self.assertEqual(len(self.pg.ran("owners_shout ON")), 2)                 # failed, then made
        self.assertEqual(len(self.pg.ran('view public."owner_names"')), 2)
        self.assertEqual([f for f in result["failures"] if f["kind"] not in ("tables",)], [
            {"kind": "constraints", "name": "owners.owners_name_check", "code": "23514"},
            {"kind": "triggers", "name": "pets.pets_touch", "code": "42883"}])
        self.assertEqual((result["made"]["indexes"], result["made"]["views"], result["made"]["triggers"], result["made"]["constraints"]), (3, 3, 1, 1))
        lines = rebuild.summary(result)
        self.assertIn("[restore] FAILED triggers pets.pets_touch: SQLSTATE 42883", lines)
        self.assertIn("[restore] FAILED tables odd: SQLSTATE 42704 (made with plain columns instead, so its rows still load)", lines)
        self.assertIn("[restore]   constraints: 1 / 1 / 0", lines)
        self.assertEqual(lines[-1], "[restore] DONE WITH FAILURES: 53 made, 4 failed, 7 skipped")
        notes = rebuild.health_notes(result)
        self.assertEqual((notes["made"], notes["failed"], notes["skipped"], notes["failed_by_kind"]), (53, 4, 7, {"tables": 2, "constraints": 1, "triggers": 1}))
        self.assertIn("triggers pets.pets_touch 42883", notes["first_failures"])
        self.assertLess(len(json.dumps(notes)), 700)

    def test_roles_are_only_created_when_asked(self):
        result = self.restore()
        self.assertEqual((result["made"]["roles"], self.pg.ran("create role")), (0, []))
        skipped = {s["name"] for s in result["skips"] if s["kind"] in ("grants", "policies")}
        self.assertEqual(skipped, {"owners.owners read", "owners.absent may write", f"table owners to {ABSENT_ROLE}", "table owners to service_role",
                                   "view owner_pets to authenticated", "function shout(t text) to service_role"})
        self.assertEqual(self.pg.ran('revoke all on table public."pets"')[-1], 'begin;\nrevoke all on table public."pets" from public;\ncommit;')
        self.pg, self.logs = FakeTarget(), []
        self.pg.roles |= {"anon", "authenticated", "service_role"}             # a new Supabase project has them already
        self.pg.fail = {"public.no_such_type": ["42704", None]}
        result = self.restore()
        self.assertEqual((result["made"]["roles"], result["made"]["policies"]), (0, 1))

    def test_rows_that_do_not_load_or_do_not_match_fail_that_table_and_the_rest_goes_on(self):
        self.pg.fail['insert into public."pets"'] = ["22P02", None]
        self.pg.lose = "owners"
        result = self.restore(create_roles=True)
        data = [f for f in result["failures"] if f["kind"] == "data"]
        self.assertEqual(data, [{"kind": "data", "name": "owners", "code": "none", "note": "row count 2 after restore, 3 exported"},
                                {"kind": "data", "name": "pets", "code": "22P02", "note": "its rows could not be loaded; the table was left empty"}])
        self.assertEqual(self.pg.rows["pets"], [])
        self.assertEqual((result["made"]["data"], result["made"]["keys"]), (2, 5))

    def test_acl_entries(self):
        read = lambda items: rebuild.parse_acl(items, rebuild.TABLE_PRIVILEGES)
        self.assertEqual(read(["=r/postgres"]), [("", ["select"], [])])
        self.assertEqual(read(['"odd ""role"""=a*d/postgres']), [('odd "role"', ["delete"], ["insert"])])
        self.assertEqual(read(["someone=arwdDxtm/postgres"])[0][1], ["insert", "select", "update", "delete", "truncate", "references", "trigger", "maintain"])
        for bad in (["someone=Z/postgres"], ["no equals sign"]):
            with self.assertRaises(ValueError):
                read(bad)
        # An entry that cannot be read is a failure, never a guess.
        tally = rebuild.Tally()
        self.assertIsNone(rebuild.grant_step('table public."t"', "table t", ["someone=Z/postgres"], rebuild.TABLE_PRIVILEGES, {"someone"}, tally))
        self.assertEqual(tally.failures, [{"kind": "grants", "name": "table t", "code": "none", "note": "not applied: privilege Z"}])

    def test_a_view_option_that_is_not_plain_is_quoted(self):
        text = rebuild.view_sql({"name": "v", "definition": "SELECT 1;", "options": ["security_barrier=true", "check_option=it's"]})
        self.assertEqual(text, "create view public.\"v\" with (security_barrier=true, check_option='it''s') as\nSELECT 1;")


class Weekly(Harness):
    """The job: the full restore follows a stored run and can only make it partial."""

    def run_with(self, restorer):
        self.project.add("solid", people(3), primary_key=["id"])
        return db_backup.backup(dict(ENV), http=self.project, runner=self.pg, sleep=self.sleeps.append, log=self.logs.append,
                                clock=lambda: 0.0, started=STARTED, options={"page_rows": 3}, restorer=restorer)

    def test_a_clean_restore_keeps_the_run_ok_and_its_counts_are_on_the_row(self):
        seen = []

        def restorer(folder):
            seen.append(sorted(p.name for p in folder.iterdir()))
            return rebuild.restore(folder, FakeTarget(), self.logs.append)

        result = self.run_with(restorer)
        self.assertEqual((result["status"], result["reason"]), ("ok", None))
        self.assertEqual(seen, [["COMPLETE.ok.json", "manifest.json", "t0001_solid.part0001.ndjson.gz"]])
        notes = self.project.health[0]["notes"]["restore"]
        self.assertEqual((notes["result"], notes["failed"], notes["rows"], notes["first_failures"]), ("done", 0, 3, []))
        self.assertGreater(notes["made"], 0)

    def test_a_restore_with_failures_makes_the_run_partial_never_failed_and_the_data_stays_stored(self):
        def restorer(folder):
            target = FakeTarget()
            target.fail = {"create view": ["42P01", None]}
            return rebuild.restore(folder, target, self.logs.append)

        result = self.run_with(restorer)
        self.assertEqual(result["status"], "partial")
        self.assertRegex(result["reason"], r"^the full restore rebuilt \d+ object\(s\) and could not rebuild 1$")
        self.assertIn("runs/2026-12-27T080000Z/COMPLETE.ok.json", self.project.objects)
        row = self.project.health[0]
        self.assertEqual((row["status"], row["error_message"]), ("partial", result["reason"]))
        self.assertEqual(row["notes"]["restore"]["first_failures"], ["views a_view 42P01"])
        self.assertEqual(db_backup.main.__module__, "src.bots.db_backup")
        self.assert_nothing_private_logged()

    def test_a_restore_that_cannot_run_or_blows_up_is_partial_too(self):
        result = self.run_with(lambda folder: {"result": "refused", "reason": "the scratch database could not be made (57P03)"})
        self.assertEqual((result["status"], result["reason"]), ("partial", "the full restore did not run: the scratch database could not be made (57P03)"))
        self.assertEqual(self.project.health[0]["notes"]["restore"], {"result": "refused", "why": "the scratch database could not be made (57P03)"})
        self.setUp()

        def broken(folder):
            raise RuntimeError(f"{SECRET} in an error text")

        result = self.run_with(broken)
        self.assertEqual((result["status"], result["reason"]), ("partial", "the full restore stopped: unexpected RuntimeError"))
        self.assertIn("runs/2026-12-27T080000Z/COMPLETE.ok.json", self.project.objects)
        self.assert_nothing_private_logged()

    def test_tables_left_out_on_purpose_keep_their_shape_in_the_manifest(self):
        self.project.add("request_rate_buckets", people(2), primary_key=["id"])
        self.run_with(None)
        left = self.stored_manifest()["left_out"]
        self.assertEqual([(t["name"], [c["name"] for c in t["columns"]], t["rls"]) for t in left], [("request_rate_buckets", ["id", "note"], True)])
        self.assertEqual(self.project.health[0]["notes"]["restore"], "not_run")


class ScratchDatabase(Case):
    def test_the_weekly_restore_uses_its_own_database_and_removes_it(self):
        admin, made = FakeTarget(), []

        def connect(env):
            made.append(env.get("PGDATABASE"))
            return admin if len(made) == 1 else self.pg

        result = rebuild.drill_restore(self.folder, {"PGHOST": "localhost", "PGDATABASE": "postgres"}, self.logs.append, connect)
        self.assertEqual((result["result"], made), ("done", ["postgres", rebuild.DRILL_DATABASE]))
        self.assertEqual(admin.statements, ["drop database if exists falco_restore_drill with (force);",
                                            "create database falco_restore_drill template template0 encoding 'UTF8';",
                                            "drop database if exists falco_restore_drill with (force);"])
        self.assertEqual(self.pg.ran('create role "service_role" nologin'), ['begin;\ncreate role "service_role" nologin;\ncommit;'])
        self.assertTrue(any(line.startswith("[restore] DONE WITH FAILURES") for line in self.logs))

    def test_it_never_leaves_this_machine(self):
        result = rebuild.drill_restore(self.folder, {"PGHOST": "db.elsewhere.invalid"}, self.logs.append, lambda env: self.fail("connected"))
        self.assertEqual(result, {"result": "refused", "reason": "PGHOST is not this machine"})


if __name__ == "__main__":
    unittest.main()
