"""The weekly healthy page capture: recording adds no request, only healthy
runs are kept, the bucket stays private and under its size line, and a stored
capture comes back to where repair reads it.

Storage and the sources are faked in memory. Every page here is invented: the
people, addresses and case numbers are made up, and each is a marker that
must never reach a log line or a health row."""
import base64
import contextlib
import gzip
import hashlib
import io
import json
import os
import re
import shutil
import sys
import tarfile
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

import requests
from requests.adapters import BaseAdapter

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from src.bots import _base, _db_backup as core, _page_store as store, _source_access, page_capture as pc, repair  # noqa: E402

MARKERS = ("Zebulon Markerfield", "Ottoline Markerby", "4417 Markerwood Loop", "88 Markerdale Court", "MRK-90001", "MRK-90002", "Markerton")
HEAD = ["County", "Sale Date", "Case #", "Address", "Owner"]
ROWS = [["Markerton", "2027-06-02", "MRK-90001", "4417 Markerwood Loop", "Zebulon Markerfield"],
        ["Markerton", "2027-06-03", "MRK-90002", "88 Markerdale Court", "Ottoline Markerby"]]
URL = "https://source.test/sales"
BASE = "https://project.invalid"
ENV = {"NEXT_PUBLIC_SUPABASE_URL": BASE, "SUPABASE_SERVICE_ROLE_KEY": "KEYVALUE-not-real"}
WEDNESDAY = datetime(2026, 12, 30, 12, 5, tzinfo=timezone.utc)
BOT = "repair_sample"


def html(head=HEAD, rows=ROWS):
    return ("<html><body><table class='sales'><thead><tr>" + "".join(f"<th>{h}</th>" for h in head) + "</tr></thead><tbody>"
            + "".join("<tr>" + "".join(f"<td>{c}</td>" for c in row) + "</tr>" for row in rows) + "</tbody></table></body></html>").encode()


class Response:
    def __init__(self, status=200, body=b"", headers=None):
        self.status_code = status
        self.content = body if isinstance(body, bytes) else json.dumps(body).encode("utf-8")
        self.headers = headers or {}


class Project:
    """The Storage and REST answers the capture relies on, held in memory."""

    def __init__(self, bucket=None):
        self.bucket = bucket      # None (missing) or {"public": bool}
        self.objects = {}         # path inside the bucket -> bytes, or a size for a file that is only weighed
        self.health, self.calls, self.fail = [], [], []

    def __call__(self, method, url, headers=None, params=None, data=None, timeout=None):
        assert url.startswith(BASE + "/") and headers["apikey"] == ENV["SUPABASE_SERVICE_ROLE_KEY"]
        path = url[len(BASE):]
        body = data.read() if hasattr(data, "read") else data
        self.calls.append((method, path))
        for i, (test, response) in enumerate(self.fail):
            if test(method, path):
                self.fail.pop(i)
                return response
        if path == "/rest/v1/bot_run_health":
            self.health.append(json.loads(body))
            return Response(201)
        if path == f"/storage/v1/bucket/{pc.BUCKET}":
            return Response(200, {"id": pc.BUCKET, **self.bucket}) if self.bucket else Response(400, {"statusCode": "404", "error": "Bucket not found"})
        if path == "/storage/v1/bucket":
            made = json.loads(body)
            assert made["id"] == pc.BUCKET
            self.bucket = {"public": bool(made["public"])}
            return Response(200, {"name": pc.BUCKET})
        if path == f"/storage/v1/object/list/{pc.BUCKET}":
            prefix = json.loads(body)["prefix"]
            names = {}
            for held, content in self.objects.items():
                if held.startswith(prefix):
                    first, _, rest = held[len(prefix):].partition("/")
                    names[first] = None if rest else content if isinstance(content, int) else len(content)
            return Response(200, [{"name": n, "id": None if size is None else "file", "metadata": None if size is None else {"size": size}}
                                  for n, size in sorted(names.items())])
        prefix = f"/storage/v1/object/{pc.BUCKET}"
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

    def captures(self, bot=BOT):
        return sorted(p.split("/")[-1][:-4] for p in self.objects if p.startswith(f"{pc.PREFIX}/{bot}/") and p.endswith(".tar"))


class Site(BaseAdapter):
    """Stands where the network would be, and writes down every request."""

    def __init__(self, body=None):
        super().__init__()
        self.body, self.seen = body or html(), []

    def send(self, request, **_kwargs):
        self.seen.append((request.method, request.url, request.body))
        r = requests.Response()
        r.status_code, r.url, r.request = 200, request.url, request
        r.headers["Content-Type"] = "text/html; charset=utf-8"
        r.raw = io.BytesIO(self.body)
        return r

    def close(self):
        pass


class SampleBot(_base.BotBase):
    """A list page, a form and a detail page, the way real bots read."""
    name = BOT
    throttle_seconds = 0

    def scrape(self):
        first = self.fetch(URL, params={"state": "TN"})
        self.fetch(URL + "/find", method="POST", data={"page": "2"})
        self.fetch(URL + "/detail/1", allow_redirects=False)
        return [first.text.count("<tr>")]


class Harness(unittest.TestCase):
    def setUp(self):
        self.temp = Path(tempfile.mkdtemp(prefix="falco-capture-test-"))
        self.addCleanup(shutil.rmtree, self.temp, True)
        self.folder = self.temp / "runner"
        self.folder.mkdir()
        self.armed = {**ENV, pc.SWITCH: "1", store.CAPTURE_BOTS_ENV: f"{BOT},quiet_sample", store.CAPTURE_DIR_ENV: str(self.folder)}
        self.summary = self.temp / "summary.json"
        self.project = Project({"public": False})
        self.logs = []
        for patch in (mock.patch.object(store, "HOME", self.temp / "home"), mock.patch.object(store, "_weekly", {}),
                      mock.patch.object(pc, "BOTS", ((BOT, 2), ("quiet_sample", 1))), mock.patch("time.sleep"),
                      mock.patch.dict(os.environ, {"GITHUB_ACTIONS": "", store.ENV: "", store.CAPTURE_DIR_ENV: "", store.CAPTURE_BOTS_ENV: ""})):
            patch.start()
            self.addCleanup(patch.stop)

    def tearDown(self):
        """Nothing a log line or a health row says may come from a page."""
        said = ("\n".join(self.logs) + json.dumps(self.project.health)).casefold()
        for marker in MARKERS:
            self.assertNotIn(marker.casefold(), said)

    def page(self, stamp, body=None, bot=BOT, home=None, skipped=""):
        """One saved response, in the layout _page_store.py writes."""
        folder = (home / "pages" if home else self.folder / bot) / f"{stamp}-1"
        folder.mkdir(parents=True)
        entry = {"method": "GET", "url": URL, "skipped": skipped} if skipped else {
            "method": "GET", "url": URL, "status": 200, "final_url": URL, "headers": {"Content-Type": "text/html; charset=utf-8"},
            "content": base64.b64encode(body or html()).decode("ascii")}
        (folder / f"{store.request_key('GET', URL, None, True)}-0000.json.gz").write_bytes(gzip.compress(json.dumps(entry).encode()))
        (folder / f"bot-{bot}").touch()
        return folder

    def ran(self, status="ok", fetched=2, bot=BOT):
        self.summary.write_text(json.dumps({"bots": [{"bot": bot, "status": status, "fetched": fetched, "staged": 1}]}), encoding="utf-8")

    def store(self, verify=lambda bot, capture, out: 2, env=None):
        self.folder.mkdir(exist_ok=True)
        return pc.store_run(self.armed if env is None else env, summary_path=self.summary, http=self.project, verify=verify,
                            sleep=lambda _s: None, log=self.logs.append)

    def week(self, stamp, **kwargs):
        self.page(stamp)
        self.ran()
        return self.store(**kwargs)


class RequestNeutral(Harness):
    def read(self, env):
        with mock.patch.dict(os.environ, env):
            bot = SampleBot()
            site = Site()
            bot.session.mount("https://", site)
            return bot.scrape(), site.seen, "send" in vars(bot.session)

    def test_recording_changes_neither_the_number_nor_the_order_of_requests(self):
        on = {store.CAPTURE_DIR_ENV: str(self.folder), store.CAPTURE_BOTS_ENV: BOT}
        plain, asked_plain, wrapped = self.read({})
        self.assertFalse(wrapped)
        saved, asked_saved, wrapped = self.read(on)
        self.assertTrue(wrapped)
        self.assertEqual(3, len(asked_plain))
        self.assertEqual(asked_plain, asked_saved)
        self.assertEqual(plain, saved)
        capture = next((self.folder / BOT).iterdir())
        self.assertEqual({"responses": 3, "skipped": {}}, pc.inspect(capture))
        # A second bot object of the same name (some review bots reuse a source's reader) shares the folder.
        self.read(on)
        self.assertEqual(1, len(list((self.folder / BOT).iterdir())))

    def test_only_the_named_bots_are_saved_and_never_under_the_checkout(self):
        _, asked, wrapped = self.read({store.CAPTURE_DIR_ENV: str(self.folder), store.CAPTURE_BOTS_ENV: "another_bot"})
        self.assertEqual((3, True), (len(asked), wrapped))
        self.assertEqual([], list(self.folder.iterdir()))
        inside = ROOT / "data" / "page_replay" / "never-made"
        _, asked, wrapped = self.read({store.CAPTURE_DIR_ENV: str(inside), store.CAPTURE_BOTS_ENV: BOT, "GITHUB_ACTIONS": "true"})
        self.assertEqual((3, False), (len(asked), wrapped))
        self.assertFalse(inside.exists())
        # The local switch is still off in a job, and the weekly one needs its folder.
        for env in ({store.ENV: "1", "GITHUB_ACTIONS": "true"}, {store.CAPTURE_BOTS_ENV: BOT}):
            self.assertFalse(self.read(env)[2])
        self.assertFalse((self.temp / "home").exists())

    def test_a_bot_past_its_size_cap_is_not_kept(self):
        with mock.patch.object(store, "CAPTURE_BOT_BYTES", 400):
            _, asked, _ = self.read({store.CAPTURE_DIR_ENV: str(self.folder), store.CAPTURE_BOTS_ENV: BOT})
        self.assertEqual(3, len(asked))
        held = pc.inspect(next((self.folder / BOT).iterdir()))
        self.assertTrue(held["skipped"].get("folder full"))
        self.assertEqual("over_size_cap", pc.judge(1, {"status": "ok", "fetched": 9}, held))


class Healthy(unittest.TestCase):
    def test_which_runs_are_kept(self):
        whole = {"responses": 3, "skipped": {}}
        for status, fetched, held, want in (
                ("ok", 5, whole, ""), ("all_dupes", 5, whole, ""), ("ok", 4, whole, "under_floor"), ("all_dupes", 0, whole, "under_floor"),
                ("zero_yield", 0, whole, "not_healthy"), ("frozen_source", 9, whole, "not_healthy"), ("below_threshold", 9, whole, "not_healthy"),
                ("failed", 9, whole, "not_healthy"), ("timed_out", 9, whole, "not_healthy"), ("skipped_budget", 0, whole, "not_healthy"),
                ("source_stopped", 0, whole, "not_healthy"), ("ok", 5, None, "nothing_recorded"), ("ok", 5, {"responses": 0, "skipped": {}}, "nothing_recorded"),
                ("ok", 5, {"responses": 3, "skipped": {"folder full": 1}}, "over_size_cap"), ("ok", 5, {"responses": 3, "skipped": {"credential": 1}}, "incomplete"),
                ("ok", 5, {"responses": 3, "skipped": {"streamed": 1}}, "incomplete"), ("ok", 5, {"responses": 3, "skipped": {"unreadable": 1}}, "incomplete")):
            self.assertEqual(want, pc.judge(5, {"status": status, "fetched": fetched}, held), (status, fetched, held))
        self.assertEqual("not_run", pc.judge(5, None, whole))
        self.assertEqual("", pc.judge(0, {"status": "ok", "fetched": 1}, whole))
        self.assertEqual("under_floor", pc.judge(0, {"status": "all_dupes", "fetched": 0}, whole))

    def test_the_chosen_bots_can_be_replayed_and_fit_the_budget(self):
        runner = (ROOT / "src" / "bots" / "_run_new.py").read_text(encoding="utf-8")
        heavy = re.search(r"HEAVY_BOTS = \{([^}]*)\}", runner).group(1)
        for bot, floor in pc.BOTS:
            source = repair.bot_file(ROOT, bot)
            self.assertIsNotNone(source, bot)                                   # a BotBase scrape() replay can run
            self.assertIsNone(_source_access.stopped(bot), bot)
            self.assertRegex(runner, rf'\n    \("{bot}", ', bot)                # the daily job runs it
            self.assertNotIn(f'"{bot}"', heavy)
            own = re.search(r"^\s+expected_min_yield\s*=\s*(\d+)", source.read_text(encoding="utf-8"), re.M)
            self.assertEqual(max(1, int(own.group(1))), floor, bot)
        self.assertEqual(len(pc.BOTS), len(dict(pc.BOTS)))
        self.assertLessEqual((len(pc.BOTS) * pc.KEEP + 1) * pc.MAX_CAPTURE_BYTES, pc.BUCKET_LIMIT_BYTES)
        self.assertEqual(150 * 1024 * 1024, pc.BUCKET_LIMIT_BYTES)

    def test_the_daily_job_never_uploads_or_caches_the_pages(self):
        job = (ROOT / ".github" / "workflows" / "daily.yml").read_text(encoding="utf-8")
        self.assertLess(job.index("page_capture plan"), job.index("python -m src.bots._run_new"))
        self.assertLess(job.index("python -m src.bots._run_new"), job.index("page_capture store"))
        self.assertLess(job.index("page_capture store"), job.index("python -m src.bots._alert"))
        self.assertNotIn("page_replay", job)
        self.assertNotIn("FALCO_PAGE_CAPTURE_DIR", job)       # no step is ever given the folder to upload
        self.assertNotIn("runner.temp", job)
        self.assertEqual(0, __import__("subprocess").run(["git", "-C", str(ROOT), "check-ignore", "-q", "data/page_replay/pages/x"]).returncode)


class Plan(Harness):
    def plan(self, env=None, now=WEDNESDAY):
        with mock.patch.dict(os.environ, {"RUNNER_TEMP": str(self.temp)}):
            return pc.plan({**ENV, pc.SWITCH: "1", "RUNNER_TEMP": str(self.temp), **(env or {})}, now, http=self.project,
                           sleep=lambda _s: None, log=self.logs.append)

    def test_only_the_first_wednesday_run_records(self):
        for env, now, why in (({pc.SWITCH: "0"}, WEDNESDAY, "off"), ({pc.SWITCH: ""}, WEDNESDAY, "off"),
                              ({}, WEDNESDAY.replace(day=29), "not the weekly"), ({}, WEDNESDAY.replace(day=31), "not the weekly"),
                              ({}, WEDNESDAY.replace(hour=21), "not the weekly"), ({"SUPABASE_SERVICE_ROLE_KEY": ""}, WEDNESDAY, "is not set")):
            self.assertEqual({}, self.plan(env, now))
            self.assertIn(why, self.logs[-1])
            self.assertIn("nothing is recorded", self.logs[-1])
        self.assertEqual([], self.project.calls)              # none of those asked the project anything
        made = self.plan()
        self.assertEqual(f"{BOT},quiet_sample", made[store.CAPTURE_BOTS_ENV])
        folder = Path(made[store.CAPTURE_DIR_ENV])
        self.assertTrue(folder.is_dir() and folder.parent == self.temp)
        self.assertIn("no extra request", self.logs[-1])

    def test_nothing_is_recorded_without_a_private_bucket(self):
        self.project.bucket = {"public": True}
        self.assertEqual({}, self.plan())
        self.assertIn("is not private", self.logs[-1])
        self.project.bucket = None
        self.project.fail.append((lambda m, p: (m, p) == ("POST", "/storage/v1/bucket"), Response(403, {"statusCode": "403"})))
        self.assertEqual({}, self.plan())
        self.assertIn("could not be created: HTTP 403", self.logs[-1])
        self.assertTrue(self.plan())                           # a missing bucket is made private, like the backup's
        self.assertEqual({"public": False}, self.project.bucket)

    def test_the_command_hands_the_settings_to_the_job_and_never_fails_it(self):
        out = io.StringIO()
        target = self.temp / "github_env"
        with contextlib.redirect_stdout(out):
            with mock.patch.dict(os.environ, {"GITHUB_ENV": ""}):
                self.assertEqual(0, pc.main(["plan"]))
            with mock.patch.dict(os.environ, {"GITHUB_ENV": str(target)}), mock.patch.object(pc, "plan", return_value={"A": "1", "B": "x"}):
                self.assertEqual(0, pc.main(["plan"]))
            self.assertEqual("A=1\nB=x\n", target.read_text(encoding="utf-8"))
            with mock.patch.dict(os.environ, {"GITHUB_ENV": str(target)}), mock.patch.object(pc, "plan", side_effect=RuntimeError("Zebulon Markerfield")):
                self.assertEqual(0, pc.main(["plan"]))
            with mock.patch.dict(os.environ, {store.CAPTURE_DIR_ENV: ""}):
                self.assertEqual(0, pc.main(["store"]))
        self.logs.append(out.getvalue())
        self.assertIn("unexpected RuntimeError", out.getvalue())
        self.assertIn("recorded nothing", out.getvalue())


class Store(Harness):
    def test_a_healthy_run_is_stored_and_nothing_stays_on_the_runner(self):
        result = self.week("20261230T120500Z")
        self.assertEqual(("ok", True), (result["status"], result["recorded"]))
        self.assertEqual(["20261230T120500Z-1"], self.project.captures())
        marker = json.loads(self.project.objects[f"healthy/{BOT}/20261230T120500Z-1.ok.json"])
        packed = self.project.objects[f"healthy/{BOT}/20261230T120500Z-1.tar"]
        self.assertEqual((hashlib.sha256(packed).hexdigest(), len(packed), 1, 2, 2, "ok"),
                         (marker["sha256"], marker["bytes"], marker["responses"], marker["rows_live"], marker["rows_replayed"], marker["run_status"]))
        self.assertFalse(self.folder.exists())
        row = self.project.health[0]
        self.assertEqual((pc.SOURCE, "ok", 1, 1, 1, None), (row["bot_source"], row["status"], row["fetched_count"], row["parsed_count"],
                                                            row["staged_count"], row["error_message"]))
        self.assertEqual({BOT: "stored", "quiet_sample": "not_run"}, row["notes"]["outcomes"])
        self.assertEqual((len(packed), 1, pc.BUCKET_LIMIT_BYTES), (row["notes"]["bytes_stored"], row["notes"]["captures_held"], row["notes"]["limit_bytes"]))
        # The private check comes before the upload, in this step too.
        asked = self.project.calls
        self.assertLess(asked.index(("GET", f"/storage/v1/bucket/{pc.BUCKET}")),
                        asked.index(("POST", f"/storage/v1/object/{pc.BUCKET}/healthy/{BOT}/20261230T120500Z-1.tar")))
        with tarfile.open(fileobj=io.BytesIO(packed)) as tar:
            self.assertEqual(2, len(tar.getnames()))

    def test_runs_that_were_not_healthy_are_not_stored(self):
        for status, fetched, why in (("zero_yield", 0, "not_healthy"), ("failed", 0, "not_healthy"), ("frozen_source", 2, "not_healthy"),
                                     ("below_threshold", 2, "not_healthy"), ("ok", 1, "under_floor")):
            self.page("20261230T120500Z")
            self.ran(status, fetched)
            self.assertEqual("ok", self.store()["status"])
            self.assertEqual(why, self.project.health[-1]["notes"]["outcomes"][BOT])
            self.assertFalse(self.folder.exists())
        self.page("20261230T120500Z")
        self.ran("all_dupes", 2)
        self.store()
        self.assertEqual("stored", self.project.health[-1]["notes"]["outcomes"][BOT])
        # all_dupes read rows; one run alone asked storage for anything.
        self.assertEqual(1, len(self.project.captures()))
        self.assertEqual(1, sum(1 for call in self.project.calls if call == ("GET", f"/storage/v1/bucket/{pc.BUCKET}")))

    def test_pages_the_parser_cannot_read_offline_or_that_are_not_whole_are_not_stored(self):
        self.week("20261230T120500Z", verify=lambda bot, capture, out: 0)
        self.assertEqual("not_replayable", self.project.health[-1]["notes"]["outcomes"][BOT])
        self.page("20261230T120500Z", skipped="credential")
        self.ran()
        self.store()
        self.assertEqual("incomplete", self.project.health[-1]["notes"]["outcomes"][BOT])
        self.ran()
        self.store()                                           # the bot ran and read rows, but not through its session
        self.assertEqual("nothing_recorded", self.project.health[-1]["notes"]["outcomes"][BOT])
        self.page("20261230T120500Z")
        self.summary.unlink()
        self.store()
        self.assertEqual("not_run", self.project.health[-1]["notes"]["outcomes"][BOT])
        with mock.patch.object(pc, "MAX_CAPTURE_BYTES", 1000):
            self.week("20261230T120500Z")
        self.assertEqual("over_size_cap", self.project.health[-1]["notes"]["outcomes"][BOT])
        self.assertEqual([], self.project.captures())
        self.assertEqual({"ok"}, {row["status"] for row in self.project.health})

    def test_the_newest_two_healthy_captures_of_a_bot_are_kept(self):
        for stamp in ("20261209T120500Z", "20261216T120500Z", "20261223T120500Z", "20261230T120500Z"):
            self.week(stamp)
        self.assertEqual(["20261223T120500Z-1", "20261230T120500Z-1"], self.project.captures())
        self.assertEqual(4, len(self.project.objects))
        self.assertEqual(2, self.project.health[-1]["notes"]["captures_held"])
        # A second run the same day does not push last week's capture out.
        self.week("20261230T130000Z")
        self.assertEqual("already_stored_today", self.project.health[-1]["notes"]["outcomes"][BOT])
        self.assertEqual(["20261223T120500Z-1", "20261230T120500Z-1"], self.project.captures())
        # A broken week stores nothing and removes nothing: the last healthy pages stay however old they get.
        self.page("20270106T120500Z")
        self.ran("zero_yield", 0)
        self.store()
        self.assertEqual(["20261223T120500Z-1", "20261230T120500Z-1"], self.project.captures())

    def test_which_captures_leave(self):
        held = [pc.Held(BOT, n, 10, marked) for n, marked in (("a", True), ("b", False), ("c", True), ("d", True), ("e", False))]
        self.assertEqual(["a", "b"], pc.leaving(held))
        self.assertEqual([], pc.leaving([h for h in held if not h.marked]))
        self.assertEqual(["a", "b", "c"], pc.leaving(held, keep=1))

    def test_the_size_line_is_enforced(self):
        new = pc.Held(BOT, "c", 40, True)
        mine = [pc.Held(BOT, "a", 40, True), pc.Held(BOT, "b", 40, True)]
        other_bot = [pc.Held("quiet_sample", "a", 40, True)]
        self.assertEqual((True, []), pc.room(mine + other_bot, 0, new, limit=160))
        self.assertEqual((True, ["a"]), pc.room(mine + other_bot, 0, new, limit=120))       # the one leaving anyway goes first
        self.assertEqual((False, []), pc.room(mine + other_bot, 0, new, limit=119))
        self.assertEqual((False, []), pc.room(mine + other_bot, 1, new, limit=120))         # files that are not ours count too
        # In a whole run: something else fills the bucket, so the capture is refused and nothing of ours is removed.
        self.week("20261223T120500Z")
        self.project.objects["someone-elses-file.bin"] = pc.BUCKET_LIMIT_BYTES
        result = self.week("20261230T120500Z")
        self.assertEqual("ok", result["status"])
        self.assertEqual("no_room", self.project.health[-1]["notes"]["outcomes"][BOT])
        self.assertEqual(["20261223T120500Z-1"], self.project.captures())
        self.assertIn("someone-elses-file.bin", self.project.objects)
        self.assertGreater(self.project.health[-1]["notes"]["bucket_bytes"], pc.BUCKET_LIMIT_BYTES)

    def test_a_bucket_that_is_not_private_gets_nothing(self):
        self.project.bucket = {"public": True}
        result = self.week("20261230T120500Z")
        self.assertEqual("failed", result["status"])
        self.assertIn("is not private", result["reason"])
        self.assertEqual({}, self.project.objects)
        self.assertFalse(any(m == "POST" and "/object/" in p and "/list/" not in p for m, p in self.project.calls))
        self.assertFalse(self.folder.exists())
        self.assertEqual(("failed", "not_stored"), (self.project.health[0]["status"], self.project.health[0]["notes"]["outcomes"][BOT]))

    def test_a_failed_upload_leaves_no_half_capture(self):
        self.project.fail.append((lambda m, p: m == "POST" and p.endswith(".ok.json"), Response(500, {"message": "Zebulon Markerfield"})))
        self.project.fail *= core.ATTEMPTS
        result = self.week("20261230T120500Z")
        self.assertEqual("failed", result["status"])
        self.assertEqual({}, self.project.objects)
        self.assertEqual("upload_failed", self.project.health[0]["notes"]["outcomes"][BOT])
        self.assertFalse(self.folder.exists())

    def test_without_credentials_or_a_recording_nothing_is_asked(self):
        self.page("20261230T120500Z")
        self.ran()
        result = self.store(env={k: v for k, v in self.armed.items() if k != "SUPABASE_SERVICE_ROLE_KEY"})
        self.assertEqual("not_configured", result["status"])
        self.assertFalse(self.folder.exists())                 # the pages are removed all the same
        result = pc.store_run({**ENV}, summary_path=self.summary, http=self.project, log=self.logs.append)
        self.assertEqual("not_armed", result["status"])
        self.assertEqual(([], []), (self.project.calls, self.project.health))

    def test_an_unexpected_error_says_only_its_kind_and_still_removes_the_pages(self):
        def broken(bot, capture, out):
            raise RuntimeError("Zebulon Markerfield, 4417 Markerwood Loop")
        result = self.week("20261230T120500Z", verify=broken)
        self.assertEqual(("failed", "unexpected RuntimeError"), (result["status"], result["reason"]))
        self.assertFalse(self.folder.exists())
        self.assertEqual("unexpected RuntimeError", self.project.health[0]["error_message"])


SAMPLE_BOT = '''
from bs4 import BeautifulSoup

from ._base import BotBase, LeadPayload


class RepairSampleBot(BotBase):
    name = "repair_sample"
    throttle_seconds = 0

    def scrape(self):
        res = self.fetch("https://source.test/sales")
        table = BeautifulSoup(res.text, "html.parser").select_one("table.sales")
        head = [th.get_text(strip=True) for th in table.find_all("th")]
        leads = []
        for tr in table.select("tbody tr"):
            row = dict(zip(head, [td.get_text(strip=True) for td in tr.find_all("td")]))
            leads.append(LeadPayload(bot_source=self.name, pipeline_lead_key=self.make_lead_key(self.name, row["Case #"]),
                                     property_address=row["Address"], county=row["County"], owner_name_records=row["Owner"],
                                     trustee_sale_date=row["Sale Date"]))
        return leads
'''


class RoundTrip(Harness):
    """Recorded in a run, proven by the real offline replay, stored, fetched to
    another machine's folder, and used by a real repair run."""

    @classmethod
    def setUpClass(cls):
        cls.code = Path(tempfile.mkdtemp(prefix="falco-capture-code-"))
        cls.addClassCleanup(shutil.rmtree, cls.code, True)
        shutil.copytree(ROOT / "src", cls.code / "src", ignore=shutil.ignore_patterns("__pycache__"))
        (cls.code / "src" / "bots" / "repair_sample_bot.py").write_text(SAMPLE_BOT, encoding="utf-8")

    def record(self):
        """The sample bot's one request, saved by the weekly switch itself."""
        with mock.patch.dict(os.environ, {store.CAPTURE_DIR_ENV: str(self.folder), store.CAPTURE_BOTS_ENV: BOT}):
            session = _base.make_session()
            session.falco_bot = BOT
            session.mount("https://", Site())
            session.request("GET", URL, timeout=30)
        return next((self.folder / BOT).iterdir()).name

    def fetch(self, bot=BOT, **kwargs):
        return pc.fetch(ENV, bot, http=self.project, sleep=lambda _s: None, log=self.logs.append, **kwargs)

    def test_store_fetch_and_repair(self):
        name = self.record()
        self.ran("all_dupes", 2)
        result = self.store(verify=lambda bot, capture, out: pc.replays(bot, capture, out, root=self.code))
        self.assertEqual("ok", result["status"], self.logs)
        self.assertEqual([name], self.project.captures())
        self.assertEqual(2, json.loads(self.project.objects[f"healthy/{BOT}/{name}.ok.json"])["rows_replayed"])
        self.assertFalse(self.folder.exists())

        # The operator's machine: the page as it is now (a renamed header), then the healthy pages from the bucket.
        renamed = ["Auction Date" if h == "Sale Date" else h for h in HEAD]
        self.page("20991231T120000Z", html(renamed), home=store.HOME)
        self.assertEqual(0, self.fetch())
        target = store.HOME / "pages" / name
        self.assertEqual({f"bot-{BOT}", f"{store.request_key('GET', URL, None, True)}-0000.json.gz"}, {p.name for p in target.iterdir()})
        self.assertIn(f"next: python -m src.bots.repair {BOT}", self.logs[-1])
        self.assertEqual([target.parent / name, target.parent / "20991231T120000Z-1"], repair.captures_of(BOT))
        self.assertEqual([], [p for p in target.parent.iterdir() if p.name.startswith(".fetch-")])
        calls = len(self.project.calls)
        self.assertEqual(0, self.fetch())                      # already here: one listing, no download
        self.assertEqual(calls + 1, len(self.project.calls))
        self.assertIn("already on this computer", self.logs[-1])

        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = repair.main([BOT], root=self.code)
        self.logs.append(out.getvalue())
        self.assertEqual(0, code, out.getvalue())
        self.assertIn("newest pages: saved 2099-12-31 12:00 UTC, 1 saved responses, 0 rows", out.getvalue())
        self.assertRegex(out.getvalue(), r"last healthy pages: saved \d{4}-\d\d-\d\d \d\d:\d\d UTC, 1 saved responses, 2 rows")
        self.assertIn("likely cause: A header was renamed.", out.getvalue())
        self.assertNotIn("page_capture fetch", out.getvalue())

    def test_repair_names_the_command_when_no_healthy_pages_are_here(self):
        with self.assertRaisesRegex(SystemExit, rf"python -m src\.bots\.page_capture fetch {BOT}"):
            repair.main([BOT], root=self.code)
        renamed = ["Auction Date" if h == "Sale Date" else h for h in HEAD]
        self.page("20991231T120000Z", html(renamed), home=store.HOME)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(0, repair.main([BOT], root=self.code))
        self.logs.append(out.getvalue())
        self.assertIn("last healthy pages: none saved", out.getvalue())
        self.assertIn(f"then run this again: python -m src.bots.page_capture fetch {BOT}", out.getvalue())

    def test_a_download_that_does_not_match_is_not_saved(self):
        self.week("20261230T120500Z")
        path = f"healthy/{BOT}/20261230T120500Z-1.tar"
        good = self.project.objects[path]
        self.project.objects[path] = good[:-1] + b"x"
        self.assertEqual(1, self.fetch())
        self.assertIn("does not match its sha256", self.logs[-1])
        self.assertFalse((store.HOME / "pages").exists())

        # A stored file that is not a saved page is refused even when its hash matches.
        bad = io.BytesIO()
        with tarfile.open(fileobj=bad, mode="w") as tar:
            for member_name in ("../outside.py", f"bot-{BOT}"):
                info = tarfile.TarInfo(member_name)
                info.size = 1
                tar.addfile(info, io.BytesIO(b"x"))
        self.project.objects[path] = bad.getvalue()
        marker = json.loads(self.project.objects[path[:-4] + ".ok.json"])
        self.project.objects[path[:-4] + ".ok.json"] = json.dumps({**marker, "sha256": hashlib.sha256(bad.getvalue()).hexdigest()}).encode()
        self.assertEqual(1, self.fetch())
        self.assertIn("not a saved page", self.logs[-1])
        self.assertEqual([], [p for p in (store.HOME / "pages").iterdir()])
        self.assertFalse((store.HOME / "outside.py").exists())

        self.project.objects[path] = good
        self.project.objects[path[:-4] + ".ok.json"] = json.dumps(marker).encode()
        self.assertEqual(0, self.fetch(now=datetime(2027, 3, 1, tzinfo=timezone.utc)))
        self.assertTrue(any("days old" in line and "replay --bot repair_sample --capture" in line for line in self.logs))

    def test_fetch_says_when_there_is_nothing_and_is_refused_in_a_public_job(self):
        self.assertEqual(1, self.fetch())
        self.assertIn(f"no healthy pages are stored for {BOT}", self.logs[-1])
        self.project.objects[f"healthy/{BOT}/20261230T120500Z-1.tar"] = b"half uploaded, no marker"
        self.assertEqual(1, self.fetch())
        self.assertEqual(1, self.fetch("unlisted_bot"))
        self.assertIn("not one of the bots", self.logs[-1])
        self.assertEqual(1, pc.fetch({}, BOT, http=self.project, log=self.logs.append))
        calls = len(self.project.calls)
        with mock.patch.dict(os.environ, {"GITHUB_ACTIONS": "true"}), self.assertRaisesRegex(SystemExit, "public"):
            pc.main(["fetch", BOT])
        with self.assertRaisesRegex(SystemExit, "bot name"):
            pc.main(["fetch", "../x"])
        self.assertEqual(calls, len(self.project.calls))
        self.assertFalse((store.HOME / "pages").exists())


if __name__ == "__main__":
    unittest.main()
