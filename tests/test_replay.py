"""Saving source pages and running two versions of a bot over them. Invented
companies, people and addresses; no network."""
import contextlib
import gzip
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

import requests
from requests.adapters import BaseAdapter

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from src.bots import _base, _page_store as store, replay  # noqa: E402
from src.bots.brock_scott_trustee_bot import BrockScottTrusteeBot  # noqa: E402

ON = {store.ENV: "1", "GITHUB_ACTIONS": ""}
HEAD = "".join(f"<th>{h}</th>" for h in ("County", "Sale Date", "State", "Court SP #", "Case #", "Address", "Opening Bid Amt.", "Book Page"))


def page(*cases):
    rows = "".join(f"<tr><td>{county}</td><td><time datetime='{when}'>x</time></td><td>TN</td><td></td><td>{case}</td>"
                   f"<td>{address}</td><td></td><td></td></tr>" for case, address, county, when in cases)
    return f"<table class='bs-table'><thead><tr>{HEAD}</tr></thead><tbody>{rows}</tbody></table>"


ONE = ("26-90001-FC01", "101 Sample St Testville, Tennessee 37000", "Alpha", "2026-06-02")
TWO = ("26-90002-FC01", "202 Example Ave Testville, Tennessee 37000", "Beta", "2026-06-03")


class Site(BaseAdapter):
    """Stands where the network would be."""

    def __init__(self, answer):
        super().__init__()
        self.answer, self.seen = answer, []

    def send(self, request, **_kwargs):
        self.seen.append(request.url)
        made = self.answer(request)
        if isinstance(made, Exception):
            raise made
        status, body, headers = made
        r = requests.Response()
        r.status_code, r.url, r.request = status, request.url, request
        r.headers.update(headers)
        r.raw = io.BytesIO(body)
        return r

    def close(self):
        pass


def pages_site(request):
    return 200, (page(ONE, TWO) if "/page/" not in request.url else page()).encode(), {
        "Content-Type": "text/html; charset=utf-8", "Set-Cookie": "sid=cookie-value"}


class Local(unittest.TestCase):
    def setUp(self):
        self.temp = Path(tempfile.mkdtemp(prefix="falco-replay-test-"))
        self.addCleanup(shutil.rmtree, self.temp, True)
        for patch in (mock.patch.object(store, "HOME", self.temp / "home"), mock.patch.object(store, "_open", None),
                      mock.patch.dict(os.environ, ON), mock.patch("time.sleep")):
            patch.start()
            self.addCleanup(patch.stop)

    def session(self, answer=pages_site):
        session = _base.make_session()
        self.site = Site(answer)
        session.mount("https://", self.site)
        return session

    def saved(self):
        return [json.loads(gzip.decompress(p.read_bytes())) for c in store.captures() for p in sorted(c.glob("*.gz"))]

    def everything(self):
        return b"".join(gzip.decompress(p.read_bytes()) for c in store.captures() for p in c.glob("*.gz"))


class Recording(Local):
    def test_off_by_default_and_always_off_in_actions(self):
        for env in ({store.ENV: ""}, {store.ENV: "1", "GITHUB_ACTIONS": "true"}):
            with mock.patch.dict(os.environ, env):
                session = self.session()
                self.assertNotIn("send", vars(session))
                session.get("https://source.test/a")
        self.assertFalse((self.temp / "home").exists())

    def test_the_folder_is_ignored_by_git(self):
        self.assertEqual(0, subprocess.run(["git", "-C", str(ROOT), "check-ignore", "-q", "data/page_replay/pages/x"]).returncode)

    def test_saves_the_page_and_no_headers_cookies_or_credentials(self):
        session = self.session()
        session.cookies.set("sid", "cookie-value")
        session.get("https://source.test/a?page=2")
        session.post("https://source.test/form", data={"__VIEWSTATE": "posted-value"})
        session.get("https://source.test/b?api_key=query-value&page=2")
        session.get("https://source.test/c?token=query-value")
        session.get("https://user:url-value@source.test/d")
        session.get("https://source.test/e", headers={"Authorization": "Bearer header-value"})
        session.get("https://source.test/f", headers={"X-Api-Key": "header-value"})
        session.post("https://source.test/login", data={"txtPassword": "form-value"})
        entries = self.saved()
        self.assertEqual(8, len(entries))
        self.assertEqual(6, sum(e.get("skipped") == "credential" for e in entries))
        kept = [e for e in entries if "status" in e]
        self.assertEqual({"https://source.test/a?page=2", "https://source.test/form"}, {e["url"] for e in kept})
        self.assertEqual({"Content-Type": "text/html; charset=utf-8"}, kept[0]["headers"])
        for value in (b"cookie-value", b"query-value", b"url-value", b"header-value", b"form-value", b"posted-value", b"User-Agent", b"Set-Cookie"):
            self.assertNotIn(value, self.everything())

    def test_a_credential_in_a_redirect_is_dropped(self):
        def answer(request):
            if request.url.endswith("/start"):
                return 302, b"", {"Location": "https://files.test/doc?X-Amz-Signature=signed-value"}
            return 200, b"doc", {}
        response = self.session(answer).get("https://source.test/start")
        self.assertEqual(b"doc", response.content)
        self.assertEqual(1, len(self.saved()))          # one request by the bot, one record
        self.assertEqual("https://files.test/doc", self.saved()[0]["final_url"])
        self.assertNotIn(b"signed-value", self.everything())

    def test_size_and_age_limits(self):
        old, fresh = datetime.now(timezone.utc) - timedelta(days=31), datetime.now(timezone.utc) - timedelta(days=2)
        for when in (old, fresh):
            (store.HOME / "pages" / f"{when.strftime(store.STAMP)}-1").mkdir(parents=True)
        mine = store.HOME / "pages" / "my notes"
        mine.mkdir()
        with mock.patch.object(store, "MAX_RESPONSE_BYTES", 10):
            self.session(lambda r: (200, b"x" * 11, {})).get("https://source.test/big")
        self.assertEqual(["too large"], [e.get("skipped") for e in self.saved()])
        self.assertEqual(2, len(store.captures()))
        self.assertTrue(mine.exists())
        with mock.patch.object(store, "MAX_TOTAL_BYTES", 10):
            self.session().get("https://source.test/a")
        self.assertEqual({"too large", "folder full"}, {e.get("skipped") for e in self.saved()})

    def test_the_oldest_captures_go_when_the_folder_is_large(self):
        for day in (3, 2, 1):
            folder = store.HOME / "pages" / f"{(datetime.now(timezone.utc) - timedelta(days=day)).strftime(store.STAMP)}-1"
            folder.mkdir(parents=True)
            (folder / "x").write_bytes(b"x" * 40)
        with mock.patch.object(store, "MAX_TOTAL_BYTES", 100):
            store.start()
        self.assertEqual(2, len(store.captures()))

    def test_a_save_that_fails_never_stops_the_bot_and_streams_are_left_alone(self):
        with mock.patch.object(store.Capture, "save", side_effect=OSError("disk")):
            self.assertEqual(200, self.session().get("https://source.test/a").status_code)
        response = self.session().get("https://source.test/file", stream=True)
        self.assertEqual("streamed", self.saved()[-1]["skipped"])
        self.assertTrue(b"".join(response.iter_content(100)))


class Answering(Local):
    def test_the_same_answers_come_back_in_order_and_anything_else_is_a_gap(self):
        answers = iter([(200, "p\u00e9".encode(), {"Content-Type": "text/html; charset=utf-8"}), (404, b"second", {}), requests.exceptions.ReadTimeout("x")])
        session = self.session(lambda r: next(answers))
        session.get("https://source.test/a", params={"p": 1})
        session.get("https://source.test/a", params={"p": 1})
        with self.assertRaises(requests.exceptions.ReadTimeout):
            session.get("https://source.test/a", params={"p": 1})
        saved = store.Saved(store.captures()[0])
        plain = requests.Session()
        plain.send = saved.send
        first = plain.get("https://source.test/a?p=1")
        self.assertEqual(("p\u00e9", 200, "https://source.test/a?p=1"), (first.text, first.status_code, first.url))
        self.assertEqual(404, plain.get("https://source.test/a?p=1").status_code)
        for ask in (lambda: plain.get("https://source.test/a?p=1"),                # failed when it was recorded: an answer
                    lambda: plain.get("https://source.test/a?p=1"),                # one more than was saved
                    lambda: plain.get("https://source.test/a?p=2"), lambda: plain.post("https://source.test/a?p=1", data="q"),
                    lambda: plain.get("https://source.test/a?token=t")):
            with self.assertRaises(requests.exceptions.ConnectionError):
                ask()
        self.assertEqual(["asked again more times than was saved", "no saved response", "no saved response", "carried a credential, never saved"],
                         [g["why"] for g in saved.gaps])
        self.assertNotIn("token=t", json.dumps(saved.gaps))


class Comparing(Local):
    """Whole command, with the real Brock & Scott bot and a changed copy of the code."""

    def setUp(self):
        super().setUp()
        bot = BrockScottTrusteeBot()
        bot.session.mount("https://", Site(pages_site))
        self.assertEqual(2, len(bot.scrape()))
        self.capture = store.captures()[0]
        self.assertTrue((self.capture / "bot-brock_scott_trustee").exists())

    def other_code(self, *edits, bot="src/bots/brock_scott_trustee_bot.py", extra=""):
        folder = self.temp / "other"
        shutil.copytree(ROOT / "src", folder / "src", ignore=shutil.ignore_patterns("__pycache__"))
        path = folder / bot
        text = path.read_text(encoding="utf-8")
        for a, b in edits:
            self.assertIn(a, text)
            text = text.replace(a, b)
        path.write_text(text + extra, encoding="utf-8")
        return folder

    def compare(self, base, *more):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = replay.main(["--bot", "brock_scott_trustee", "--base", str(base), *more])
        results = sorted((store.HOME / "results").iterdir())[-1]
        for private in ("Sample St", "Example Ave", "26-9000"):
            self.assertNotIn(private, out.getvalue())
        return code, out.getvalue(), results

    def test_same_code_same_leads_and_the_temporary_checkout_is_removed(self):
        before = replay.git("worktree", "list")
        made = []
        real = tempfile.mkdtemp
        with mock.patch.object(replay.tempfile, "mkdtemp", side_effect=lambda **k: made.append(real(**k)) or made[-1]):
            code, text, _ = self.compare("HEAD")
        self.assertEqual(0, code, text)
        self.assertIn("added 0, removed 0, changed 0, same 2", text)
        self.assertEqual(before, replay.git("worktree", "list"))
        self.assertFalse(Path(made[0]).exists())

    def test_added_removed_and_changed_leads(self):
        base = self.other_code(('if not address:', 'if not address or "Sample" in address:'), ('county=county or None', 'county=county.upper()'))
        code, text, results = self.compare(base)
        self.assertEqual(1, code, text)
        self.assertIn("added 1, removed 0, changed 1, same 0", text)
        self.assertIn("fields changed: county (1)", text)
        self.assertIn("  added " + _base.BotBase.make_lead_key("brock_scott", ONE[0]), text)
        diff = json.loads((results / "diff.json").read_text(encoding="utf-8"))
        self.assertEqual([["BETA", "Beta"]], [c["county"] for c in diff["changed"].values()])
        self.assertTrue(base.exists())

    def test_a_page_that_was_not_saved_is_a_gap_not_an_empty_page(self):
        base = self.other_code(('BS_INDEX if page == 1 else', 'BS_INDEX + "all/" if page == 1 else'))
        code, text, _ = self.compare(base)
        self.assertEqual(2, code, text)
        self.assertIn("NOT A COMPLETE COMPARISON", text)
        self.assertIn("Old code asked for 1 pages that were not saved", text)

    def test_code_that_fails_is_unknown_not_zero(self):
        code, text, _ = self.compare(self.other_code(("leads: List[LeadPayload] = []\n        listings", "raise ValueError('x')\n        listings")))
        self.assertEqual(2, code)
        self.assertIn("Old code failed (ValueError). Its leads are unknown, not zero.", text)

    def test_network_database_programs_env_files_and_writes_are_blocked(self):
        tries = '''
def _tries(self):
    import asyncio, os, socket, sqlite3, subprocess, urllib.request
    import _socket
    from pathlib import Path
    from src.bots import _base
    from src.storage import supabase_store
    from supabase import create_client
    root = Path(os.getcwd())
    kept = [k for k in os.environ if "SUPABASE" in k or "KEY" in k or "TOKEN" in k]
    for n, act in enumerate([
        lambda: urllib.request.urlopen("http://127.0.0.1:9/", timeout=1),
        lambda: _socket.socket(_socket.AF_INET, _socket.SOCK_STREAM),
        lambda: socket.create_connection(("127.0.0.1", 9), 1),
        lambda: asyncio.new_event_loop(),
        lambda: subprocess.run(["git", "--version"]),
        lambda: os.system("echo x"),
        lambda: create_client("https://db.test", "k"),
        lambda: _base.create_client("https://db.test", "k"),
        lambda: self.run(),
        lambda: self._write_staging([]),
        lambda: self._report_health(status="ok"),
        lambda: (root / "made.txt").write_text("x"),
        lambda: os.mkdir(root / "made"),
        lambda: sqlite3.connect(str(root / "made.db")),
        lambda: os.remove(root / "keep.txt"),
        lambda: (root / ".env").read_text(),
    ]):
        try:
            act()
        except BaseException:
            continue
        raise SystemExit(f"act {n} was not blocked")
    if kept or _base._supabase() is not None or os.environ["FALCO_OUTREACH_ENABLED"] != "0":
        raise SystemExit("credentials or database reachable")
    return _scrape(self)


_scrape = BrockScottTrusteeBot.scrape
BrockScottTrusteeBot.scrape = _tries
'''
        base = self.other_code(extra=tries)
        (base / "keep.txt").write_text("x")
        (base / ".env").write_text("SUPABASE_SERVICE_ROLE_KEY=invented\nNEXT_PUBLIC_SUPABASE_URL=https://db.test\n")
        with mock.patch.dict(os.environ, {"SUPABASE_SERVICE_ROLE_KEY": "invented", "NEXT_PUBLIC_SUPABASE_URL": "https://db.test"}):
            code, text, results = self.compare(base)
        log = (results / "old" / "output.txt").read_text(encoding="utf-8")
        old = json.loads((results / "old" / "result.json").read_text(encoding="utf-8"))
        self.assertEqual("", old["error"], log)
        self.assertEqual(2, len(old["leads"]), log)
        self.assertEqual({"network", "starting a program", "a staging or health write", "writing a file", "changing a file",
                          "reading a .env file"}, set(old["refused"]))
        self.assertEqual(1, old["database"])
        self.assertEqual(2, code, "a version that tried to act is not a clean comparison")
        self.assertIn("Old code tried something replay blocks", text)
        self.assertEqual({"src", "keep.txt", ".env"}, {p.name for p in base.iterdir()})

    def test_now_is_the_moment_the_pages_were_saved(self):
        base = self.other_code(("notes_parts = [", "from datetime import date\n        assert isinstance(datetime(2026, 1, 1).date(), date) and isinstance(date.today(), date)\n        notes_parts = [datetime.utcnow().isoformat(),"))
        old = self.capture.with_name("20260110T120000Z-7")
        self.capture.rename(old)
        code, text, results = self.compare(base)
        self.assertEqual(1, code, text)
        self.assertIn("pages saved 2026-01-10 12:00 UTC", text)
        self.assertIn('"2026-01-10T12:00:00 ', (results / "diff.json").read_text(encoding="utf-8"))

    def test_refuses_public_jobs_secrets_stopped_sources_and_missing_pages(self):
        with mock.patch.dict(os.environ, {"GITHUB_ACTIONS": "true"}), self.assertRaisesRegex(SystemExit, "public"):
            replay.main(["--bot", "brock_scott_trustee", "--capture"])
        for setting in ("SUPABASE_SERVICE_ROLE_KEY=x", "FALCO_OUTREACH_ENABLED=1", "FALCO_PAID_DATA_ENABLED=1", "PATH;=x"):
            with self.assertRaisesRegex(SystemExit, "--set"):
                replay.main(["--bot", "brock_scott_trustee", "--base", "HEAD", "--set", setting])
        with self.assertRaisesRegex(SystemExit, "stopped source"):
            replay.main(["--bot", "nashville_ledger", "--capture"])
        with self.assertRaisesRegex(SystemExit, "no saved pages"):
            replay.main(["--bot", "rubin_lublin_trustee", "--base", "HEAD"])
        for base in ("--upload-pack=x", "no-such-ref"):
            with self.assertRaisesRegex(SystemExit, "neither"):
                replay.main(["--bot", "brock_scott_trustee", f"--base={base}"])


class Wording(unittest.TestCase):
    def test_ids_built_from_a_parcel_or_address_are_hashed(self):
        self.assertEqual("a" * 40, replay.shown_id("a" * 40))
        self.assertRegex(replay.shown_id("county|012 034.00"), r"^sha1:[0-9a-f]{40}$")

    def test_repeats_of_one_key_are_compared(self):
        row = {"pipeline_lead_key": "k", "raw_payload": {"a": 1}}
        self.assertEqual({"k": {"(times listed)": [1, 2]}}, replay.compare([row], [row, row])["changed"])
        self.assertEqual({"k": {"raw_payload.a": [1, 2]}}, replay.compare([row], [{**row, "raw_payload": {"a": 2}}])["changed"])


if __name__ == "__main__":
    unittest.main()
