"""Weekly database backup: the encrypted off-site copy.

GitHub and Supabase are faked. gpg is real where it is installed (it is on
the GitHub runner and ships with Git for Windows); FakeCipher stands in for
it where the test is about the job around it. Every row and every key here
is invented.
"""
from __future__ import annotations

import io
import json
import os
import tarfile
import tempfile
import unittest
import zipfile
from pathlib import Path

from src.bots import _db_backup as core
from src.bots import _db_offsite as offsite
from src.bots import db_backup
from tests.test_db_backup import ENV, SECRET, FakeProject, Harness, Response, people

KEY = "invented-passphrase-0123456789-abcdefghij"       # not a real key
STAMP = "2026-12-27T080000Z"


class FakeCipher:
    """Reversible, and fails on the wrong key or a changed file, like gpg."""

    def __init__(self):
        self.fail = False

    @staticmethod
    def _mask(data, key):
        return bytes(b ^ key.encode("utf-8")[i % len(key)] for i, b in enumerate(data))

    def encrypt(self, source, target, passphrase):
        if self.fail:
            raise offsite.OffsiteError("gpg stopped (2)")
        data = Path(source).read_bytes()
        Path(target).write_bytes(b"FAKE" + core.hashlib.sha256(data).digest() + self._mask(data, passphrase))

    def decrypt(self, source, target, passphrase):
        held = Path(source).read_bytes()
        data = self._mask(held[36:], passphrase)
        if held[:4] != b"FAKE" or core.hashlib.sha256(data).digest() != held[4:36]:
            raise offsite.OffsiteError("gpg stopped (2)")
        Path(target).write_bytes(data)


def write_run(folder, rows=5):
    """A stored run on disk: one table, its manifest and its marker."""
    out = core.PartWriter(folder, "t0001_people", part_bytes=120)
    for i in range(rows):
        out.add(json.dumps({"id": i, "note": f"{SECRET} row {i}"}))
    entry = {"name": "people", "columns": [], "key": ["id"], "rows": out.rows, "parts": out.close(), "key_checksum": "0"}
    (folder / core.MANIFEST).write_text(json.dumps({"stamp": STAMP, "tables": [entry]}), encoding="utf-8")
    (folder / "COMPLETE.ok.json").write_text(json.dumps({"manifest_sha256": core.sha256_file(folder / core.MANIFEST)}), encoding="utf-8")
    return sorted(p.name for p in folder.iterdir())


class Folders(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.tmp = Path(self._tmp.name)
        self.run_folder, self.out, self.back = self.tmp / "run", self.tmp / "out", self.tmp / "back"
        self.run_folder.mkdir()
        self.logs = []


class Keys(unittest.TestCase):
    def test_a_missing_or_short_key_makes_no_copy(self):
        self.assertEqual(offsite.key_problem(None), "no off-site copy: key not set")
        self.assertEqual(offsite.key_problem("   "), "no off-site copy: key not set")
        self.assertEqual(offsite.key_problem("short"), "no off-site copy: the key is shorter than 32 characters")
        self.assertIsNone(offsite.key_problem(KEY))


@unittest.skipUnless(offsite.find_gpg(), "needs gpg")
class RealGpg(Folders):
    def make(self):
        files = write_run(self.run_folder)
        return files, offsite.make_copy(self.run_folder, files, STAMP, KEY, self.out)

    def test_a_run_is_encrypted_and_comes_back_whole(self):
        files, made = self.make()
        held = self.out / made["file"]
        self.assertEqual((made["file"], sorted(p.name for p in self.out.iterdir())), (f"falco-db-backup-{STAMP}.tar.gpg", [made["file"]]))
        self.assertEqual((made["bytes"], made["sha256"]), (held.stat().st_size, core.sha256_file(held)))
        blob = held.read_bytes()
        for plain in (b"manifest.json", b"t0001_people", b"COMPLETE", (self.run_folder / files[-1]).read_bytes()[:40]):
            self.assertNotIn(plain, blob)
        # As GitHub hands it back: inside a zip.
        wrapped = self.tmp / "artifact.zip"
        with zipfile.ZipFile(wrapped, "w") as z:
            z.write(held, made["file"])
        for source in (held, wrapped):
            with self.subTest(source=source.name):
                target = self.back / source.name
                self.assertEqual(offsite.open_copy(source, KEY, target, log=self.logs.append), 0, self.logs)
                self.assertEqual(sorted(p.name for p in (target / STAMP).iterdir()), files)
                for name in files:
                    self.assertEqual((target / STAMP / name).read_bytes(), (self.run_folder / name).read_bytes())
                self.assertEqual([p.name for p in target.iterdir()], [STAMP])
        self.assertIn("every sha256 matches", "\n".join(self.logs))
        self.assertNotIn(KEY, "\n".join(self.logs))
        self.assertNotIn(SECRET, "\n".join(self.logs))

    def test_the_wrong_passphrase_and_a_changed_file_are_both_refused(self):
        _files, made = self.make()
        held = self.out / made["file"]
        self.assertEqual(offsite.open_copy(held, "another-invented-passphrase-0123456789", self.back, log=self.logs.append), 1)
        blob = bytearray(held.read_bytes())
        blob[len(blob) // 2] ^= 1
        held.write_bytes(bytes(blob))
        self.assertEqual(offsite.open_copy(held, KEY, self.back, log=self.logs.append), 1)
        self.assertTrue(all("could not be decrypted" in line for line in self.logs), self.logs)
        self.assertEqual(list(self.back.iterdir()), [])

    def test_a_gpg_that_cannot_run_is_an_error_not_a_copy(self):
        (self.tmp / "a").write_bytes(b"x")
        with self.assertRaises(offsite.OffsiteError) as caught:
            offsite.Gpg(program=str(self.tmp / "no-gpg-here")).encrypt(self.tmp / "a", self.tmp / "b", KEY)
        self.assertIn("gpg stopped", str(caught.exception))
        self.assertFalse((self.tmp / "b").exists())


class Archives(Folders):
    def pack(self, files=None):
        files = files or write_run(self.run_folder)
        return files, offsite.make_copy(self.run_folder, files, STAMP, KEY, self.out, FakeCipher())

    def test_a_copy_that_would_not_open_is_not_reported_as_made(self):
        files = write_run(self.run_folder)

        class Lossy(FakeCipher):
            def decrypt(self, source, target, passphrase):
                Path(target).write_bytes(b"not what went in")

        with self.assertRaises(offsite.OffsiteError) as caught:
            offsite.make_copy(self.run_folder, files, STAMP, KEY, self.out, Lossy())
        self.assertIn("did not decrypt", str(caught.exception))
        self.assertEqual(list(self.out.iterdir()), [])      # no plain tar and no bad copy left behind

    def test_a_data_file_that_does_not_match_its_sha256_is_caught_after_decrypting(self):
        files = write_run(self.run_folder)
        part = next(f for f in files if f.endswith(".ndjson.gz"))
        (self.run_folder / part).write_bytes(b"changed after it was hashed")
        _files, made = self.pack(files)
        self.assertEqual(offsite.open_copy(self.out / made["file"], KEY, self.back, FakeCipher(), self.logs.append), 1)
        self.assertIn(f"1 file(s) do not match their sha256: {part}", self.logs[0])
        self.assertEqual(list(self.back.iterdir()), [])

    def test_a_changed_manifest_is_caught_by_the_marker(self):
        files = write_run(self.run_folder)
        (self.run_folder / core.MANIFEST).write_text(json.dumps({"stamp": STAMP, "tables": []}), encoding="utf-8")
        found = offsite.verify_run(self.run_folder)
        self.assertEqual((found["ok"], found["bad"]), (False, [core.MANIFEST]))
        self.assertTrue(files)

    def test_an_archive_cannot_write_outside_its_folder(self):
        for name, kind in (("../escaped", tarfile.REGTYPE), ("sub/file", tarfile.REGTYPE), ("link", tarfile.SYMTYPE)):
            with self.subTest(name=name):
                crafted = self.tmp / "crafted.tar"
                with tarfile.open(crafted, "w") as tar:
                    info = tarfile.TarInfo(name)
                    info.type, info.size, info.linkname = kind, (3 if kind == tarfile.REGTYPE else 0), "manifest.json"
                    tar.addfile(info, io.BytesIO(b"abc") if kind == tarfile.REGTYPE else None)
                target = self.tmp / "target"
                target.mkdir(exist_ok=True)
                with self.assertRaises(offsite.OffsiteError):
                    offsite.extract_archive(crafted, target)
                self.assertEqual(list(target.iterdir()), [])
                self.assertFalse((self.tmp / "escaped").exists())

    def test_an_existing_folder_is_never_overwritten(self):
        _files, made = self.pack()
        (self.back / STAMP).mkdir(parents=True)
        self.assertEqual(offsite.open_copy(self.out / made["file"], KEY, self.back, FakeCipher(), self.logs.append), 1)
        self.assertIn("is already there", self.logs[0])


class FakeGitHub:
    def __init__(self, artifacts, body=b""):
        self.artifacts, self.body, self.calls, self.status = artifacts, body, [], 200

    def __call__(self, method, url, headers=None, params=None, data=None, timeout=None):
        self.calls.append((method, url, dict(params or {}), headers.get("Authorization")))
        if self.status != 200:
            return Response(self.status, {"message": "TOKENVALUE echoed"})
        if url.endswith("/actions/artifacts"):
            return Response(200, {"artifacts": self.artifacts})
        return Response(200, self.body)


class FromGitHub(Folders):
    def setUp(self):
        super().setUp()
        files = write_run(self.run_folder)
        made = offsite.make_copy(self.run_folder, files, STAMP, KEY, self.out, FakeCipher())
        raw = io.BytesIO()
        with zipfile.ZipFile(raw, "w") as z:
            z.write(self.out / made["file"], made["file"])
        self.zip, self.files = raw.getvalue(), files
        self.github = FakeGitHub([
            {"id": 11, "name": offsite.ARTIFACT, "expired": False, "created_at": "2026-12-20T08:20:00Z"},
            {"id": 13, "name": offsite.ARTIFACT, "expired": True, "created_at": "2026-12-29T08:20:00Z"},
            {"id": 12, "name": offsite.ARTIFACT, "expired": False, "created_at": "2026-12-27T08:20:00Z"},
            {"id": 14, "name": "something-else", "expired": False, "created_at": "2026-12-30T08:20:00Z"}], self.zip)
        self.env = {offsite.KEY_ENV: KEY, "GH_TOKEN": "TOKENVALUE", "FALCO_BACKUP_REPO": "owner/repo"}

    def fetch(self, env=None, **more):
        return offsite.fetch_copy(self.env if env is None else env, self.back, http=self.github, cipher=FakeCipher(), ask=lambda command: "",
                                  log=self.logs.append, **more)

    def test_the_newest_copy_that_has_not_expired_is_fetched_decrypted_and_checked(self):
        self.assertEqual(self.fetch(), 0, self.logs)
        self.assertEqual([c[1] for c in self.github.calls], ["https://api.github.com/repos/owner/repo/actions/artifacts",
                                                             "https://api.github.com/repos/owner/repo/actions/artifacts/12/zip"])
        self.assertEqual(self.github.calls[0][2], {"name": offsite.ARTIFACT, "per_page": "100"})
        self.assertEqual({c[3] for c in self.github.calls}, {"Bearer TOKENVALUE"})
        self.assertEqual(sorted(p.name for p in (self.back / STAMP).iterdir()), self.files)
        self.assertEqual([p.name for p in self.back.iterdir()], [STAMP])        # the downloaded zip is gone
        said = "\n".join(self.logs)
        for private in ("TOKENVALUE", KEY, SECRET):
            self.assertNotIn(private, said)
        self.assertIn("5 rows", said)

    def test_what_stops_a_fetch(self):
        self.assertEqual(self.fetch(env={**self.env, offsite.KEY_ENV: ""}), 1)
        self.assertIn("BACKUP_ARCHIVE_KEY is not set", self.logs[-1])
        self.assertEqual(self.fetch(env={**self.env, "GH_TOKEN": ""}), 1)
        self.assertIn("no GitHub sign-in found", self.logs[-1])
        self.assertEqual(self.fetch(env={offsite.KEY_ENV: KEY, "GH_TOKEN": "TOKENVALUE"}), 1)
        self.assertIn("repository is not known", self.logs[-1])
        self.assertEqual(self.github.calls, [])
        self.github.status = 404
        self.assertEqual(self.fetch(), 1)
        self.assertEqual(self.logs[-1], "[backup] FAILED: GitHub answered HTTP 404")
        self.github.status, self.github.artifacts = 200, [a for a in self.github.artifacts if a["expired"]]
        self.assertEqual(self.fetch(), 1)
        self.assertIn("holds no off-site copy that has not expired", self.logs[-1])
        self.assertNotIn("TOKENVALUE", "\n".join(self.logs))

    def test_a_copy_downloaded_by_hand_and_a_typed_passphrase(self):
        held = self.tmp / "by-hand.zip"
        held.write_bytes(self.zip)
        asked = []
        code = self.fetch(env={}, file=held, ask_key=lambda prompt: asked.append(prompt) or KEY)
        self.assertEqual((code, len(asked), self.github.calls), (0, 1, []), self.logs)
        self.assertTrue((self.back / STAMP / core.MANIFEST).is_file())

    def test_the_repository_and_token_come_from_git_and_gh_when_not_in_the_environment(self):
        answers = {"git": "https://github.com/owner/repo.git", "gh": "TOKENVALUE"}
        ask = lambda command: answers[command[0]]
        self.assertEqual(offsite.repo_name({}, ask), "owner/repo")
        self.assertEqual(offsite.repo_name({}, lambda command: "git@github.com:owner/repo.git"), "owner/repo")
        self.assertEqual(offsite.repo_name({}, lambda command: "not a remote"), "")
        self.assertEqual(offsite.github_token({}, ask), "TOKENVALUE")


class PatchingProject(FakeProject):
    """Also answers the update `offsite-confirm` sends."""

    def __init__(self):
        super().__init__()
        self.patches, self.patch_answer = [], None

    def __call__(self, method, url, headers=None, params=None, data=None, timeout=None):
        if method == "PATCH":
            self.patches.append((url[len(ENV["NEXT_PUBLIC_SUPABASE_URL"]):], dict(params or {}), json.loads(data)))
            return self.patch_answer or Response(200, [{"run_id": "x"}])
        return super().__call__(method, url, headers=headers, params=params, data=data, timeout=timeout)


class InTheJob(Harness):
    def setUp(self):
        super().setUp()
        self.project = PatchingProject()
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.dir = Path(self._tmp.name) / "offsite"
        self.output = Path(self._tmp.name) / "github-output"
        self.env = {**ENV, offsite.KEY_ENV: KEY, offsite.DIR_ENV: str(self.dir), "GITHUB_OUTPUT": str(self.output)}
        self.cipher = FakeCipher()
        self.project.add("solid", people(4), primary_key=["id"])

    def backup(self, env=None):
        return db_backup.backup(dict(self.env if env is None else env), http=self.project, runner=self.pg, sleep=self.sleeps.append,
                                log=self.logs.append, clock=lambda: 0.0, options={"page_rows": 3}, cipher=self.cipher,
                                started=__import__("tests.test_db_backup", fromlist=["STARTED"]).STARTED)

    def confirm(self, outcome="success", artifact="987"):
        env = {**ENV, offsite.DIR_ENV: str(self.dir), "OFFSITE_UPLOAD_OUTCOME": outcome, "OFFSITE_ARTIFACT_ID": artifact, "GITHUB_RUN_ID": "555"}
        return db_backup.confirm_offsite(env, http=self.project, sleep=self.sleeps.append, log=self.logs.append)

    def assert_no_key_anywhere(self):
        said = "\n".join(self.logs) + json.dumps(self.project.health) + json.dumps(self.project.patches)
        said += "".join(p.read_text(encoding="utf-8", errors="replace") for p in (self.dir / offsite.STATE_FILE, self.output) if p.is_file())
        self.assertNotIn(KEY, said)
        self.assert_nothing_private_logged()

    def test_a_stored_run_is_encrypted_for_upload_and_the_health_row_says_so(self):
        result = self.backup()
        self.assertEqual((result["status"], result["reason"]), ("ok", None))
        copy = self.project.health[0]["notes"]["offsite"]
        name = f"falco-db-backup-{STAMP}.tar.gpg"
        self.assertEqual((copy["made"], copy["file"], copy["upload"], copy["where"]), (True, name, "not confirmed", "GitHub Actions artifact falco-db-backup-offsite"))
        self.assertEqual(sorted(p.name for p in self.dir.iterdir()), [name, offsite.STATE_FILE])
        self.assertEqual(self.output.read_text(encoding="utf-8"), f"offsite_file={(self.dir / name).as_posix()}\n")
        self.assertEqual((copy["bytes"], copy["sha256"]), ((self.dir / name).stat().st_size, core.sha256_file(self.dir / name)))
        # What was encrypted is exactly what `fetch` would bring back, marker included.
        self.assertEqual(offsite.open_copy(self.dir / name, KEY, Path(self._tmp.name) / "back", self.cipher, self.logs.append), 0, self.logs)
        back = Path(self._tmp.name) / "back" / STAMP
        self.assertEqual(sorted(p.name for p in back.iterdir()), ["COMPLETE.ok.json", "manifest.json", "t0001_solid.part0001.ndjson.gz"])
        for p in back.iterdir():
            self.assertEqual(p.read_bytes(), self.project.objects[f"runs/{STAMP}/{p.name}"])
        self.assertNotIn(SECRET.encode(), (self.dir / name).read_bytes())
        self.assert_no_key_anywhere()

    def test_without_the_key_no_copy_is_made_and_the_run_still_counts(self):
        for env, why in (({**self.env, offsite.KEY_ENV: ""}, "no off-site copy: key not set"),
                         ({**self.env, offsite.KEY_ENV: "too-short"}, "no off-site copy: the key is shorter than 32 characters"),
                         ({k: v for k, v in self.env.items() if k != offsite.DIR_ENV}, "no off-site copy: BACKUP_OFFSITE_DIR is not set, so there is nowhere to hand the file to the workflow")):
            with self.subTest(why=why):
                self.project.health.clear()
                result = self.backup(env)
                self.assertEqual((result["status"], result["reason"]), ("ok", None))
                self.assertEqual(self.project.health[0]["notes"]["offsite"], {"made": False, "why": why})
                self.assertEqual(self.project.health[0]["error_message"], None)
                self.assertFalse(self.dir.exists() or self.output.exists())
                self.assertIn(f"[backup] off-site copy: {why}", self.logs)
        self.assertEqual(self.confirm(), 0)        # nothing to confirm, nothing asked
        self.assertEqual(self.project.patches, [])

    def test_a_copy_that_fails_leaves_the_stored_run_and_says_partial(self):
        self.cipher.fail = True
        result = self.backup()
        self.assertEqual((result["status"], result["reason"]), ("partial", "the off-site copy was not made: gpg stopped (2)"))
        self.assertIn(f"runs/{STAMP}/COMPLETE.ok.json", self.project.objects)
        self.assertEqual(self.project.health[0]["notes"]["offsite"], {"made": False, "why": "no off-site copy: gpg stopped (2)"})
        self.assertFalse(self.output.exists())
        self.assertEqual([p.name for p in self.dir.iterdir()], [])

    def test_a_run_that_was_not_stored_gets_no_copy(self):
        self.pg.spoil = ("solid", lambda rows: rows[:-1])
        result = self.backup()
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["notes"]["offsite"], {"made": False, "why": "no run was stored"})
        self.assertFalse(self.dir.exists())

    def test_the_upload_outcome_is_added_to_the_same_health_row(self):
        self.backup()
        row = self.project.health[0]
        self.assertEqual(self.confirm(), 0, self.logs)
        path, params, body = self.project.patches[0]
        self.assertEqual((path, params), ("/rest/v1/bot_run_health", {"run_id": f"eq.{row['run_id']}", "bot_source": "eq.db_backup"}))
        self.assertEqual((body["status"], body["error_message"]), ("ok", None))
        self.assertEqual((body["notes"]["offsite"]["upload"], body["notes"]["offsite"]["where"], body["notes"]["offsite"]["kept_days"]),
                         ("stored", "GitHub Actions artifact falco-db-backup-offsite #987, workflow run 555", 90))
        self.assertEqual({k: v for k, v in body["notes"].items() if k != "offsite"}, {k: v for k, v in row["notes"].items() if k != "offsite"})
        self.assertEqual(list(self.dir.iterdir()), [])          # the encrypted file and the note are gone from the runner
        self.assert_no_key_anywhere()

    def test_an_upload_that_failed_turns_the_row_partial_and_the_step_red(self):
        self.backup()
        self.assertEqual(self.confirm(outcome="failure", artifact=""), 1)
        body = self.project.patches[0][2]
        self.assertEqual((body["status"], body["error_message"]), ("partial", "the off-site copy was encrypted but not uploaded"))
        self.assertEqual((body["notes"]["offsite"]["upload"], body["notes"]["offsite"]["where"]), ("failed", "nowhere: the upload step did not succeed"))

    def test_an_update_that_does_not_land_is_an_error(self):
        self.backup()
        self.project.patch_answer = Response(200, [])           # no row matched
        self.assertEqual(self.confirm(), 1)
        self.assertTrue(any("the health row was not updated" in line for line in self.logs))


if __name__ == "__main__":
    unittest.main()
