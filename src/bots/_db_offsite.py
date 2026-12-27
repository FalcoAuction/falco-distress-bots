"""Weekly database backup: the copy kept outside the Supabase project.

The stored run sits in the project it protects. After a run is stored, the
same files are packed into one tar, encrypted on the runner with a passphrase
from the BACKUP_ARCHIVE_KEY secret, and the workflow uploads the encrypted
file as a GitHub Actions artifact (kept 90 days, the most GitHub allows).

This repository is public, and any signed-in GitHub user can download a
public repository's artifacts. So the passphrase is the only thing between
that file and the rows in it: it must be long and random, and without it no
copy is made at all.

gpg does the encryption (AES-256, with gpg's own tamper check). It is on the
GitHub runner and it ships with Git for Windows, so nothing is installed, and
on the day it matters the file opens with plain `gpg -d` even if this code is
gone. The passphrase goes to gpg on its standard input, never on a command
line, and gpg's own output is never printed.
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
import tarfile
import zipfile
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

from ._db_backup import MANIFEST, MARKERS, STAMP, sha256_file

ARTIFACT = "falco-db-backup-offsite"
KEY_ENV = "BACKUP_ARCHIVE_KEY"
DIR_ENV = "BACKUP_OFFSITE_DIR"
STATE_FILE = "health.json"
MIN_KEY_CHARS = 32
RETENTION_DAYS = 90
NO_KEY = "no off-site copy: key not set"
GITHUB_API = "https://api.github.com"
_SAFE_FILE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
_REPO = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")
_GPG_PLACES = ("C:/Program Files/Git/usr/bin/gpg.exe", "C:/Program Files (x86)/Git/usr/bin/gpg.exe")


class OffsiteError(Exception):
    """The off-site copy could not be made or opened. Safe to log."""


def key_problem(key: Optional[str]) -> Optional[str]:
    """None when the passphrase may be used, else why no copy is made."""
    key = (key or "").strip()
    if not key:
        return NO_KEY
    if len(key) < MIN_KEY_CHARS or "\n" in key or "\r" in key:
        # The encrypted file can be downloaded by strangers; a short passphrase can be guessed offline.
        return f"no off-site copy: the key is shorter than {MIN_KEY_CHARS} characters"
    return None


def archive_name(stamp: str) -> str:
    return f"falco-db-backup-{stamp}.tar.gpg"


def find_gpg() -> Optional[str]:
    found = shutil.which("gpg")
    if found:
        return found
    return next((p for p in _GPG_PLACES if Path(p).is_file()), None)


class Gpg:
    """Passphrase encryption with the gpg program."""

    def __init__(self, program: Optional[str] = None, timeout: int = 1800):
        self.program, self.timeout = program or find_gpg(), timeout

    def _run(self, args: List[str], passphrase: str, made: Path) -> None:
        if not self.program:
            raise OffsiteError("gpg is not installed (it comes with Git for Windows)")
        command = [self.program, "--batch", "--yes", "--quiet", "--no-tty", "--pinentry-mode", "loopback", "--no-symkey-cache", "--passphrase-fd", "0", *args]
        try:
            done = subprocess.run(command, input=(passphrase + "\n").encode("utf-8"), capture_output=True, timeout=self.timeout)
            code: Any = done.returncode
        except (OSError, subprocess.SubprocessError) as e:
            code = type(e).__name__
        if code != 0:
            # gpg can leave a file behind even when it rejects the input.
            made.unlink(missing_ok=True)
            raise OffsiteError(f"gpg stopped ({code})")

    def encrypt(self, source: Path, target: Path, passphrase: str) -> None:
        # Not compressed again: the parts are gzip already.
        self._run(["--symmetric", "--cipher-algo", "AES256", "--s2k-mode", "3", "--s2k-digest-algo", "SHA512", "--s2k-count", "65011712",
                   "--compress-algo", "none", "-o", str(target), str(source)], passphrase, target)

    def decrypt(self, source: Path, target: Path, passphrase: str) -> None:
        """Fails on a wrong passphrase and on a file that was changed."""
        self._run(["-o", str(target), "--decrypt", str(source)], passphrase, target)


# ── Packing and checking ────────────────────────────────────────────────────

def _plain(info: tarfile.TarInfo) -> tarfile.TarInfo:
    info.uid = info.gid = 0
    info.uname = info.gname = ""
    return info


def write_archive(folder: Path, files: List[str], target: Path) -> None:
    with tarfile.open(target, "w") as tar:
        for name in files:
            tar.add(folder / name, arcname=name, filter=_plain)


def extract_archive(source: Path, out: Path) -> List[str]:
    """Unpack a run. Only plain files with plain names are accepted, so a
    crafted archive cannot write outside `out`."""
    names: List[str] = []
    try:
        with tarfile.open(source, "r:") as tar:
            for member in tar:
                if not member.isfile() or not _SAFE_FILE.match(member.name):
                    raise OffsiteError("the archive holds something that is not a plain backup file")
                with tar.extractfile(member) as held, open(out / member.name, "wb") as f:
                    shutil.copyfileobj(held, f, 1024 * 1024)
                names.append(member.name)
    except (tarfile.TarError, OSError):
        raise OffsiteError("the archive could not be read")
    return names


def verify_run(folder: Path) -> Dict[str, Any]:
    """Check a run on disk against its own manifest: every data file's sha256,
    and the manifest's against the COMPLETE marker when there is one.
    {"ok", "stamp", "status", "files", "rows", "bytes", "bad": [names]}."""
    out: Dict[str, Any] = {"ok": False, "stamp": None, "status": None, "files": 0, "rows": 0, "bytes": 0, "bad": []}
    path = folder / MANIFEST
    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
        tables = manifest["tables"]
    except (OSError, ValueError, KeyError, TypeError):
        out["bad"].append(MANIFEST)
        return out
    out["stamp"] = manifest.get("stamp")
    marker_name = next((m for m in sorted(MARKERS) if (folder / m).is_file()), None)
    if marker_name:
        out["status"] = MARKERS[marker_name]
        try:
            marker = json.loads((folder / marker_name).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            marker = {}
        if not isinstance(marker, dict) or sha256_file(path) != marker.get("manifest_sha256"):
            out["bad"].append(MANIFEST)
    for table in tables:
        for part in table.get("parts") or []:
            name = str(part.get("file") or "")
            if not _SAFE_FILE.match(name):
                out["bad"].append("(a file name that is not allowed)")
                continue
            held = folder / name
            if not held.is_file() or sha256_file(held) != part.get("sha256"):
                out["bad"].append(name)
                continue
            out["files"] += 1
            out["rows"] += int(part.get("rows") or 0)
            out["bytes"] += held.stat().st_size
    out["ok"] = not out["bad"]
    return out


def make_copy(folder: Path, files: List[str], stamp: str, key: str, out_dir: Path, cipher: Any = None) -> Dict[str, Any]:
    """Pack and encrypt a run into out_dir, then decrypt it again and compare,
    so a copy that would not open is never reported as made. The plain tar is
    removed either way. Returns {"file", "bytes", "sha256"}."""
    cipher = cipher or Gpg()
    out_dir.mkdir(parents=True, exist_ok=True)
    plain, back, target = out_dir / f"{stamp}.tar", out_dir / f"{stamp}.check.tar", out_dir / archive_name(stamp)
    try:
        write_archive(folder, files, plain)
        cipher.encrypt(plain, target, key.strip())
        cipher.decrypt(target, back, key.strip())
        if sha256_file(back) != sha256_file(plain):
            target.unlink(missing_ok=True)
            raise OffsiteError("the encrypted copy did not decrypt to what went in")
    except OSError as e:
        target.unlink(missing_ok=True)
        raise OffsiteError(f"the copy could not be written ({type(e).__name__})")
    finally:
        plain.unlink(missing_ok=True)
        back.unlink(missing_ok=True)
    return {"file": target.name, "bytes": target.stat().st_size, "sha256": sha256_file(target)}


def open_copy(source: Path, key: str, target: Path, cipher: Any = None, log: Callable[[str], None] = print) -> int:
    """Decrypt an off-site copy (the .tar.gpg, or the .zip GitHub wraps it in)
    into target/<stamp>/ and check every file. Returns the exit code."""
    cipher = cipher or Gpg()
    target.mkdir(parents=True, exist_ok=True)
    work = target / ".incoming"
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir()
    try:
        encrypted = source
        if zipfile.is_zipfile(source):
            with zipfile.ZipFile(source) as z:
                inside = [n for n in z.namelist() if n.endswith(".tar.gpg")]
                if len(inside) != 1:
                    raise OffsiteError("the zip does not hold one encrypted backup")
                encrypted = work / "copy.tar.gpg"
                with z.open(inside[0]) as held, open(encrypted, "wb") as f:
                    shutil.copyfileobj(held, f, 1024 * 1024)
        plain = work / "copy.tar"
        try:
            cipher.decrypt(encrypted, plain, key.strip())
        except OffsiteError as e:
            raise OffsiteError(f"it could not be decrypted: wrong passphrase, or the file was changed ({e})")
        files = work / "files"
        files.mkdir()
        extract_archive(plain, files)
        plain.unlink()
        found = verify_run(files)
        if not found["ok"]:
            log(f"[backup] FAILED: {len(found['bad'])} file(s) do not match their sha256: {', '.join(found['bad'][:20])}")
            return 1
        stamp = str(found["stamp"] or "")
        if not STAMP.match(stamp):
            raise OffsiteError("the manifest does not say which run this is")
        out = target / stamp
        if out.exists():
            raise OffsiteError(f"{out} is already there; move it away or pick another folder")
        files.rename(out)
        log(f"[backup] off-site run {stamp} ({found['status'] or 'no marker'}): {found['files']} data file(s), {found['rows']} rows, "
            f"{found['bytes']} bytes, decrypted, every sha256 matches")
        log(f"[backup] saved to {out}")
        return 0
    except OffsiteError as e:
        log(f"[backup] FAILED: {e}")
        return 1
    finally:
        shutil.rmtree(work, ignore_errors=True)


# ── Getting the copy back from GitHub ───────────────────────────────────────

def _first_line(command: List[str]) -> str:
    try:
        done = subprocess.run(command, capture_output=True, timeout=30)
        return done.stdout.decode("utf-8", "replace").strip().splitlines()[0].strip() if done.returncode == 0 and done.stdout.strip() else ""
    except (OSError, subprocess.SubprocessError):
        return ""


def github_token(env: Dict[str, str], ask: Callable[[List[str]], str] = _first_line) -> str:
    """A GitHub token of the operator's: the environment's, else the gh CLI's.
    Downloading an artifact needs a signed-in user even on a public repo."""
    return (env.get("GH_TOKEN") or env.get("GITHUB_TOKEN") or "").strip() or ask(["gh", "auth", "token"])


def repo_name(env: Dict[str, str], ask: Callable[[List[str]], str] = _first_line) -> str:
    """owner/name of the repository whose workflow made the copies."""
    named = (env.get("FALCO_BACKUP_REPO") or env.get("GITHUB_REPOSITORY") or "").strip()
    if not named:
        found = re.search(r"github\.com[:/]+([^/\s]+/[^/\s]+?)(?:\.git)?/?$", ask(["git", "-C", str(Path(__file__).resolve().parent), "remote", "get-url", "origin"]))
        named = found.group(1) if found else ""
    return named if _REPO.match(named) else ""


def _github(http: Callable[..., Any], token: str, url: str, params: Optional[Dict[str, str]] = None, timeout: int = 60) -> Any:
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28",
               "User-Agent": "db-backup-fetch"}
    try:
        res = http("GET", url, headers=headers, params=params, data=None, timeout=timeout)
    except Exception as e:  # the text of a network error can hold a signed address
        raise OffsiteError(f"GitHub could not be reached ({type(e).__name__})")
    if res.status_code != 200:
        raise OffsiteError(f"GitHub answered HTTP {res.status_code}")
    return res


def newest_artifact(http: Callable[..., Any], repo: str, token: str) -> Dict[str, Any]:
    """The newest off-site copy GitHub still holds."""
    res = _github(http, token, f"{GITHUB_API}/repos/{repo}/actions/artifacts", {"name": ARTIFACT, "per_page": "100"})
    try:
        listed = json.loads((res.content or b"").decode("utf-8")).get("artifacts") or []
    except (ValueError, AttributeError):
        raise OffsiteError("GitHub's list of copies could not be read")
    held = [a for a in listed if isinstance(a, dict) and a.get("name") == ARTIFACT and not a.get("expired") and str(a.get("id") or "").isdigit()]
    if not held:
        raise OffsiteError(f"GitHub holds no off-site copy that has not expired (they are kept {RETENTION_DAYS} days)")
    return max(held, key=lambda a: str(a.get("created_at") or ""))


def fetch_copy(env: Dict[str, str], target: Path, *, file: Optional[Path] = None, http: Any = None, cipher: Any = None,
               ask_key: Optional[Callable[[str], str]] = None, ask: Callable[[List[str]], str] = _first_line,
               log: Callable[[str], None] = print) -> int:
    """Download the newest off-site copy (or take `file`, one downloaded by
    hand), decrypt it and check it. Needs nothing from Supabase."""
    key = (env.get(KEY_ENV) or "").strip()
    if not key and ask_key:
        key = (ask_key("Backup passphrase (BACKUP_ARCHIVE_KEY): ") or "").strip()
    if not key:
        log(f"[backup] {KEY_ENV} is not set, and without the passphrase the copy cannot be opened")
        return 1
    if file is not None:
        if not file.is_file():
            log("[backup] FAILED: that file is not there")
            return 1
        return open_copy(file, key, target, cipher, log)
    repo, token = repo_name(env, ask), github_token(env, ask)
    if not repo or not token:
        log("[backup] FAILED: " + ("the GitHub repository is not known (set FALCO_BACKUP_REPO=owner/name)" if not repo else
                                   "no GitHub sign-in found (run `gh auth login`, or download the artifact in a browser and pass --file)"))
        return 1
    if http is None:
        import requests
        http = requests.request
    target.mkdir(parents=True, exist_ok=True)
    held = target / ".incoming.zip"
    try:
        newest = newest_artifact(http, repo, token)
        log(f"[backup] newest off-site copy: artifact {newest['id']}, made {str(newest.get('created_at') or '?')[:10]}")
        # GitHub answers with a redirect to a signed address; it is followed, never printed.
        res = _github(http, token, f"{GITHUB_API}/repos/{repo}/actions/artifacts/{newest['id']}/zip", timeout=1800)
        held.write_bytes(res.content or b"")
        return open_copy(held, key, target, cipher, log)
    except OffsiteError as e:
        log(f"[backup] FAILED: {e}")
        return 1
    finally:
        held.unlink(missing_ok=True)
