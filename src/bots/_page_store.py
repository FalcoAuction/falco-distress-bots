"""Saved copies of the pages a bot read, so old and new code can be run over
the same input (see replay.py).

Recording is off unless FALCO_RECORD_PAGES=1, and always off in a GitHub
Actions job: this repo is public and its artifacts can be downloaded, while
the pages name people and addresses. Files go to data/page_replay/, which git
ignores.

What is kept per request: method, URL, a hash of the posted form, and the
response's status, body and a few plain headers. Request headers and cookies
are never written. A request that carried a credential (an auth or key
header, a key or token in the URL, a password field) is not kept at all, only
the fact that it was made.

One exception to "off in a job": the weekly healthy capture (page_capture.py)
names a few bots and a folder outside the checkout for a single run. Their
pages are saved there, one folder a bot, moved to a private storage bucket by
the same job and removed. Nothing is saved for any other bot in that run.

No imports from the rest of the package: replay loads this file by path while
an older version of the package is running.
"""

from __future__ import annotations

import base64
import gzip
import hashlib
import json
import logging
import os
import re
import shutil
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.parse import parse_qsl, urlsplit

import requests

ENV = "FALCO_RECORD_PAGES"
CHECKOUT = Path(__file__).resolve().parents[2]
HOME = CHECKOUT / "data" / "page_replay"
MAX_RESPONSE_BYTES = 25 * 1024 * 1024
MAX_TOTAL_BYTES = 500 * 1024 * 1024
MAX_AGE_DAYS = 30
CAPTURE_BOTS_ENV = "FALCO_PAGE_CAPTURE_BOTS"     # comma list, set by page_capture.py
CAPTURE_DIR_ENV = "FALCO_PAGE_CAPTURE_DIR"
CAPTURE_BOT_BYTES = 5 * 1024 * 1024              # one bot's weekly capture; past it the capture is not kept

STAMP = "%Y%m%dT%H%M%SZ"
CAPTURE_NAME = re.compile(r"^(\d{8}T\d{6}Z)-\d+$")
KEEP_HEADERS = ("Content-Type", "Content-Disposition", "Last-Modified", "ETag")
SECRET_NAME = re.compile(
    r"(^|[-_.])(key|token|secret|sig|signature|auth|authorization|password|passwd|pwd|credential)s?($|[-_.])"
    r"|api-?key|access-?key|(access|auth|id|csrf|refresh)token|password|x-amz-", re.I)

log = logging.getLogger("bot.page_store")
_busy = threading.local()
_open: Optional["Capture"] = None
_weekly: Dict[tuple, "Capture"] = {}


def capture_bots() -> frozenset:
    """Bots whose pages this run saves for the weekly healthy capture. Empty
    unless both variables are set and the folder is outside this checkout:
    a job may cache or upload paths under the checkout, never its temp folder."""
    folder = os.environ.get(CAPTURE_DIR_ENV) or ""
    if not folder or CHECKOUT in (Path(folder).resolve(), *Path(folder).resolve().parents):
        return frozenset()
    return frozenset(n for n in (os.environ.get(CAPTURE_BOTS_ENV) or "").split(",") if re.fullmatch(r"[a-z0-9_]+", n))


def enabled() -> bool:
    return bool(capture_bots()) or (os.environ.get(ENV) == "1" and os.environ.get("GITHUB_ACTIONS") != "true")


def request_key(method: str, url: str, body: Any, follow: bool) -> str:
    """Name of a saved request. Anything that could change the answer is in it,
    so a request the old code never made is a gap, not someone else's page."""
    if isinstance(body, str):
        body = body.encode("utf-8")
    posted = hashlib.sha256(body).hexdigest() if isinstance(body, bytes) and body else "" if not body else "stream"
    return hashlib.sha256("\n".join([method.upper(), url, posted, "follow" if follow else "stay"]).encode()).hexdigest()


def has_credential(url: str, headers: Any = None, body: Any = None) -> bool:
    parts = urlsplit(url)
    if parts.username or parts.password:
        return True
    if any(SECRET_NAME.search(name) for name, _ in parse_qsl(parts.query, keep_blank_values=True)):
        return True
    if any(SECRET_NAME.search(name) for name in (headers or {})):
        return True
    if isinstance(body, bytes):
        body = body.decode("utf-8", "ignore")
    if not isinstance(body, str) or not body:
        return False
    # Form fields, or the property names of a JSON body.
    names = [n for n, _ in parse_qsl(body, keep_blank_values=True)] if "=" in body[:4000] else []
    return any(re.search(r"passw|pwd|secret|api_?key|access_?token", n, re.I) for n in names + re.findall(r'"([^"]{1,60})"\s*:', body))


class Capture:
    """One run's saved pages: a folder of small gzip files."""

    def __init__(self, folder: Path, used: int, limit: Optional[int] = None):
        self.folder, self.used, self.limit = folder, used, limit
        self.count: Dict[str, int] = {}
        self.lock = threading.Lock()

    def save(self, request: Any, follow: bool, bot: str, response: Any = None, error: str = "", skipped: str = "") -> None:
        url, body = request.url or "", request.body
        entry: Dict[str, Any] = {"method": request.method}
        if not skipped and has_credential(url, request.headers, body):
            skipped = "credential"
        if not skipped and body and not isinstance(body, (str, bytes)):
            skipped = "streamed upload"
        content = b""
        if not skipped and response is not None:
            content = response.content or b""
            if len(content) > MAX_RESPONSE_BYTES:
                skipped = "too large"
        if skipped == "credential":
            key, url = "", url.split("?")[0].rsplit("@", 1)[-1]
        else:
            key = request_key(request.method, url, body, follow)
        entry["url"] = url
        if skipped:
            entry["skipped"] = skipped
        elif error:
            entry["error"] = error
        else:
            final = response.url or url
            entry.update(status=response.status_code, final_url=final.split("?")[0] if has_credential(final) else final,
                         headers={k: response.headers[k] for k in KEEP_HEADERS if k in response.headers},
                         content=base64.b64encode(content).decode("ascii"))
        data = gzip.compress(json.dumps(entry).encode("utf-8"), 6)
        with self.lock:
            if not entry.get("skipped") and self.used + len(data) > (self.limit or MAX_TOTAL_BYTES):
                entry = {"method": request.method, "url": url, "skipped": "folder full"}
                data = gzip.compress(json.dumps(entry).encode("utf-8"))
            # The same request again in one run (a form step, a retry) keeps its place in line.
            n = self.count.get(key, 0)
            self.count[key] = n + 1
            (self.folder / f"{key or 'credential'}-{n:04d}.json.gz").write_bytes(data)
            if bot and re.fullmatch(r"\w+", bot):
                (self.folder / f"bot-{bot}").touch()
            self.used += len(data)


def captures(home: Optional[Path] = None) -> List[Path]:
    """Capture folders, oldest first. Only names this module makes."""
    folder = (home or HOME) / "pages"
    return sorted(p for p in folder.iterdir() if p.is_dir() and CAPTURE_NAME.match(p.name)) if folder.is_dir() else []


def captured_at(folder: Path) -> datetime:
    match = CAPTURE_NAME.match(folder.name)
    if not match:
        raise ValueError(f"not a capture folder: {folder.name}")
    return datetime.strptime(match[1], STAMP).replace(tzinfo=timezone.utc)


def _size(folder: Path) -> int:
    return sum(p.stat().st_size for p in folder.iterdir() if p.is_file())


def start(now: Optional[datetime] = None) -> Capture:
    """A new capture folder, after removing captures that are too old and then
    the oldest ones until half the size limit is free for this run."""
    now = now or datetime.now(timezone.utc)
    kept = []
    for folder in captures():
        if now - captured_at(folder) > timedelta(days=MAX_AGE_DAYS):
            shutil.rmtree(folder, ignore_errors=True)
        else:
            kept.append((folder, _size(folder)))
    while kept and sum(size for _, size in kept) > MAX_TOTAL_BYTES // 2:
        shutil.rmtree(kept.pop(0)[0], ignore_errors=True)
    folder = HOME / "pages" / f"{now.strftime(STAMP)}-{os.getpid()}"
    folder.mkdir(parents=True, exist_ok=True)
    return Capture(folder, sum(size for _, size in kept))


def weekly_capture(bot: str) -> Capture:
    """This run's folder for one bot of the weekly healthy capture."""
    key = (os.environ[CAPTURE_DIR_ENV], bot)
    if key not in _weekly:
        folder = Path(key[0]) / bot / f"{datetime.now(timezone.utc).strftime(STAMP)}-{os.getpid()}"
        folder.mkdir(parents=True, exist_ok=True)
        _weekly[key] = Capture(folder, 0, CAPTURE_BOT_BYTES)
    return _weekly[key]


def recorded(session: Any) -> Any:
    """`session`, saving what it reads when recording is on. The session is
    returned untouched otherwise. A page that cannot be saved never stops a bot."""
    if not enabled():
        return session
    inner = session.send

    def send(request, **kwargs):
        if getattr(_busy, "on", False):
            return inner(request, **kwargs)       # a redirect inside a request already being saved
        global _open
        follow = kwargs.get("allow_redirects", True)
        bot = getattr(session, "falco_bot", "")
        weekly = capture_bots()
        if weekly and bot not in weekly:
            return inner(request, **kwargs)       # the weekly capture names its bots; this is not one
        result: Dict[str, Any] = {}
        _busy.on = True
        try:
            response = inner(request, **kwargs)
            result = {"skipped": "streamed"} if kwargs.get("stream") else {"response": response}
            return response
        except requests.exceptions.RequestException as exc:
            result = {"error": type(exc).__name__}
            raise
        finally:
            _busy.on = False
            if result:
                try:
                    if weekly:
                        weekly_capture(bot).save(request, follow, bot, **result)
                    else:
                        _open = _open or start()
                        _open.save(request, follow, bot, **result)
                except (OSError, ValueError, TypeError) as exc:
                    log.warning("page not saved (%s)", type(exc).__name__)

    session.send = send
    return session


class Saved:
    """Answers requests from one capture. Every request it cannot answer is
    listed in `gaps`; the caller decides what a gap means, never this class."""

    def __init__(self, folder: Path):
        self.folder = folder
        self.used: Dict[str, int] = {}
        self.gaps: List[Dict[str, str]] = []
        self.answered = 0

    def _gap(self, request: Any, why: str) -> None:
        url = request.url or ""
        self.gaps.append({"method": request.method, "url": url.split("?")[0] if has_credential(url) else url, "why": why})
        raise requests.exceptions.ConnectionError(f"replay: {why}")

    def send(self, request: Any, **kwargs: Any) -> requests.Response:
        if has_credential(request.url or "", request.headers, request.body):
            self._gap(request, "carried a credential, never saved")
        key = request_key(request.method, request.url or "", request.body, kwargs.get("allow_redirects", True))
        n = self.used.get(key, 0)
        path = self.folder / f"{key}-{n:04d}.json.gz"
        if not path.is_file():
            self._gap(request, "asked again more times than was saved" if n else "no saved response")
        entry = json.loads(gzip.decompress(path.read_bytes()))
        self.used[key] = n + 1
        if entry.get("skipped"):
            self._gap(request, f"not saved: {entry['skipped']}")
        self.answered += 1
        if entry.get("error"):
            # The live run failed here too, so this is the real answer.
            raise requests.exceptions.ConnectionError(f"replay: the request failed when it was recorded ({entry['error']})")
        response = requests.Response()
        response.status_code = entry["status"]
        response.url = entry["final_url"]
        response.headers.update(entry["headers"])
        response.encoding = requests.utils.get_encoding_from_headers(response.headers)
        response._content = base64.b64decode(entry["content"])
        response._content_consumed = True
        response.request = request
        return response
