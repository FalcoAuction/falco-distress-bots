"""Keep a recent healthy saved page for the sources the business depends on.

    python -m src.bots.page_capture plan         # daily job, before the scrapers
    python -m src.bots.page_capture store        # daily job, after the scrapers
    python -m src.bots.page_capture fetch BOT    # your own machine, before repair

The repair kit (repair.py) compares the newest saved pages of a broken bot
with the last ones its parser still read. This keeps that second set.

No request is added to any source. On one run a week `plan` asks the daily
job to save the responses the bots in BOTS receive anyway (_page_store.py).
After the scrapers, `store` keeps a bot's pages only when that same run read
the source well, replays them offline to prove the parser reads them from the
saved copy alone, and puts them in the private page-captures storage bucket:
the newest two per bot, under a total size line. Everything left on the
runner is removed. `fetch` copies the newest healthy pages of one bot into
data/page_replay/, where repair looks.

Pages name people. This repo and its job logs are public, so the pages go
only to the private bucket (checked private before every upload), never to an
artifact, a cache or a commit, and nothing here prints or records more than
bot names, counts and sizes.

Nothing here edits a bot, opens an issue or contacts anyone. Each command
ends clean, saying why, when the switch is off, it is not the day, or the
credentials or the bucket are not there.
"""

from __future__ import annotations

import argparse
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
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from . import _db_backup as core
from . import _page_store as store
from ._public_job import public_job

SOURCE = "page_capture"
BUCKET = "page-captures"
PREFIX = "healthy"
SWITCH = "FALCO_PAGE_CAPTURE"            # "1" in daily.yml; anything else turns the whole thing off
WEEKDAY = 2                              # Wednesday (UTC). Papers have published, and Tuesday's court entries are in the feeds
BEFORE_HOUR_UTC = 18                     # the 12:00 UTC run only, not the afternoon refresh
KEEP = 2                                 # healthy captures kept per bot
BUCKET_LIMIT_BYTES = 150 * 1024 * 1024   # storage is 1 GB on the Free plan and the weekly backup uses about 250 MB
MAX_CAPTURE_BYTES = store.CAPTURE_BOT_BYTES + 512 * 1024    # one packed capture: 13 bots x 2 kept + 1 arriving stays under the line
SUMMARY_PATH = Path("out/reports/new_bots_summary.json")

# A run counts as healthy for this purpose when the bot ended "ok" or
# "all_dupes" having read at least its floor. all_dupes is kept: its parser
# read rows, and every one matched a row already staged, so the fields that
# make the key were read the way they were before. zero_yield, frozen_source
# (the same rows for days: possibly a stale page), below_threshold and every
# failure are not kept.
HEALTHY_STATUSES = ("ok", "all_dupes")

# (bot, floor). Foreclosure notice papers and trustee sale lists first, then
# the register and court sources, then codes. The floor is the bot's own
# expected_min_yield (at least 1); a test keeps the two in step. Left out on
# purpose: memphis_trustee_calendar (no scrape(), so replay cannot run it),
# mtn_lis_pendens_rod (a login and a browser; a request with a credential is
# never saved), tn_public_notice, tn_lis_pendens, knoxville_poh, hud_reo and
# shelby_receiver_roster (stopped sources), hamilton_tax_delinquent (weekly
# job, one 60k-row file) and johnson_city_bdsr (monthly PDF packets).
BOTS: Tuple[Tuple[str, int], ...] = (
    ("memphis_daily_news", 5),
    ("hamilton_county_herald", 3),
    ("main_street_media", 1),
    ("brock_scott_trustee", 5),
    ("mackie_wolf_trustee", 10),
    ("rubin_lublin_trustee", 1),
    ("shelby_substitute_trustee", 1),
    ("court_notices", 1),
    ("bankruptcy_events", 1),
    ("court_rss", 1),
    ("nashville_codes", 100),
    ("memphis_codes", 1),
    ("chattanooga_codes", 50),
)

# Why a bot's pages were not kept. Codes only: they go in the health row.
WHY = {
    "not_run": "the bot did not run",
    "not_healthy": "the run did not end ok",
    "under_floor": "the run read fewer rows than the bot's floor",
    "nothing_recorded": "no response was saved (the bot reads outside its session)",
    "over_size_cap": "the pages are larger than one capture may be",
    "incomplete": "a response could not be saved (a credential, a stream or a very large file)",
    "not_replayable": "the parser does not read the saved pages offline",
    "already_stored_today": "a capture from today is already stored",
    "no_room": "the bucket is at its size line",
    "upload_failed": "the upload failed",
    "not_stored": "storage was not reached",
}

_FILE = re.compile(r"^(?:[0-9a-f]{64}|credential)-\d{4}\.json\.gz$")
_BOT = re.compile(r"^[a-z0-9_]+$")
Log = Callable[[str], None]


def _rest(env: Dict[str, str], http: Any, sleep: Callable[[float], None], log: Log) -> Optional[core.Rest]:
    url = (env.get("NEXT_PUBLIC_SUPABASE_URL") or env.get("SUPABASE_URL") or "").strip()
    key = (env.get("SUPABASE_SERVICE_ROLE_KEY") or "").strip()
    return core.Rest(url, key, http=http, sleep=sleep, log=log) if url and key else None


# ── Before the scrapers: is this the run that records? ──────────────────────


def plan(env: Dict[str, str], now: Optional[datetime] = None, *, http: Any = None,
         sleep: Callable[[float], None] = time.sleep, log: Log = print) -> Dict[str, str]:
    """The settings that switch recording on for this run, or {} with the
    reason logged. The bucket is checked first so pages are never saved on a
    runner that has nowhere private to put them."""
    now = now or datetime.now(timezone.utc)
    if env.get(SWITCH) != "1":
        log(f"[page-capture] off ({SWITCH} is not 1); nothing is recorded")
        return {}
    if now.weekday() != WEEKDAY or now.hour >= BEFORE_HOUR_UTC:
        log("[page-capture] not the weekly capture run (Wednesday's first run only); nothing is recorded")
        return {}
    rest = _rest(env, http, sleep, log)
    if rest is None:
        log("[page-capture] NEXT_PUBLIC_SUPABASE_URL or SUPABASE_SERVICE_ROLE_KEY is not set; nothing is recorded")
        return {}
    try:
        core.ensure_private_bucket(rest, BUCKET)
    except core.BackupError as e:
        log(f"[page-capture] {e}; nothing is recorded")
        return {}
    folder = tempfile.mkdtemp(prefix="falco-page-capture-", dir=env.get("RUNNER_TEMP") or None)
    log(f"[page-capture] recording this run's own responses for {len(BOTS)} bots; no extra request is made")
    return {store.CAPTURE_BOTS_ENV: ",".join(name for name, _ in BOTS), store.CAPTURE_DIR_ENV: folder}


# ── After the scrapers: which captures are healthy ──────────────────────────


def inspect(capture: Path) -> Dict[str, Any]:
    """Counts of what one capture holds. Never what a page says."""
    responses, skipped = 0, {}
    for path in sorted(capture.glob("*.json.gz")):
        try:
            entry = json.loads(gzip.decompress(path.read_bytes()))
        except (OSError, ValueError, EOFError):
            skipped["unreadable"] = skipped.get("unreadable", 0) + 1     # a bot stopped mid-write
            continue
        if entry.get("skipped"):
            skipped[entry["skipped"]] = skipped.get(entry["skipped"], 0) + 1
        else:
            responses += 1
    return {"responses": responses, "skipped": skipped}


def judge(floor: int, ran: Optional[Dict[str, Any]], held: Optional[Dict[str, Any]]) -> str:
    """Why this bot's pages are not kept, or "" when the run was healthy and
    the capture is whole. `ran` is the bot's entry in the runner's summary of
    this same run; `held` is inspect() of its capture."""
    if not ran:
        return "not_run"
    if ran.get("status") not in HEALTHY_STATUSES:
        return "not_healthy"
    if int(ran.get("fetched") or 0) < max(1, floor):
        return "under_floor"
    if not held or not (held["responses"] or held["skipped"]):
        return "nothing_recorded"
    if held["skipped"].get("folder full"):
        return "over_size_cap"
    if held["skipped"] or not held["responses"]:
        return "incomplete"
    return ""


def replays(bot: str, capture: Path, out: Path, root: Optional[Path] = None) -> int:
    """Rows the bot's parser reads from the saved pages alone, offline, with no
    credentials (replay.py); 0 when it stops, asks for a page that was not
    saved or tries something replay blocks. What the parser prints goes to a
    file under `out`, which the caller removes."""
    from . import repair
    got = repair.parse(bot, capture, out, root or repair.REPO)
    return got["rows"] if repair.reads_well(got) else 0


def pack(capture: Path, target: Path) -> None:
    """One file per capture, so storing and fetching it is one request. The
    pages are gzip already, so the tar is not compressed again."""
    with tarfile.open(target, "w") as tar:
        for path in sorted(p for p in capture.iterdir() if p.is_file()):
            tar.add(path, arcname=path.name, recursive=False)


# ── The bucket ──────────────────────────────────────────────────────────────


@dataclass
class Held:
    bot: str
    name: str            # the capture folder's name: when it was saved
    bytes: int
    marked: bool         # the marker is written last, so a marked capture is whole


def list_held(rest: core.Rest) -> Tuple[List[Held], int]:
    """Every capture in the bucket and the bytes of anything else found there
    (which this code never deletes)."""
    other = sum(core._size(e) for e in core._list(rest, "", BUCKET) if e.get("id"))
    held: List[Held] = []
    for entry in core._list(rest, f"{PREFIX}/", BUCKET):
        bot = str(entry.get("name") or "")
        if entry.get("id") or not _BOT.match(bot):
            other += core._size(entry)
            continue
        files = {str(f.get("name")): core._size(f) for f in core._list(rest, f"{PREFIX}/{bot}/", BUCKET)}
        for name, size in files.items():
            stem = name[:-4] if name.endswith(".tar") else ""
            if stem and store.CAPTURE_NAME.match(stem):
                held.append(Held(bot, stem, size + files.get(f"{stem}.ok.json", 0), f"{stem}.ok.json" in files))
            elif not (name.endswith(".ok.json") and f"{name[:-8]}.tar" in files):
                other += size
    return sorted(held, key=lambda h: (h.bot, h.name)), other


def leaving(of_bot: List[Held], keep: int = KEEP) -> List[str]:
    """Captures of one bot to remove: all but the newest `keep` whole ones.
    A half-uploaded one goes only when it is older than the newest whole one."""
    whole = sorted((h.name for h in of_bot if h.marked), reverse=True)
    if not whole:
        return []
    return sorted(h.name for h in of_bot if h.name not in whole[:keep] and (h.marked or h.name < whole[0]))


def room(held: List[Held], other: int, new: Held, limit: int = BUCKET_LIMIT_BYTES) -> Tuple[bool, List[str]]:
    """(whether the new capture fits, captures of its bot to remove before the
    upload). It does not fit when what is kept afterwards passes the line.
    When only the moment in between would pass it, the old ones go first."""
    after = held + [new]
    going = set(leaving([h for h in after if h.bot == new.bot]))
    kept = other + sum(h.bytes for h in after if not (h.bot == new.bot and h.name in going))
    if kept > limit:
        return False, []
    return True, sorted(going) if other + sum(h.bytes for h in after) > limit else []


def _path(bot: str, name: str, ending: str) -> str:
    return f"{PREFIX}/{bot}/{name}{ending}"


def remove(rest: core.Rest, bot: str, names: List[str]) -> None:
    paths = [_path(bot, name, ending) for name in names for ending in (".ok.json", ".tar")]
    if paths:
        res = rest.call("DELETE", f"/storage/v1/object/{BUCKET}", body={"prefixes": paths})
        if res.status_code != 200:
            raise core.BackupError(f"an old capture could not be removed: {core.error_code(res)}")


def upload(rest: core.Rest, bot: str, name: str, packed: Path, marker: Dict[str, Any]) -> None:
    """Store the capture, check the bucket holds it at full size, then write
    the marker that makes it count."""
    res = rest.call("POST", f"/storage/v1/object/{BUCKET}/{_path(bot, name, '.tar')}", data=lambda: open(packed, "rb"),
                    headers={"Content-Type": "application/octet-stream", "x-upsert": "true"}, timeout=600)
    if res.status_code != 200:
        raise core.BackupError(f"upload failed: {core.error_code(res)}")
    stored = {str(e.get("name")): core._size(e) for e in core._list(rest, f"{PREFIX}/{bot}/", BUCKET)}
    if stored.get(f"{name}.tar") != packed.stat().st_size:
        raise core.BackupError("the uploaded capture is missing or the wrong size")
    body = json.dumps(marker).encode("utf-8")
    res = rest.call("POST", f"/storage/v1/object/{BUCKET}/{_path(bot, name, '.ok.json')}", data=lambda: body,
                    headers={"Content-Type": "application/json", "x-upsert": "true"})
    if res.status_code != 200:
        raise core.BackupError(f"the capture was uploaded but could not be marked whole: {core.error_code(res)}")


def download(rest: core.Rest, path: str) -> bytes:
    res = rest.call("GET", f"/storage/v1/object/{BUCKET}/{path}", timeout=600)
    if res.status_code != 200:
        raise core.BackupError(f"download failed: {core.error_code(res)}")
    return res.content or b""


# ── After the scrapers: store what is healthy, remove the rest ──────────────


def _record(rest: core.Rest, status: str, started: datetime, notes: Dict[str, Any], reason: Optional[str], log: Log) -> bool:
    """One bot_run_health row: bot names, reason codes, counts and sizes."""
    row = {
        "bot_source": SOURCE, "run_id": str(uuid.uuid4()), "started_at": started.isoformat(),
        "finished_at": datetime.now(timezone.utc).isoformat(), "status": status,
        "fetched_count": int(notes.get("recorded") or 0), "parsed_count": int(notes.get("healthy") or 0),
        "staged_count": int(notes.get("stored") or 0), "duplicate_count": 0,
        "error_message": None if status == "ok" else (reason or status)[:5000], "notes": notes,
    }
    try:
        res = rest.call("POST", "/rest/v1/bot_run_health", body=row, headers={"Prefer": "return=minimal"})
        if res.status_code in (200, 201, 204):
            return True
        log(f"::warning::[page-capture] the bot_run_health row was not written: {core.error_code(res)}")
    except core.BackupError as e:
        log(f"::warning::[page-capture] the bot_run_health row was not written: {e}")
    return False


def store_run(env: Dict[str, str], *, summary_path: Path = SUMMARY_PATH, http: Any = None, verify: Callable[..., int] = replays,
              sleep: Callable[[float], None] = time.sleep, log: Log = print, started: Optional[datetime] = None) -> Dict[str, Any]:
    """Keep the healthy captures of this run and remove everything saved on
    this machine. Returns {"status", "reason", "notes", "recorded"}."""
    started = started or datetime.now(timezone.utc)
    folder = Path(env.get(store.CAPTURE_DIR_ENV) or "")
    if not env.get(store.CAPTURE_DIR_ENV) or not folder.is_dir():
        log("[page-capture] this run recorded nothing, so there is nothing to store")
        return {"status": "not_armed", "reason": None, "notes": {}, "recorded": False}
    rest = None
    notes: Dict[str, Any] = {"recorded": 0, "healthy": 0, "stored": 0, "bytes_stored": 0, "outcomes": {}}
    status, reason = "ok", None
    try:
        rest = _rest(env, http, sleep, log)
        if rest is None:
            log("[page-capture] NEXT_PUBLIC_SUPABASE_URL or SUPABASE_SERVICE_ROLE_KEY is not set; nothing is stored")
            return {"status": "not_configured", "reason": "no credentials", "notes": {}, "recorded": False}
        status, reason = _store(rest, env, folder, summary_path, verify, notes, log, started)
    except core.BackupError as e:
        status, reason = "failed", str(e)
    except Exception as e:  # the text of an unexpected error is not known to be free of page text
        status, reason = "failed", f"unexpected {type(e).__name__}"
    finally:
        # The pages must not outlive this step, whatever happened above.
        shutil.rmtree(folder, ignore_errors=True)
    if reason:
        notes["reason_text"] = reason[:500]
        log(f"{'::warning::' if status == 'failed' else ''}[page-capture] {status}: {reason}")
    log(f"[page-capture] {status}: {notes['recorded']} bots recorded, {notes['healthy']} healthy, {notes['stored']} stored "
        f"({notes['bytes_stored']} bytes); the bucket holds {notes.get('bucket_bytes', 'an unknown number of')} bytes")
    return {"status": status, "reason": reason, "notes": notes, "recorded": _record(rest, status, started, notes, reason, log)}


def _store(rest: core.Rest, env: Dict[str, str], folder: Path, summary_path: Path, verify: Callable[..., int],
           notes: Dict[str, Any], log: Log, started: datetime) -> Tuple[str, Optional[str]]:
    try:
        ran = {str(b.get("bot")): b for b in json.loads(summary_path.read_text(encoding="utf-8")).get("bots") or []}
    except (OSError, ValueError, AttributeError):
        ran = {}
    armed = set((env.get(store.CAPTURE_BOTS_ENV) or "").split(","))
    outcomes: Dict[str, str] = notes["outcomes"]
    ready: List[Tuple[str, Path, Dict[str, Any]]] = []
    for bot, floor in BOTS:
        if bot not in armed:
            continue
        found = sorted(p for p in (folder / bot).iterdir() if p.is_dir() and store.CAPTURE_NAME.match(p.name)) if (folder / bot).is_dir() else []
        held = inspect(found[-1]) if found else None
        notes["recorded"] += 1 if held and held["responses"] else 0
        outcomes[bot] = judge(floor, ran.get(bot), held)
        if not outcomes[bot]:
            outcomes[bot] = "not_stored"
            ready.append((bot, found[-1], held))
    notes["healthy"] = len(ready)

    stored_any_failed = False
    if ready:
        core.ensure_private_bucket(rest, BUCKET)          # again, right before anything is uploaded
        in_bucket, other = list_held(rest)
    for bot, capture, held in ready:
        if any(h.bot == bot and h.marked and h.name[:8] == capture.name[:8] for h in in_bucket):
            outcomes[bot] = "already_stored_today"
            continue
        rows = verify(bot, capture, folder / "replayed" / bot)
        shutil.rmtree(folder / "replayed" / bot, ignore_errors=True)
        if not rows:
            outcomes[bot] = "not_replayable"
            continue
        packed = folder / f"{bot}.tar"
        pack(capture, packed)
        size = packed.stat().st_size
        if size > MAX_CAPTURE_BYTES:
            outcomes[bot] = "over_size_cap"
            continue
        new = Held(bot, capture.name, size, True)
        fits, first = room(in_bucket, other, new)
        if not fits:
            outcomes[bot] = "no_room"
            continue
        try:
            remove(rest, bot, first)
            in_bucket = [h for h in in_bucket if not (h.bot == bot and h.name in first)]
            upload(rest, bot, capture.name, packed, {
                "bot": bot, "capture": capture.name, "bytes": size, "sha256": core.sha256_file(packed), "responses": held["responses"],
                "rows_live": int(ran[bot].get("fetched") or 0), "rows_replayed": rows, "run_status": ran[bot].get("status"),
                "stored_at": datetime.now(timezone.utc).isoformat()})
            in_bucket.append(new)
            late = leaving([h for h in in_bucket if h.bot == bot])
            remove(rest, bot, late)
            in_bucket = [h for h in in_bucket if not (h.bot == bot and h.name in late)]
        except core.BackupStop:
            raise
        except core.BackupError as e:
            outcomes[bot], stored_any_failed = "upload_failed", True
            log(f"::warning::[page-capture] {bot}: {e}")
            try:
                remove(rest, bot, [capture.name])         # a half-stored capture would only use up the bucket
            except core.BackupError:
                pass
            continue
        finally:
            packed.unlink(missing_ok=True)
        outcomes[bot] = "stored"
        notes["stored"] += 1
        notes["bytes_stored"] += size
        log(f"[page-capture] {bot}: stored, {held['responses']} responses, {rows} rows replayed offline, {size} bytes")
    for bot, outcome in outcomes.items():
        if outcome != "stored":
            log(f"[page-capture] {bot}: not kept ({WHY.get(outcome, outcome)})")
    if ready:
        notes["bucket_bytes"] = other + sum(h.bytes for h in in_bucket)
        notes["captures_held"] = sum(1 for h in in_bucket if h.marked)
    notes["limit_bytes"] = BUCKET_LIMIT_BYTES
    if stored_any_failed:
        return "failed", "a healthy capture could not be stored"
    return "ok", None


# ── Your own machine: bring the healthy pages to where repair looks ─────────


def unpack(data: bytes, bot: str, target: Path) -> int:
    """Write the capture's files into `target`. Only names _page_store.py
    makes are accepted, as plain files, and each page must open."""
    count = 0
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:") as tar:
        for member in tar.getmembers():
            if not member.isfile() or not (_FILE.match(member.name) or member.name == f"bot-{bot}"):
                raise core.BackupError("the stored capture holds a file that is not a saved page")
            body = tar.extractfile(member).read()
            if member.name.endswith(".gz"):
                try:
                    json.loads(gzip.decompress(body))
                except (OSError, ValueError, EOFError):
                    raise core.BackupError("a saved page in the stored capture cannot be opened") from None
                count += 1
            (target / member.name).write_bytes(body)
    (target / f"bot-{bot}").touch()
    return count


def fetch(env: Dict[str, str], bot: str, *, http: Any = None, sleep: Callable[[float], None] = time.sleep, log: Log = print,
          now: Optional[datetime] = None) -> int:
    """Download the newest healthy capture of `bot` into data/page_replay/pages/
    and check it against its sha256. Returns the exit code."""
    rest = _rest(env, http, sleep, log)
    if rest is None:
        log("[page-capture] NEXT_PUBLIC_SUPABASE_URL or SUPABASE_SERVICE_ROLE_KEY is not set (looked in the environment and the repo's .env)")
        return 1
    try:
        files = {str(f.get("name")) for f in core._list(rest, f"{PREFIX}/{bot}/", BUCKET)}
        whole = sorted(n[:-8] for n in files if n.endswith(".ok.json") and f"{n[:-8]}.tar" in files and store.CAPTURE_NAME.match(n[:-8]))
        if not whole:
            log(f"[page-capture] no healthy pages are stored for {bot}."
                + ("" if bot in dict(BOTS) else " It is not one of the bots the weekly capture records."))
            return 1
        name = whole[-1]
        saved = f"{store.captured_at(Path(name)):%Y-%m-%d %H:%M} UTC"
        target = store.HOME / "pages" / name
        if (target / f"bot-{bot}").is_file():
            log(f"[page-capture] the healthy pages of {bot} saved {saved} are already on this computer: {target}")
            return 0
        if target.exists():
            log(f"[page-capture] FAILED: {target} already holds another capture")
            return 1
        marker = json.loads(download(rest, _path(bot, name, ".ok.json")).decode("utf-8"))
        data = download(rest, _path(bot, name, ".tar"))
        if hashlib.sha256(data).hexdigest() != marker.get("sha256"):
            log("[page-capture] FAILED: the download does not match its sha256; nothing was saved")
            return 1
        target.parent.mkdir(parents=True, exist_ok=True)
        # Unpacked beside the target and renamed, so a half-written capture is never found by repair.
        scratch = Path(tempfile.mkdtemp(prefix=".fetch-", dir=target.parent))
        try:
            responses = unpack(data, bot, scratch)
            os.replace(scratch, target)
        finally:
            shutil.rmtree(scratch, ignore_errors=True)
    except (core.BackupError, ValueError, tarfile.TarError) as e:
        log(f"[page-capture] FAILED: {e if isinstance(e, core.BackupError) else type(e).__name__}")
        return 1
    age = ((now or datetime.now(timezone.utc)) - store.captured_at(target)).days
    log(f"[page-capture] {bot}: healthy pages saved {saved}, {responses} responses, {marker.get('rows_replayed')} rows read offline when stored, sha256 matches")
    log(f"[page-capture] saved to {target} (private: these pages name people; git ignores the folder)")
    if age > store.MAX_AGE_DAYS:
        log(f"[page-capture] note: these pages are {age} days old. Saving new pages removes local ones older than {store.MAX_AGE_DAYS} days, "
            f"so run `python -m src.bots.replay --bot {bot} --capture` before this command, not after. If they are removed, run this again.")
    log(f"[page-capture] next: python -m src.bots.repair {bot}")
    return 0


def _load_env() -> None:
    try:
        from dotenv import load_dotenv
    except ImportError:
        return
    here = Path(__file__).resolve()
    for parent in [here.parent, *here.parents]:
        if (parent / ".env").exists():
            load_dotenv(parent / ".env", override=False)
            return


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m src.bots.page_capture", description="Keep a recent healthy saved page for the bots that matter")
    sub = ap.add_subparsers(dest="command", required=True)
    sub.add_parser("plan", help="daily job: switch recording on if this is the weekly capture run")
    sub.add_parser("store", help="daily job: store this run's healthy captures privately and remove the rest")
    get = sub.add_parser("fetch", help="your own machine: download the newest healthy pages of one bot")
    get.add_argument("bot", help="the bot_source named in the alert")
    args = ap.parse_args(argv)
    if args.command == "fetch":
        if public_job():
            raise SystemExit("fetch runs on your own machine: this job's files and log are public")
        if not _BOT.match(args.bot):
            raise SystemExit("give a bot name such as brock_scott_trustee")
        _load_env()
        return fetch(dict(os.environ), args.bot)
    if args.command == "plan":
        target = os.environ.get("GITHUB_ENV")
        if not target:
            print("[page-capture] not in a workflow run, so there is nothing to switch on")
            return 0
        try:
            settings = plan(dict(os.environ))
            with open(target, "a", encoding="utf-8") as f:
                f.writelines(f"{name}={value}\n" for name, value in settings.items())
        except Exception as e:  # recording is optional; the pipeline is not
            print(f"[page-capture] not recording: unexpected {type(e).__name__}")
        return 0
    result = store_run(dict(os.environ))
    return 1 if result["status"] == "failed" else 0


if __name__ == "__main__":
    sys.exit(main())
