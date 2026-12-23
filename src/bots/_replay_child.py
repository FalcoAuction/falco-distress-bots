"""Runs one version of one bot for replay.py, in its own process.

Started by file path with the version to test as --root, so this file never
imports the package it sits in. scrape() is called; run() and every write are
blocked. The process starts with no credentials and does not read .env.

An audit hook refuses sockets, other programs and writes outside the result
folder. It cannot be removed once added, and it sees calls made from C code,
so a library that skips `requests` is stopped too. What it refuses is listed
in the result, because a bot may catch the error and carry on.
"""

from __future__ import annotations

import argparse
import datetime as clock
import importlib
import importlib.util
import json
import logging
import os
import re
import sys
import time
import traceback
from pathlib import Path
from typing import Any, Dict, List


class Refused(OSError):
    """An action a replay never performs."""


STARTS_PROGRAM = ("subprocess.Popen", "os.system", "os.exec", "os.spawn", "os.posix_spawn", "os.fork", "os.startfile",
                  "_winapi.CreateProcess", "pty.spawn")
CHANGES_FILES = {"os.remove": 1, "os.rmdir": 1, "os.mkdir": 1, "os.truncate": 1, "os.rename": 2, "os.link": 2,
                 "os.symlink": 2, "shutil.rmtree": 1, "shutil.move": 2, "sqlite3.connect": 1}
WRITE_FLAGS = os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND


def lock_down(allowed: List[Path], network: bool, refused: List[str]) -> None:
    """From here on this process cannot write outside `allowed`, start a
    program, read a .env file or, unless `network`, open a socket."""
    roots = [os.path.normcase(os.path.abspath(p)) + os.sep for p in allowed]

    def inside(path: Any) -> bool:
        if isinstance(path, int):
            return True          # an already open file
        full = os.path.normcase(os.path.abspath(os.fsdecode(path)))
        return full in (os.path.normcase(os.path.abspath(os.devnull)), os.path.normcase(os.devnull)) or any(
            (full + os.sep).startswith(root) for root in roots)

    def refuse(what: str) -> None:
        refused.append(what)
        raise Refused(f"replay: {what} is blocked")

    def hook(event: str, args: tuple) -> None:
        if event.startswith("socket.") and not network and event not in ("socket.gethostname",):
            refuse("network")
        elif event.startswith(STARTS_PROGRAM):
            refuse("starting a program")
        elif event == "open":
            path, mode, flags = args
            if path is None or isinstance(path, int):
                return
            name = os.path.basename(os.fsdecode(path)).lower()
            if name == ".env" or name.endswith(".env") or name.startswith(".env."):
                refuse("reading a .env file")
            writing = any(c in mode for c in "wax+") if isinstance(mode, str) else bool((flags or 0) & WRITE_FLAGS)
            if writing and not inside(path):
                refuse("writing a file")
        elif event in CHANGES_FILES:
            if args[0] != ":memory:" and not all(inside(p) for p in args[:CHANGES_FILES[event]] if p is not None):
                refuse("changing a file")

    sys.addaudithook(hook)


def freeze(at: clock.datetime) -> None:
    """Both versions see the moment the pages were saved as "now". Without
    this an old capture yields few leads from either version, because its sale
    dates have passed, and the comparison would call that "no change"."""
    real_date, real_datetime = clock.date, clock.datetime

    class AnyDate(type):
        def __instancecheck__(cls, value):
            return isinstance(value, real_date)

    class AnyDatetime(type):
        def __instancecheck__(cls, value):
            return isinstance(value, real_datetime)

    class date(real_date, metaclass=AnyDate):
        @classmethod
        def today(cls):
            now = at.astimezone()
            return cls(now.year, now.month, now.day)

    class datetime(real_datetime, metaclass=AnyDatetime):
        @classmethod
        def now(cls, tz=None):
            now = at.astimezone(tz) if tz else at.astimezone().replace(tzinfo=None)
            return cls(now.year, now.month, now.day, now.hour, now.minute, now.second, now.microsecond, now.tzinfo, fold=now.fold)

        @classmethod
        def today(cls):
            return cls.now()

        @classmethod
        def utcnow(cls):
            return cls.now(clock.timezone.utc).replace(tzinfo=None)

    clock.date, clock.datetime = date, datetime


def find_bot(root: Path, name: str) -> Any:
    """The BotBase class whose `name` is NAME, in the version being run."""
    # Some bots set `name = NAME` from a constant, so match the quoted name anywhere.
    files = [p for p in sorted((root / "src" / "bots").glob("*.py"))
             if not p.name.startswith("_") and re.search(rf"""["']{re.escape(name)}["']""", p.read_text(encoding="utf-8"))]
    files.sort(key=lambda p: p.stem not in (name, f"{name}_bot"))
    from src.bots._base import BotBase
    for path in files:
        if "def scrape(" not in path.read_text(encoding="utf-8"):
            continue
        module = importlib.import_module(f"src.bots.{path.stem}")
        for value in vars(module).values():
            if isinstance(value, type) and issubclass(value, BotBase) and value.name == name and value.__module__ == module.__name__:
                if value.scrape is BotBase.scrape:
                    raise LookupError(f"{name} does its work outside scrape(), which replay cannot run")
                return value
    raise LookupError(f"no bot named {name} with a scrape() in this version")


def rows_of(leads: List[Any]) -> List[Dict[str, Any]]:
    """What each version would hand to the staging table, address cleanup included."""
    rows = []
    for lead in leads:
        row = dict(lead) if isinstance(lead, dict) else lead.as_db_row(scraper_run_id="replay")
        row.pop("scraper_run_id", None)
        rows.append(json.loads(json.dumps(row, default=str, sort_keys=True)))
    return rows


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", required=True)
    parser.add_argument("--bot", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--pages")                 # a capture folder; absent when making one
    parser.add_argument("--record-to")
    args = parser.parse_args()
    root, out = Path(args.root).resolve(), Path(args.out).resolve()
    result: Dict[str, Any] = {"error": "", "leads": [], "gaps": [], "refused": [], "database": 0, "answered": 0}
    refused: List[str] = []
    saved = None

    sys.dont_write_bytecode = True
    sys.path[0] = str(root)                         # was this file's own folder
    store_file = Path(__file__).with_name("_page_store.py")
    # Libraries that build classes from the real date types load before the clock is set.
    import requests
    for library in ("supabase", "bs4", "pdfplumber", "dateutil.parser", "dateutil.tz", "phonenumbers", "dotenv"):
        try:
            importlib.import_module(library)
        except ImportError:
            pass
    spec = importlib.util.spec_from_file_location("falco_page_store", store_file)
    store = importlib.util.module_from_spec(spec)
    sys.modules["falco_page_store"] = store
    spec.loader.exec_module(store)

    def no_database(*_args, **_kwargs):
        result["database"] += 1
        return None

    def no_write(*_args, **_kwargs):
        refused.append("a staging or health write")
        raise Refused("replay: writes are blocked")

    try:
        if "dotenv" in sys.modules:
            for module in (sys.modules["dotenv"], sys.modules["dotenv.main"]):
                module.load_dotenv = lambda *a, **k: False
                module.dotenv_values = lambda *a, **k: {}
        if "supabase" in sys.modules:
            sys.modules["supabase"].create_client = no_write
        if args.pages:
            saved = store.Saved(Path(args.pages))
            requests.sessions.Session.send = lambda _self, request, **kw: saved.send(request, **kw)
            time.sleep = lambda _seconds: None
            freeze(store.captured_at(Path(args.pages)))
        lock_down([out] + ([Path(args.record_to)] if args.record_to else []), network=not args.pages, refused=refused)

        from src.bots import _base
        if Path(_base.__file__).resolve().parent != root / "src" / "bots":
            raise RuntimeError("another copy of the code was loaded")
        _base._supabase = no_database
        _base.create_client = no_write
        for name in ("run", "_write_staging", "_report_health"):
            setattr(_base.BotBase, name, no_write)
        bot = find_bot(root, args.bot)()
        result["leads"] = rows_of(bot.scrape() or [])
    except Exception as exc:  # noqa: BLE001  the comparison must say this version failed
        result["error"] = type(exc).__name__
        traceback.print_exc()
    result["refused"] = refused
    if saved:
        result["gaps"], result["answered"] = saved.gaps, saved.answered
    logging.shutdown()
    (out / "result.json").write_text(json.dumps(result), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
