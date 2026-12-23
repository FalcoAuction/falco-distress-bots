"""Run old and new code over the same saved pages and compare the leads.

    python -m src.bots.replay --bot brock_scott_trustee --capture
    python -m src.bots.replay --bot brock_scott_trustee --base origin/main

The first line reads the live source once, politely, and saves the pages. The
second runs scrape() from this checkout and from --base over them. --base is a
git ref, or a folder holding another checkout. FALCO_RECORD_PAGES=1 on a
normal local run also saves pages (see _page_store.py).

Nothing here reaches the database, and a comparison does not touch the
network (see _replay_child.py). Leads are compared as scrape() returns them:
staging, promotion and anything a bot does with rows already in the database
are not part of it. The console shows counts and ids. Names and addresses go
only to data/page_replay/, which git ignores.

Exit code: 0 same, 1 different, 2 the comparison is not complete.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from . import _page_store as store
from ._public_job import public_job
from ._source_access import stopped

REPO = Path(__file__).resolve().parents[2]
CHILD = Path(__file__).with_name("_replay_child.py")
TIMEOUT_SECONDS = 1800
SHOWN = 20
# All a child needs to start Python. Every credential is left behind.
KEEP_ENV = ("PATH", "SYSTEMROOT", "SYSTEMDRIVE", "WINDIR", "TEMP", "TMP", "TMPDIR", "HOME", "USERPROFILE", "APPDATA",
            "LOCALAPPDATA", "LANG", "TZ", "PYTHONPATH", "VIRTUAL_ENV", "SSL_CERT_FILE", "REQUESTS_CA_BUNDLE")
ALWAYS_OFF = ("FALCO_PAID_DATA_ENABLED", "FALCO_OUTREACH_ENABLED")


def child_env(settings: List[str]) -> Dict[str, str]:
    env = {k: os.environ[k] for k in KEEP_ENV if k in os.environ}
    for setting in settings:
        name, _, value = setting.partition("=")
        if not re.fullmatch(r"[A-Z][A-Z0-9_]*", name) or store.SECRET_NAME.search(name) or name in ALWAYS_OFF + (store.ENV,):
            raise SystemExit(f"--set cannot be used for {name}")
        env[name] = value
    env.update({name: "0" for name in ALWAYS_OFF}, PYTHONHASHSEED="0", PYTHONUTF8="1")
    return env


def run_version(root: Path, bot: str, out: Path, env: Dict[str, str], pages: Optional[Path] = None) -> Dict[str, Any]:
    """One version's result. What the bot prints goes to a local file: it can name people."""
    out.mkdir(parents=True, exist_ok=True)
    command = [sys.executable, str(CHILD), "--root", str(root), "--bot", bot, "--out", str(out)]
    command += ["--pages", str(pages)] if pages else ["--record-to", str(store.HOME)]
    with open(out / "output.txt", "w", encoding="utf-8") as log:
        try:
            subprocess.run(command, cwd=root, env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=log, timeout=TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired:
            log.write("\nstopped: took too long\n")
    try:
        return json.loads((out / "result.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {"error": "stopped before it finished", "leads": [], "gaps": [], "refused": [], "database": 0, "answered": 0}


def by_key(rows: List[Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
    out: Dict[str, List[Dict[str, Any]]] = {}
    for row in rows:
        out.setdefault(str(row.get("pipeline_lead_key") or ""), []).append(row)
    return out


def flat(row: Dict[str, Any]) -> Dict[str, Any]:
    """Field name -> value, with the source's own fields one level down."""
    out = {k: v for k, v in row.items() if k != "raw_payload"}
    raw = row.get("raw_payload")
    out.update({f"raw_payload.{k}": v for k, v in raw.items()} if isinstance(raw, dict) else {"raw_payload": raw} if raw else {})
    return out


def compare(old: List[Dict[str, Any]], new: List[Dict[str, Any]]) -> Dict[str, Any]:
    before, after = by_key(old), by_key(new)
    changed: Dict[str, Dict[str, Any]] = {}
    for key in sorted(before.keys() & after.keys()):
        a, b = before[key], after[key]
        fields: Dict[str, Any] = {}
        if len(a) != len(b):
            fields["(times listed)"] = [len(a), len(b)]
        for x, y in zip(a, b):
            x, y = flat(x), flat(y)
            fields.update({f: [x.get(f), y.get(f)] for f in sorted(x.keys() | y.keys()) if x.get(f) != y.get(f)})
        if fields:
            changed[key] = fields
    return {"added": sorted(after.keys() - before.keys()), "removed": sorted(before.keys() - after.keys()), "changed": changed,
            "same": len(before.keys() & after.keys()) - len(changed)}


def shown_id(key: str) -> str:
    """Some sources build the key from a parcel or address. Those show as a hash."""
    return key if re.fullmatch(r"[0-9a-f]{40}", key) else "sha1:" + hashlib.sha1(key.encode()).hexdigest()


def shown_field(name: str) -> str:
    return name if re.fullmatch(r"[A-Za-z_.()# ]{1,60}", name) else "raw_payload.(other)"


def problems(label: str, result: Dict[str, Any]) -> List[str]:
    out = []
    if result["error"]:
        out.append(f"{label} code failed ({result['error']}). Its leads are unknown, not zero.")
    if result["gaps"]:
        out.append(f"{label} code asked for {len(result['gaps'])} pages that were not saved. "
                   "Leads missing from it may only be missing because of that.")
    blocked = Counter(result["refused"])
    if blocked:
        out.append(f"{label} code tried something replay blocks: " + ", ".join(f"{what} ({n})" for what, n in sorted(blocked.items())) + ".")
    return out


def report(bot: str, capture: Path, old: Dict[str, Any], new: Dict[str, Any], diff: Dict[str, Any]) -> tuple:
    warnings = problems("Old", old) + problems("New", new)
    lines = [f"{bot}, pages saved {store.captured_at(capture):%Y-%m-%d %H:%M} UTC"]
    if warnings:
        lines += ["NOT A COMPLETE COMPARISON"] + [f"  {w}" for w in warnings]
    lines += [f"old: {len(old['leads'])} leads from {old['answered']} saved responses",
              f"new: {len(new['leads'])} leads from {new['answered']} saved responses",
              f"added {len(diff['added'])}, removed {len(diff['removed'])}, changed {len(diff['changed'])}, same {diff['same']}"]
    fields = Counter(shown_field(f) for changes in diff["changed"].values() for f in changes)
    if fields:
        lines.append("fields changed: " + ", ".join(f"{name} ({n})" for name, n in fields.most_common()))
    for what in ("added", "removed", "changed"):
        keys = list(diff[what])
        lines += [f"  {what} {shown_id(k)}" for k in keys[:SHOWN]]
        if len(keys) > SHOWN:
            lines.append(f"  and {len(keys) - SHOWN} more {what}")
    if old["database"] or new["database"]:
        lines.append("This bot looks in the database while it reads. Both versions were told there is none, so that part is not compared.")
    if not old["leads"] and not new["leads"] and not warnings:
        lines.append("Neither version found a lead in these pages, so this says nothing about the change.")
        warnings = ["empty"]
    return lines, 2 if warnings else 1 if diff["added"] or diff["removed"] or diff["changed"] else 0


def git(*args: str) -> str:
    return subprocess.run(["git", "-C", str(REPO), *args], check=True, capture_output=True, text=True).stdout.strip()


class base_code:
    """The old code: a folder as given, or a temporary worktree at a git ref
    that is removed again. Only the folder made here is ever removed."""

    def __init__(self, base: str):
        self.base, self.made, self.temp = base, None, None

    def __enter__(self) -> Path:
        folder = Path(self.base)
        if folder.is_dir():
            if not (folder / "src" / "bots" / "_base.py").is_file():
                raise SystemExit("--base is a folder without this project's code")
            return folder.resolve()
        try:
            commit = git("rev-parse", "--verify", "--quiet", "--end-of-options", f"{self.base}^{{commit}}")
        except subprocess.CalledProcessError:
            raise SystemExit("--base is neither a folder nor a known git ref") from None
        self.temp = tempfile.mkdtemp(prefix="falco-replay-")
        self.made = Path(self.temp) / "base"
        try:
            git("worktree", "add", "--detach", str(self.made), commit)
        except BaseException:
            self.__exit__()
            raise
        return self.made

    def __exit__(self, *_exc: Any) -> None:
        if self.made is None:
            return
        try:
            if self.made.exists():
                git("worktree", "remove", "--force", str(self.made))
            os.rmdir(self.temp)
        except (OSError, subprocess.CalledProcessError):
            print(f"could not remove the temporary checkout {self.made}; remove it with: git worktree remove", file=sys.stderr)


def newest_capture(bot: str) -> Path:
    found = [p for p in store.captures() if (p / f"bot-{bot}").is_file()]
    if not found:
        raise SystemExit(f"no saved pages for {bot}. Make some with: python -m src.bots.replay --bot {bot} --capture")
    return found[-1]


def capture(bot: str, env: Dict[str, str], results: Path) -> int:
    """Read the live source once with this checkout and save the pages."""
    if stopped(bot):
        raise SystemExit(f"{bot} is a stopped source and is not read")
    before = set(store.captures())
    result = run_version(REPO, bot, results / "capture", {**env, store.ENV: "1"})
    made = [p for p in store.captures() if p not in before and (p / f"bot-{bot}").is_file()]
    print(f"{bot}: {len(result['leads'])} leads read, {sum(len(list(p.glob('*.json.gz'))) for p in made)} responses saved")
    for line in problems("This", result):
        print(f"  {line}")
    print(f"pages: {made[-1]}" if made else "nothing was saved")
    return 0 if made and not result["error"] else 2


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m src.bots.replay", description="Compare two versions of a bot over saved pages.")
    parser.add_argument("--bot", required=True)
    what = parser.add_mutually_exclusive_group(required=True)
    what.add_argument("--base", help="git ref or folder of the old code")
    what.add_argument("--capture", action="store_true", help="read the live source once and save the pages")
    parser.add_argument("--pages", help="capture folder to use (default: the newest for this bot)")
    parser.add_argument("--set", action="append", default=[], metavar="NAME=VALUE", help="a non-secret setting the bot needs")
    args = parser.parse_args(argv)
    if public_job():
        raise SystemExit("replay runs on your own machine: this job's files and log are public")
    if not re.fullmatch(r"[a-z0-9_]+", args.bot):
        raise SystemExit("--bot is a bot name such as brock_scott_trustee")
    env = child_env(args.set)
    results = store.HOME / "results" / f"{args.bot}-{datetime.now(timezone.utc).strftime(store.STAMP)}-{os.getpid()}"
    if args.capture:
        return capture(args.bot, env, results)
    pages = Path(args.pages).resolve() if args.pages else newest_capture(args.bot)
    if not pages.is_dir() or not store.CAPTURE_NAME.match(pages.name):
        raise SystemExit("--pages is not a capture folder")
    with base_code(args.base) as root:
        old = run_version(root, args.bot, results / "old", env, pages)
    new = run_version(REPO, args.bot, results / "new", env, pages)
    diff = compare(old["leads"], new["leads"])
    (results / "diff.json").write_text(json.dumps(
        {**diff, "gaps": {"old": old["gaps"], "new": new["gaps"]}}, indent=1, ensure_ascii=False), encoding="utf-8")
    lines, code = report(args.bot, pages, old, new, diff)
    print("\n".join(lines + [f"details, on this machine only: {results}"]))
    return code


if __name__ == "__main__":
    sys.exit(main())
