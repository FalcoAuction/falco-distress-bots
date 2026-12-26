"""Turn a source alert into a private case a person or a coding agent can fix.

    python -m src.bots.repair brock_scott_trustee
    python -m src.bots.repair --check brock_scott_trustee

The first line takes the newest saved pages for the bot and the last saved
pages its parser still read, runs the parser over both offline (replay.py),
compares the shape of the pages with their words left out (_page_shape.py),
names the likely cause from a fixed list, and writes a case folder. If no
page is saved it says how to save one and stops. When no healthy pages are on
this machine it names the command that brings the ones the weekly capture
stored (page_capture.py). Nothing here reads a live source, writes to the
database or edits a bot.

The second line is the gate a fix passes before the bot runs live: both sets
of pages must parse, with at least the healthy row count less the tolerance,
and no field the healthy pages filled may be empty in every row.

The console shows counts, the cause and the folder. The case folder holds
saved pages and parser results, which name people: it lives under
data/page_replay/, which git ignores, and nothing in it is ever committed.
That includes the test skeleton, which names the private folder.

Exit code: 0 a case was written (or the check passed), 1 the check failed,
2 the check is not complete.
"""

from __future__ import annotations

import argparse
import base64
import gzip
import json
import math
import os
import re
import shutil
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

from . import _page_shape as ps
from . import _page_store as store
from . import replay
from ._public_job import public_job
from ._source_access import stopped

REPO = replay.REPO
TOLERANCE = 0.2            # a fixed parser may read this much under the healthy count
LOOK_BACK = 5              # older captures tried when looking for a healthy one
MAX_PAGES = 60             # responses of one capture whose shape is read
MAX_COPY_BYTES = 50 * 1024 * 1024
FETCH = "python -m src.bots.page_capture fetch {bot}"       # healthy pages kept by the weekly capture (page_capture.py)
PRIVATE = "PRIVATE. This folder can name real people. Never commit it, attach it or paste from it into a public place."

SKELETON = '''"""Local only. Written by src.bots.repair for {bot}.

This file names a private folder of saved pages. Never commit it and never
copy it into tests/. A test that is committed uses an invented page.

It fails until the parser reads the newest saved pages, then it passes:

    python "{path}"
"""
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, {root!r})
from src.bots import repair  # noqa: E402

BOT = {bot!r}
NEWEST = Path({newest!r})
MIN_ROWS = {min_rows}        # {why}
FILLED = {fields!r}          # fields the healthy pages filled


class NewestPagesAreRead(unittest.TestCase):
    def test_the_parser_reads_the_newest_saved_pages(self):
        with tempfile.TemporaryDirectory() as out:
            got = repair.parse(BOT, NEWEST, Path(out))
        self.assertEqual("", got["error"], "the parser stopped; see CASE.txt")
        self.assertEqual(0, got["gaps"], "the parser asked for a page that was not saved")
        self.assertGreaterEqual(got["rows"], MIN_ROWS)
        self.assertEqual([], [f for f in FILLED if not got["fields"].get(f)], "fields now empty in every row")


if __name__ == "__main__":
    unittest.main()
'''


# ── The bot and its saved pages ─────────────────────────────────────────────


def bot_file(root: Path, name: str) -> Optional[Path]:
    """The file replay would run for this bot, found the way _replay_child.py finds it."""
    files = [p for p in sorted((root / "src" / "bots").glob("*.py")) if not p.name.startswith("_")]
    files.sort(key=lambda p: p.stem not in (name, f"{name}_bot"))
    for path in files:
        text = path.read_text(encoding="utf-8")
        if "def scrape(" in text and re.search(rf"""["']{re.escape(name)}["']""", text):
            return path
    return None


def captures_of(bot: str) -> List[Path]:
    return [p for p in store.captures() if (p / f"bot-{bot}").is_file()]


def filled(value: Any) -> bool:
    return value not in (None, "", [], {})


def summary(result: Dict[str, Any], out: Optional[Path] = None, source: Optional[Path] = None) -> Dict[str, Any]:
    """Counts only: what a parser run read, never what the rows say."""
    rows = [replay.flat(row) for row in result["leads"]]
    fields: Dict[str, int] = {}
    for row in rows:
        for name, value in row.items():
            if filled(value):
                fields[name] = fields.get(name, 0) + 1
    trace: List[int] = []
    if result["error"] and out and source:
        try:
            log = (out / "output.txt").read_text(encoding="utf-8", errors="replace")
        except OSError:
            log = ""
        # Line numbers only: the message of an error can quote the page.
        trace = [int(n) for path, n in re.findall(r'File "([^"]+)", line (\d+)', log) if Path(path).name == source.name]
    return {"rows": len(rows), "error": result["error"], "gaps": len(result["gaps"]), "refused": sorted(set(result["refused"])),
            "answered": result["answered"], "fields": dict(sorted(fields.items())),
            "filled_per_row": round(sum(fields.values()) / len(rows), 1) if rows else 0.0, "failed_at_lines": trace[-3:]}


def parse(bot: str, pages: Path, out: Path, root: Path = REPO, settings: Sequence[str] = ()) -> Dict[str, Any]:
    """Run the bot's parser over one capture, offline, and count what it read."""
    result = replay.run_version(root, bot, out, replay.child_env(list(settings)), pages)
    return summary(result, out, bot_file(root, bot))


def reads_well(got: Dict[str, Any]) -> bool:
    return bool(got["rows"]) and not (got["error"] or got["gaps"] or got["refused"])


def entries(capture: Path) -> Dict[str, Dict[str, Any]]:
    """File name -> saved response, for responses that have a body."""
    out = {}
    for path in sorted(capture.glob("*.json.gz")):
        if path.name.startswith("credential-"):
            continue
        entry = json.loads(gzip.decompress(path.read_bytes()))
        if "status" in entry:
            out[path.name] = entry
    return out


def pair(old: Dict[str, Dict[str, Any]], new: Dict[str, Dict[str, Any]]) -> Tuple[List[Tuple[Optional[str], str]], int]:
    """(old file or None, new file) for up to MAX_PAGES responses of the newest
    capture, and how many were left out. The same request first, then the
    same address with other parameter values, in the order they were asked."""
    def label(entry: Dict[str, Any]) -> str:
        return ps.page_label(entry["method"], entry["url"])

    pairs: List[Tuple[Optional[str], str]] = [(name, name) for name in new if name in old]
    spare: Dict[str, List[str]] = {}
    for name in old:
        if name not in new:
            spare.setdefault(label(old[name]), []).append(name)
    for name in new:
        if name not in old:
            left = spare.get(label(new[name]))
            pairs.append((left.pop(0) if left else None, name))
    return pairs[:MAX_PAGES], max(0, len(pairs) - MAX_PAGES)


def page_of(entry: Dict[str, Any]) -> Dict[str, Any]:
    return ps.read(base64.b64decode(entry["content"]))


def compare(old: Dict[str, Dict[str, Any]], new: Dict[str, Dict[str, Any]], found: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    """Shapes, diffs and how often each thing the code names is on the pages."""
    known = ps.known_names(found)
    pairs, left_out = pair(old, new)
    pages = []
    totals: List[List[Optional[int]]] = [[None, None] for _ in found]

    def add(side: int, counts: List[Optional[int]]) -> None:
        for total, n in zip(totals, counts):
            if n is not None:
                total[side] = (total[side] or 0) + n

    for old_name, new_name in pairs:
        entry = new[new_name]
        before = None
        if old_name:
            was = page_of(old[old_name])
            before = ps.shape(was, known, old[old_name]["status"], old[old_name].get("final_url") or "")
            add(0, [ps.count(m, was, before) for m in found])
        page = page_of(entry)
        now = ps.shape(page, known | ps.header_names(before), entry["status"], entry.get("final_url") or "")
        counts = [ps.count(m, page, now) for m in found]
        add(1, counts)
        pages.append({"label": ps.page_label(entry["method"], entry["url"]), "file": new_name, "before": before, "now": now, "counts": counts,
                      "changed": ps.diff(before, now) if before else {}})
    return {"pages": pages, "left_out": left_out, "totals": totals}


def missing(found: Sequence[Dict[str, Any]], totals: Sequence[Sequence[Optional[int]]], healthy: bool) -> List[Dict[str, Any]]:
    """What the code names that the newest pages no longer have. Without a
    healthy page there is no saying it was ever there, so the list is longer."""
    return [{"how": m["how"], "text": m["text"], "lines": m["lines"], "before": before, "now": now}
            for m, (before, now) in zip(found, totals) if now == 0 and (before if healthy else True)]


# ── The case folder ─────────────────────────────────────────────────────────


def outside_git(folder: Path, root: Path) -> bool:
    """Whether git will never pick the folder up: outside the repo, or ignored by it."""
    folder = folder.resolve()
    if root.resolve() not in folder.parents and folder != root.resolve():
        return True
    done = subprocess.run(["git", "-C", str(root), "check-ignore", "-q", str(folder / "x")], capture_output=True)
    return done.returncode == 0


def keep_pages(capture: Path, case: Path) -> Path:
    """A copy inside the case, so the case still replays after _page_store.py
    removes captures older than 30 days. Large captures stay where they are."""
    if sum(p.stat().st_size for p in capture.iterdir() if p.is_file()) > MAX_COPY_BYTES:
        return capture
    kept = case / "pages" / capture.name
    shutil.copytree(capture, kept)
    return kept


def saved_on(capture: Path) -> str:
    return f"{store.captured_at(capture):%Y-%m-%d %H:%M} UTC"


def source_lines(path: Path, numbers: Sequence[int]) -> List[str]:
    text = path.read_text(encoding="utf-8").splitlines()
    return [f"  line {n}: {text[n - 1].strip()[:160]}" for n in sorted(set(numbers)) if 0 < n <= len(text)]


def case_text(case: Dict[str, Any], gone: Sequence[Dict[str, Any]], source: Path) -> str:
    bot, newest, healthy = case["bot"], case["newest"], case["healthy"]

    def read(label: str, side: Dict[str, Any]) -> List[str]:
        got = side["parsed"]
        return [f"{label} pages, saved {side['saved']}: {got['rows']} rows, {got['filled_per_row']} fields filled per row, "
                + (f"stopped with {got['error']}" if got["error"] else "no error")
                + (f", {got['gaps']} pages asked for that were not saved" if got["gaps"] else ""),
                f"  pages: {side['pages']}", f"  parser result and output: {side['result']}"]

    lines = [f"Repair case for {bot}, written {case['written']}", PRIVATE, "",
             f"Likely cause: {case['cause_sentence']}", "Evidence:", *(f"  {e}" for e in case["evidence"]),
             "The cause is a best guess from the shape of the saved pages. Read the evidence before trusting it.", ""]
    lines += read("Newest", newest)
    lines += read("Last healthy", healthy) if healthy else [
        "No older saved pages were found that this parser still reads, so there is no before to compare with."]
    lines += ["", f"Bot file: {source}"]
    if newest["parsed"]["failed_at_lines"]:
        lines += ["Where the parser stopped:"] + source_lines(source, newest["parsed"]["failed_at_lines"])
    lines += ["Lines that name something the newest pages do not have" + ("" if healthy else " (with no healthy page, some of these were never on the page)")
              + ". Found by simple static reading of string literals; best effort:"]
    lines += source_lines(source, [n for m in gone for n in m["lines"]]) or ["  none found"]
    lines += ["", "Shape of the pages, with no page text: structure_diff.json", "",
              "Commands, from the repo root:",
              f"  compare your fix with main, offline:   {case['commands']['replay']}",
              f"  local test, fails until the fix works: {case['commands']['test']}",
              f"  gate before the bot runs live:         {case['commands']['check']}", "",
              "Rules for a fix:",
              "  Change the bot's parser only. Do not loosen a layout check so that a moved column is read under the wrong name.",
              "  Tests that are committed use invented pages, people and addresses. Nothing from this folder is committed.",
              "  The bot does not run live until the gate passes.",
              "  If the cause is a login, a bot check or a refusal, there is no fix: the source is not read."]
    return "\n".join(lines) + "\n"


def build(args: argparse.Namespace, root: Path = REPO) -> int:
    bot = args.bot
    source = bot_file(root, bot)
    if source is None:
        raise SystemExit(f"no bot named {bot} with a scrape() was found, so replay cannot run it")
    found = captures_of(bot)
    if args.pages:
        newest = Path(args.pages).resolve()
        if not newest.is_dir() or not store.CAPTURE_NAME.match(newest.name):
            raise SystemExit("--pages is not a capture folder")
    elif not found:
        if stopped(bot):
            raise SystemExit(f"no saved pages for {bot}, and it is a stopped source that is not read")
        raise SystemExit(f"no saved pages for {bot}. Save the page as it is now with:\n"
                         f"  python -m src.bots.replay --bot {bot} --capture\n"
                         f"then bring the last healthy pages the weekly capture stored, if it has any:\n"
                         f"  {FETCH.format(bot=bot)}\nthen run this again.")
    else:
        newest = found[-1]
    stamp = datetime.now(timezone.utc)
    case_dir = Path(args.out).resolve() if args.out else store.HOME / "repair" / f"{bot}-{stamp.strftime(store.STAMP)}-{os.getpid()}"
    if not outside_git(case_dir, root):
        raise SystemExit("--out is inside this repository and not ignored by git. The case names real people: choose a folder git ignores")
    if case_dir.exists() and any(case_dir.iterdir()):
        raise SystemExit("--out already has files in it")
    case_dir.mkdir(parents=True, exist_ok=True)

    parsed_new = parse(bot, newest, case_dir / "newest", root, args.set)
    healthy, parsed_old = None, None
    older = [Path(args.healthy).resolve()] if args.healthy else [p for p in reversed(found) if p.name < newest.name][:LOOK_BACK]
    for candidate in older:
        if not candidate.is_dir() or not store.CAPTURE_NAME.match(candidate.name):
            raise SystemExit("--healthy is not a capture folder")
        got = parse(bot, candidate, case_dir / "healthy", root, args.set)
        if reads_well(got):
            healthy, parsed_old = candidate, got
            break
        shutil.rmtree(case_dir / "healthy", ignore_errors=True)

    mentions = ps.mentions(source.read_text(encoding="utf-8"))
    compared = compare(entries(healthy) if healthy else {}, entries(newest), mentions)
    cause, evidence = ps.likely_cause(compared["pages"], parsed_new, mentions, healthy=healthy is not None)
    gone = missing(mentions, compared["totals"], healthy is not None)
    changed = sum(1 for p in compared["pages"] if ps.layout_changed(p["changed"]))

    kept_new = keep_pages(newest, case_dir)
    kept_old = keep_pages(healthy, case_dir) if healthy else None
    need = max(1, math.ceil(parsed_old["rows"] * (1 - args.tolerance))) if parsed_old else 1
    test_path = case_dir / f"test_repair_{bot}.py"
    case: Dict[str, Any] = {
        "bot": bot, "written": f"{stamp:%Y-%m-%d %H:%M} UTC", "bot_file": str(source),
        "cause": cause, "cause_sentence": ps.CAUSES[cause], "evidence": evidence, "tolerance": args.tolerance,
        "newest": {"pages": str(kept_new), "saved": saved_on(newest), "parsed": parsed_new, "result": str(case_dir / "newest")},
        "healthy": {"pages": str(kept_old), "saved": saved_on(healthy), "parsed": parsed_old, "result": str(case_dir / "healthy")} if healthy else None,
        "pages_compared": len(compared["pages"]), "pages_changed": changed, "pages_left_out": compared["left_out"],
        "code_mentions": len(mentions), "code_mentions_missing": len(gone),
        "commands": {"replay": f"python -m src.bots.replay --bot {bot} --base origin/main --pages \"{kept_new}\"",
                     "test": f"python \"{test_path}\"",
                     "check": f"python -m src.bots.repair --check {bot}" + (f" --out \"{case_dir}\"" if args.out else "")},
    }
    (case_dir / "structure_diff.json").write_text(json.dumps({
        "note": "Shape only: tag, class, id, attribute, field, header and key names, types and counts. No page text. "
                "Best effort; see src/bots/_page_shape.py for what is and is not read.",
        "pages": [{"page": p["label"], "file": p["file"], "changed": p["changed"],
                   "before": ps.public(p["before"]), "now": ps.public(p["now"])} for p in compared["pages"]],
        "pages_left_out": compared["left_out"],
        "code_mentions": [{"how": m["how"], "text": m["text"], "lines": m["lines"], "before": before, "now": now}
                          for m, (before, now) in zip(mentions, compared["totals"])],
    }, indent=1, ensure_ascii=False), encoding="utf-8")
    (case_dir / "case.json").write_text(json.dumps(case, indent=1, ensure_ascii=False), encoding="utf-8")
    (case_dir / "CASE.txt").write_text(case_text(case, gone, source), encoding="utf-8")
    test_path.write_text(SKELETON.format(
        bot=bot, path=test_path.as_posix(), root=str(root), newest=str(kept_new), min_rows=need,
        why=f"the healthy pages read {parsed_old['rows']} rows; {args.tolerance:.0%} under is allowed" if parsed_old else "no healthy pages to count",
        fields=sorted(parsed_old["fields"]) if parsed_old else []), encoding="utf-8")

    def line(label: str, capture: Path, got: Dict[str, Any]) -> str:
        return (f"{label}: saved {saved_on(capture)}, {got['answered']} saved responses, {got['rows']} rows, "
                f"{got['filled_per_row']} fields filled per row, " + (f"stopped with {got['error']}" if got["error"] else "no error")
                + (f", {got['gaps']} pages not saved" if got["gaps"] else ""))

    print(bot)
    print(line("newest pages", newest, parsed_new))
    print(line("last healthy pages", healthy, parsed_old) if healthy else
          f"last healthy pages: none saved ({len(older)} older captures tried)")
    if not healthy:
        print(f"  the weekly capture may have stored healthy pages. Bring them here, then run this again: {FETCH.format(bot=bot)}")
    print(f"shape: {len(compared['pages'])} pages compared, {changed} changed"
          + (f", {compared['left_out']} left out" if compared["left_out"] else "")
          + f"; {len(gone)} of {len(mentions)} things the code names are not on the newest pages (best effort)")
    print(f"likely cause: {ps.CAUSES[cause]}")
    print(f"case folder, on this machine only, never commit it: {case_dir}")
    return 0


# ── The gate ────────────────────────────────────────────────────────────────


def judge(label: str, got: Dict[str, Any], need: int, fields: Sequence[str]) -> List[str]:
    """Why one parser run does not pass. Empty when it does."""
    out = []
    if got["error"]:
        out.append(f"{label}: the parser stopped with {got['error']}")
    if got["gaps"]:
        out.append(f"{label}: the parser asked for {got['gaps']} pages that were not saved")
    if got["refused"]:
        out.append(f"{label}: the parser tried something replay blocks ({', '.join(got['refused'])})")
    if got["rows"] < need:
        out.append(f"{label}: {got['rows']} rows, {need} needed")
    empty = [f for f in fields if not got["fields"].get(f)]
    if empty:
        out.append(f"{label}: {len(empty)} fields that used to be filled are empty in every row: "
                   + ", ".join(sorted({replay.shown_field(f) for f in empty})))
    return out


def latest_case(bot: str, out: Optional[str]) -> Path:
    if out:
        folder = Path(out).resolve()
    else:
        folders = sorted(p for p in (store.HOME / "repair").glob(f"{bot}-*") if store.CAPTURE_NAME.match(p.name[len(bot) + 1:]))
        folder = folders[-1] if folders else None
    if folder is None or not (folder / "case.json").is_file():
        raise SystemExit(f"no repair case for {bot}. Write one first with: python -m src.bots.repair {bot}")
    return folder


def check(args: argparse.Namespace, root: Path = REPO) -> int:
    bot = args.bot
    case_dir = latest_case(bot, args.out)
    case = json.loads((case_dir / "case.json").read_text(encoding="utf-8"))
    if case.get("bot") != bot:
        raise SystemExit("that case is for another bot")
    newest = Path(case["newest"]["pages"])
    fresh = [p for p in captures_of(bot) if p.name > newest.name]
    if fresh:
        newest = fresh[-1]            # pages saved after the case was written are the newest now
    healthy = case["healthy"]
    tolerance = case["tolerance"] if args.tolerance is None else args.tolerance
    results = case_dir / f"check-{datetime.now(timezone.utc).strftime(store.STAMP)}-{os.getpid()}"
    print(f"{bot}, case written {case['written']}")
    if not newest.is_dir():
        print("NOT A COMPLETE CHECK: the newest saved pages of this case are gone. Write a new case.")
        return 2

    base = healthy["parsed"]["rows"] if healthy else args.rows
    need = max(1, math.ceil(base * (1 - tolerance))) if base else 1
    fields = sorted(healthy["parsed"]["fields"]) if healthy else []
    got_new = parse(bot, newest, results / "newest", root, args.set)
    failures = judge("newest pages", got_new, need, fields)
    print(f"newest pages, saved {saved_on(newest)}: {got_new['rows']} rows, {need} needed ({base or 'no'} healthy rows, {tolerance:.0%} under allowed)")
    incomplete = []
    if healthy and Path(healthy["pages"]).is_dir():
        got_old = parse(bot, Path(healthy["pages"]), results / "healthy", root, args.set)
        failures += judge("last healthy pages", got_old, need, fields)
        print(f"last healthy pages, saved {healthy['saved']}: {got_old['rows']} rows, {need} needed")
    elif healthy:
        incomplete.append("the healthy pages of this case are gone, so the old layout was not replayed")
    else:
        incomplete.append("no healthy pages were saved, so nothing shows the fix still reads what the old code read"
                          + ("" if args.rows else "; give the normal row count from the alert with --rows to judge the newest pages by it"))
    (results / "check.json").write_text(json.dumps({"failures": failures, "incomplete": incomplete, "needed_rows": need}, indent=1), encoding="utf-8")
    for failure in failures:
        print(f"  {failure}")
    if failures:
        print("FAILED. Do not run this bot live.")
        return 1
    if incomplete:
        print("NOT A COMPLETE CHECK: " + "; ".join(incomplete) + ".")
        print(f"The newest pages read {got_new['rows']} rows with no error. A person decides whether that is enough.")
        return 2
    print(f"PASSED: both sets of pages parse, with every field the healthy pages filled. Details, on this machine only: {results}")
    return 0


def main(argv: Optional[List[str]] = None, root: Path = REPO) -> int:
    parser = argparse.ArgumentParser(prog="python -m src.bots.repair", description="Write a private repair case for a bot, or check a fix.")
    parser.add_argument("bot", help="the bot_source named in the alert")
    parser.add_argument("--check", action="store_true", help="after a fix: replay the saved pages and pass or fail")
    parser.add_argument("--pages", help="capture folder to treat as the newest (default: the newest for this bot)")
    parser.add_argument("--healthy", help="capture folder to treat as the last healthy one (default: found by replaying older ones)")
    parser.add_argument("--out", help="case folder (default: a new one under data/page_replay/repair/). Must be outside git")
    parser.add_argument("--tolerance", type=float, help=f"share of the healthy row count a fix may fall short by (default {TOLERANCE})")
    parser.add_argument("--rows", type=int, help="with --check and no healthy pages: the normal row count from the alert")
    parser.add_argument("--set", action="append", default=[], metavar="NAME=VALUE", help="a non-secret setting the bot needs")
    args = parser.parse_args(argv)
    if public_job():
        raise SystemExit("repair runs on your own machine: this job's files and log are public")
    if not re.fullmatch(r"[a-z0-9_]+", args.bot):
        raise SystemExit("give a bot name such as brock_scott_trustee")
    if args.tolerance is not None and not 0 <= args.tolerance < 1:
        raise SystemExit("--tolerance is a share between 0 and 1")
    replay.child_env(args.set)            # refuse a secret in --set before anything is written
    if args.check:
        return check(args, root)
    args.tolerance = TOLERANCE if args.tolerance is None else args.tolerance
    return build(args, root)


if __name__ == "__main__":
    sys.exit(main())
