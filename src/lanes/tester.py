"""Test a lane: read a public feed's counts and a small sample, score it
against the fixed questions, and say kill, test with 20 calls, or build.

  python -m src.lanes.tester src/lanes/specs/plan_review_jobs.json --offline tests/fixtures/lanes/plan_review_jobs.json
  python -m src.lanes.tester <spec file> [--out DIR]

With --offline the rows come from a saved file and nothing touches the
network. Without it the spec's feed is read politely (see readers.py).

Writes scorecard.json, summary.txt and sample_rows.json to --out, which
defaults to C:/code/reports/lane-tests/<name>-<date>/ and may never be inside
this repository: the sample holds real rows and the repository is public.
The console gets counts and the spec's own words, never a row.

Nothing is scheduled and nothing is written to the database. A feed that
cannot be read gives "not read", never a verdict.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import date
from pathlib import Path
from typing import Any, Callable, Optional, Sequence

from src.bots._public_job import public_job

from . import readers, score
from .spec import SpecError, load

ROOT = Path(__file__).resolve().parents[2]
REPORTS = Path("C:/code/reports/lane-tests")


def _inside(path: Path, parent: Path) -> bool:
    try:
        path.resolve().relative_to(parent.resolve())
        return True
    except ValueError:
        return False


def _write(path: Path, text: str) -> None:
    # Temp file then replace, so a half-written report is never read.
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


def run(argv: Optional[Sequence[str]] = None, today: Optional[date] = None, reader: Any = None,
        say: Callable[[str], None] = print, root: Path = ROOT) -> int:
    parser = argparse.ArgumentParser(prog="python -m src.lanes.tester", description="Score one lane spec.")
    parser.add_argument("spec", help="lane spec, a JSON file")
    parser.add_argument("--out", help="folder for the report (default: %s/<name>-<date>/)" % REPORTS.as_posix())
    parser.add_argument("--offline", metavar="FIXTURE", help="score rows from this CSV or JSON file; no network")
    args = parser.parse_args(argv)
    today = today or date.today()

    if public_job():
        say("Not run: job logs are public. Run this on your own machine.")
        return 2
    try:
        spec = load(Path(args.spec))
    except SpecError as exc:
        say(f"Spec not usable: {exc}")
        return 2
    out = Path(args.out) if args.out else REPORTS / f"{spec['name']}-{today.isoformat()}"
    if _inside(out, root):
        say("Not run: --out is inside the repository, which is public. Pick a folder outside it.")
        return 2

    try:
        if args.offline:
            pull = readers.file_pull(spec, today, Path(args.offline))
            source_note = "Offline: rows from a saved file, not the live feed."
        else:
            pull = readers.pull(spec, today, Path(args.spec).resolve().parent, reader)
            source_note = (f"Live feed, {pull['requests']} requests." if "requests" in pull
                           else "Rows from the local file named in the spec.")
    except readers.LaneReadError as exc:
        # No verdict from a feed that was not read: absence is not an answer.
        say(f"Feed not read on {today.isoformat()}: {exc}")
        say("No verdict.")
        return 3

    card = score.scorecard(spec, score.measure(pull, spec, today))
    card["read_on"], card["source_note"] = today.isoformat(), source_note
    text = score.summary_text(card, today.isoformat(), source_note)

    out.mkdir(parents=True, exist_ok=True)
    _write(out / "scorecard.json", json.dumps(card, indent=2, default=str) + "\n")
    _write(out / "summary.txt", text)
    _write(out / "sample_rows.json", json.dumps(pull.get("sample") or [], indent=1, default=str) + "\n")
    say(text)
    say(f"Report folder: {out.as_posix()} (sample rows stay there)")
    return 0


if __name__ == "__main__":
    sys.exit(run())
