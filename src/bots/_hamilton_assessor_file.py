"""Rows of Hamilton County's assessor export, with or without its header line.

The county's 2026-12-19 export is the usual file with the header row missing.
Read with csv.DictReader it yields no known column, so every reader treated
the county as down. COLUMNS is the header of the 2026-10-31 export; 169,963
parcels appear in both files, the appraised value agrees in every one and the
address in all but 67, so the order is unchanged.

A file with no header is read by position only when its first rows still look
like that layout. Anything else raises LayoutChanged: a moved column must
stop the read, never put one field's value under another's name.

load_export keeps the last readable export (FALCO_SOURCE_COPY_DIR) and falls
back to it, under its own date, when today's cannot be read. That suits a
parcel roll, which changes slowly. It must never be used for a sale or
delinquency list, where an old copy would show a paid or cancelled case.
"""

from __future__ import annotations

import csv
import hashlib
import io
import itertools
import json
import os
import re
import zipfile
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from pathlib import Path
from typing import Dict, Iterator, List, NamedTuple, Optional

COLUMNS = (
    "GISLINK,OWNER_NAME_1,OWNER_NAME_2,OWNER_NAME_3,ST_NUM,ST_DIR_PFX,ST_NAME,ST_TYPE_SFX,ST_ADDR_UNIT,"
    "ST_ADDRESS,MAP,GROUP,PARCEL,STATE_GRID,MAIL_ST_NAME,MAIL_UNIT,MAIL_LINE_2,MAIL_CITY,MAIL_STATE,MAIL_ZIP,"
    "LEGAL_DESC,CALC_ACRES,LAND_USE_CODE,LAND_USE_CODE_DESC,NEIGHBORHOOD_CODE,NEIGHBORHOOD_CODE_DESC,"
    "LAND_VALUE,BUILD_VALUE,YARDITEMS_VALUE,APPRAISED_VALUE,ASSESSED_VALUE,DISTRICT,DISTRICT_DESC,ZONING,"
    "ZONING_DESC,PROPERTY_TYPE_CODE,PROPERTY_TYPE_CODE_DESC,EXEMPT_CODE,EXEMPT_CODE_DESC,PLAT_BOOK_1,"
    "PLAT_PAGE_1,PLAT_PG_1,PLAT_LOT_1,"
    + ",".join(f"SALE_{n}_{part}" for n in (1, 2, 3, 4)
               for part in ("DATE", "CONSIDERATION", "BOOK", "PAGE", "TYPE", "CONF"))
    + ",SUBDIVISION_NAME,REFERENCE_NUMBER,CURRENT_USE_CODE,CURRENT_USE_CODE_DESC"
).split(",")
REQUIRED = {"MAP", "GROUP", "PARCEL", "OWNER_NAME_1", "APPRAISED_VALUE"}
SAMPLE_ROWS = 50
_NUMBER = re.compile(r"^\s*\d+(\.\d+)?\s*$")
_DATE = re.compile(r"^(\d\d-\d\d-\d{4})?$")


class LayoutChanged(ValueError):
    """The export is not a layout this reader knows."""


def _fits(row: List[str]) -> bool:
    # The export writes 71 named columns and leaves two empty ones at the end.
    if not len(COLUMNS) <= len(row) <= len(COLUMNS) + 2:
        return False
    r = dict(zip(COLUMNS, row))
    parts = " ".join((r["MAP"] + " " + r["GROUP"] + " " + r["PARCEL"]).split())
    return bool(r["MAP"].strip() and r["PARCEL"].strip()
                and "".join(r["STATE_GRID"].split()) == parts.replace(" ", "")
                and all(_NUMBER.match(r[k]) for k in ("LAND_VALUE", "BUILD_VALUE", "APPRAISED_VALUE", "ASSESSED_VALUE"))
                and _DATE.match(r["SALE_1_DATE"].strip()))


def assessor_rows(content: bytes) -> Iterator[Dict[str, str]]:
    """Each parcel as {column: value}. Raises LayoutChanged, or BadZipFile."""
    archive = zipfile.ZipFile(io.BytesIO(content))
    name = next((n for n in archive.namelist() if n.lower().endswith(".csv")), None)
    if name is None:
        raise LayoutChanged("no CSV in the Hamilton assessor archive")
    with archive.open(name) as stream:
        reader = csv.reader(io.TextIOWrapper(stream, encoding="latin-1", newline=""))
        first = next(reader, None)
        if first is None:
            raise LayoutChanged("the Hamilton assessor file is empty")
        if REQUIRED <= set(first):
            columns, rows = first, reader
        elif len(set(first) & set(COLUMNS)) > len(COLUMNS) / 2:
            missing, new = sorted(REQUIRED - set(first)), sorted(set(first) - set(COLUMNS) - {""})
            raise LayoutChanged(f"Hamilton assessor columns missing: {', '.join(missing)}; new: {', '.join(new[:8]) or 'none'}")
        else:
            sample = [first, *itertools.islice(reader, SAMPLE_ROWS - 1)]
            fitting = sum(_fits(r) for r in sample)
            # A stray malformed parcel is normal; a shifted layout fails nearly every row.
            if not _fits(first) or fitting < 0.9 * len(sample):
                raise LayoutChanged(f"unknown Hamilton assessor layout ({fitting} of {len(sample)} rows fit)")
            columns, rows = COLUMNS, itertools.chain(sample, reader)
        for row in rows:
            if row:
                yield dict(zip(columns, row))


MAX_COPY_AGE = timedelta(days=45)
REFUSED = (401, 403, 429)


class Export(NamedTuple):
    content: Optional[bytes]    # None when there is nothing usable
    stamp: Optional[str]        # the export's own date, also for a saved copy
    problem: Optional[str]      # why today's export was not used
    copied: bool                # content is the saved copy


def _copy_dir() -> Optional[Path]:
    value = (os.environ.get("FALCO_SOURCE_COPY_DIR") or "").strip()
    return Path(value) if value else None


def _saved(now: datetime) -> Optional[dict]:
    folder = _copy_dir()
    try:
        meta = json.loads((folder / "hamilton_assessor.json").read_text(encoding="utf-8"))
        content = (folder / "hamilton_assessor.zip").read_bytes()
        meta["saved_at"] = datetime.fromisoformat(meta["saved_at"])
        if hashlib.sha256(content).hexdigest() != meta["sha256"] or now - meta["saved_at"] > MAX_COPY_AGE:
            return None
        return {**meta, "content": content}
    except (AttributeError, OSError, ValueError, KeyError, TypeError):
        return None


def _keep(content: bytes, stamp: Optional[str], rows: int, now: datetime) -> None:
    folder = _copy_dir()
    if folder is None:
        return
    meta = {"sha256": hashlib.sha256(content).hexdigest(), "stamp": stamp, "rows": rows, "saved_at": now.isoformat()}
    try:
        folder.mkdir(parents=True, exist_ok=True)
        for name, data in (("hamilton_assessor.zip", content), ("hamilton_assessor.json", json.dumps(meta).encode())):
            part = folder / (name + ".part")
            part.write_bytes(data)
            os.replace(part, folder / name)
    except OSError:
        pass    # the copy is a spare; failing to keep one must not stop the read


def load_export(res, now: Optional[datetime] = None) -> Export:
    """Today's export from a fetch response, or the saved copy when it cannot
    be read. A refusal by the county is a stop, so no copy is used for one."""
    now = now or datetime.now(timezone.utc)
    status = getattr(res, "status_code", None)
    if status in REFUSED:
        return Export(None, None, f"http_{status}", False)
    saved = _saved(now)
    if status != 200:
        problem = f"http_{status}" if status else "no_response"
    else:
        try:
            rows = sum(1 for _ in assessor_rows(res.content))
            # A cut-off file would read as parcels leaving the roll.
            if saved and rows < 0.8 * saved["rows"]:
                problem = f"incomplete: {rows} parcels, {saved['rows']} in the last good file"
            else:
                headers = getattr(res, "headers", None) or {}
                stamp = headers.get("Last-Modified") or headers.get("ETag")
                if not saved or saved["sha256"] != hashlib.sha256(res.content).hexdigest():
                    _keep(res.content, headers.get("Last-Modified"), rows, now)
                return Export(res.content, stamp, None, False)
        except LayoutChanged as exc:
            problem = f"layout_changed: {exc}"
        except (zipfile.BadZipFile, csv.Error, EOFError) as exc:
            problem = f"unreadable: {type(exc).__name__}"
    if saved:
        return Export(saved["content"], saved["stamp"] or format_datetime(saved["saved_at"]), problem, True)
    return Export(None, None, problem, False)
