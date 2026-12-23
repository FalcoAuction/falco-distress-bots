"""Rows of Hamilton County's assessor export, with or without its header line.

The county's 2026-12-19 export is the usual file with the header row missing.
Read with csv.DictReader it yields no known column, so every reader treated
the county as down. COLUMNS is the header of the 2026-10-31 export; 169,963
parcels appear in both files, the appraised value agrees in every one and the
address in all but 67, so the order is unchanged.

A file with no header is read by position only when its first rows still look
like that layout. Anything else raises LayoutChanged: a moved column must
stop the read, never put one field's value under another's name.
"""

from __future__ import annotations

import csv
import io
import itertools
import re
import zipfile
from typing import Dict, Iterator, List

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
