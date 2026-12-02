"""Miami-Dade's 2026 advertised real-property tax list, pure parsing.

The county-published PDF has three columns. Earlier tax years are appended
to the nine-digit advertisement number on its final pages. An advertised
balance is historical and includes costs; it is never a current payoff.
"""
from __future__ import annotations

import io
import re
from decimal import Decimal

PUBLICATION_DATE = "2026-05-20"
DEFAULT_TAX_YEAR = 2025
MAX_PDF_BYTES = 12 * 1024 * 1024
# Verified against the rendered source page 27: 000011544 is immediately
# followed by 000011546. This is a published omission, not an extraction gap.
PUBLISHED_MISSING_ADS = frozenset({11545})
LAST_ADVERTISEMENT = 39394
ROW = re.compile(
    r"^(?P<advertisement>\d{9})(?P<year>20\d{2})?\s+"
    r"(?P<municipality>\d{2})\s+(?P<parcel>(?:\d\s*){11})"
    r"(?P<owner>.+?)\.{2,}\s*(?P<suffix>[^$]*?)\$(?P<amount>[\d,]+\.\d{2})\s*$"
)
OWNERLESS_ROW = re.compile(
    r"^(?P<advertisement>\d{9})(?P<year>20\d{2})?\s+"
    r"(?P<municipality>\d{2})\s+(?P<parcel>\d{11})\s+\$(?P<amount>[\d,]+\.\d{2})\s*$"
)
IMPROVEMENT_LIEN = re.compile(r"^(?P<advertisement>\d{9})\s+IL\s+.+?\$(?P<amount>[\d,]+\.\d{2})\s*$")


def parse_column(text: str, *, page: int, column: int):
    """Parse one isolated column. Refuse changed/truncated record lines."""
    rows = []
    pending = ""
    for line in text.splitlines():
        line = line.strip()
        if re.match(r"^\d{9}", line):
            if pending:
                raise ValueError(f"Truncated Miami-Dade tax entry on page {page}, column {column}")
            pending = line
        elif pending:
            pending += " " + line  # a few source amounts wrap to their own line
        else:
            continue  # publication title, municipality heading or page number
        if "$" not in pending:
            continue
        special = IMPROVEMENT_LIEN.fullmatch(pending)
        if special:
            # Separate publication section, not an ordinary thirteen-digit
            # real-property tax account. Count its ad, do not stage it as tax.
            rows.append({"advertisement": special["advertisement"], "record_type": "improvement_lien",
                         "page": page, "column": column})
            pending = ""
            continue
        match = ROW.fullmatch(pending) or OWNERLESS_ROW.fullmatch(pending)
        if not match:
            raise ValueError(f"Unparsed Miami-Dade tax entry on page {page}, column {column}")
        g = match.groupdict()
        year = int(g["year"] or DEFAULT_TAX_YEAR)
        if not 2000 <= year <= DEFAULT_TAX_YEAR:
            raise ValueError("Unexpected tax year in fixed 2026 notice")
        rows.append({"advertisement": g["advertisement"], "tax_year": year,
                     "record_type": "real_property_tax",
                     "parcel_id": g["municipality"] + re.sub(r"\s", "", g["parcel"]),
                     "listed_owner": re.sub(r"\s+", " ", (g.get("owner") or "") + " " + (g.get("suffix") or "")).strip() or None,
                     "advertised_amount": float(Decimal(g["amount"].replace(",", ""))),
                     "page": page, "column": column})
        pending = ""
    if pending:
        raise ValueError(f"Truncated Miami-Dade tax entry on page {page}, column {column}")
    return rows


def parse_pdf(content: bytes, *, expected_last_ad: int = LAST_ADVERTISEMENT):
    """Read the fixed 2026 publication and verify every numbered entry.

    Bounds follow the observed 900-point page with column starts at x=36,
    316 and 596. Equal thirds cut the third column's advertisement numbers.
    Reject a changed page geometry rather than silently losing records.
    """
    import pdfplumber

    if not content.startswith(b"%PDF") or len(content) > MAX_PDF_BYTES:
        raise ValueError("Invalid or oversized Miami-Dade tax PDF")
    records = {}
    advertisements = set()
    with pdfplumber.open(io.BytesIO(content)) as pdf:
        if not 2 <= len(pdf.pages) <= 100:
            raise ValueError("Unexpected Miami-Dade publication page count")
        cover = pdf.pages[0].extract_text() or ""
        if "MAY 13, 20 & 27, 2026" not in cover or "2025 Tax Certificate Sale" not in cover:
            raise ValueError("Miami-Dade publication version changed; review before collecting")
        for n, page in enumerate(pdf.pages[1:], 2):
            if abs(page.width - 900) > 1 or abs(page.height - 1584) > 1:
                raise ValueError("Miami-Dade tax PDF layout changed")
            for column, (left, right) in enumerate(((28, 310), (310, 590), (590, 890)), 1):
                text = page.crop((left, 0, right, page.height)).extract_text(x_tolerance=1) or ""
                for row in parse_column(text, page=n, column=column):
                    ad = row["advertisement"]
                    if ad in advertisements:
                        raise ValueError("Duplicate Miami-Dade advertisement number")
                    advertisements.add(ad)
                    if row["record_type"] != "real_property_tax":
                        continue
                    key = (row["tax_year"], row["parcel_id"])
                    if key in records and records[key]["advertised_amount"] != row["advertised_amount"]:
                        raise ValueError("Conflicting Miami-Dade tax balances for one year/parcel")
                    records[key] = row
            page.close()
    numbers = set(map(int, advertisements))
    missing = set(range(1, expected_last_ad + 1)) - numbers
    if not numbers or max(numbers) != expected_last_ad or missing - PUBLISHED_MISSING_ADS:
        raise ValueError("Miami-Dade advertisement sequence has gaps; review PDF parsing")
    return sorted(records.values(), key=lambda r: (-r["advertised_amount"], r["tax_year"], r["parcel_id"]))
