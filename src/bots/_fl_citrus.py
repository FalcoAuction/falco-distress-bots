"""Pure parser for Citrus Clerk's public Case/Party CSV bulk export.

Observed 2026-12-01. Generic real-property disputes, evictions and closed
cases are not foreclosure leads. Retain no birth dates or ID numbers.
"""
from __future__ import annotations

import csv
import io
import re
import zipfile
from datetime import date

from ._fl_clerk import civil_case, probate_case

MAX_EXPORT = 25 * 1024 * 1024
CASE_FIELDS = {"UniformCaseNumber", "CaseType", "FileDate", "CaseStatus"}
PARTY_FIELDS = {"UniformCaseNumber", "Description", "FirstName", "LastName", "ActiveAddress"}


def case_type(value):
    text = re.sub(r"\s+", " ", value.strip().upper())
    for prefix, occupancy in (("COMML MTG FORECL", "Commercial"),
                               ("NON-HOMESTEAD FC", "NonHomestead"),
                               ("HOMESTEAD FC", "Homestead")):
        if text.startswith(prefix):
            return "Mortgage Foreclosure - " + occupancy
    return {"FORMAL": "Formal Administration", "ANCILLARY": "Ancillary Administration",
            "SUMMARY 1,000.01 OR MORE": "Summary Administration Greater than $1,000"}.get(text)


def read_export(content):
    """Reject schema drift and unsafe archives, including duplicate members."""
    if len(content) > MAX_EXPORT:
        raise ValueError("Citrus export exceeds size limit")
    with zipfile.ZipFile(io.BytesIO(content)) as archive:
        members = archive.infolist()
        expected = {"export_Case.csv": CASE_FIELDS, "export_Party.csv": PARTY_FIELDS}
        if len(members) != 2 or {m.filename for m in members} != set(expected):
            raise ValueError("Citrus export must contain exactly Case and Party CSVs")
        if sum(m.file_size for m in members) > MAX_EXPORT or any(m.flag_bits & 1 for m in members):
            raise ValueError("Citrus export is oversized or encrypted")
        data = {}
        for member in members:
            reader = csv.DictReader(io.StringIO(archive.read(member).decode("utf-8-sig")))
            if not expected[member.filename].issubset(reader.fieldnames or []):
                raise ValueError("Citrus CSV schema changed: " + member.filename)
            data[member.filename] = list(reader)
    return parse_cases(data["export_Case.csv"], data["export_Party.csv"])


def parse_cases(cases, parties):
    grouped = {}
    for p in parties:
        grouped.setdefault(p.get("UniformCaseNumber", "").strip(), []).append(p)
    result = {}
    for c in cases:
        cn = c.get("UniformCaseNumber", "").strip()
        original_type = c.get("CaseType", "").strip()
        kind = case_type(original_type)
        if not cn or not kind or c.get("CaseStatus", "").strip().upper() != "OPEN":
            continue
        filed = c.get("FileDate", "").strip()[:10]
        date.fromisoformat(filed)  # malformed dates must not silently become current
        rows = []
        for p in grouped.get(cn, []):
            role = p.get("Description", "").strip()
            role = {"Personal Rep": "Personal Representative"}.get(role, role)
            rows.append({"CaseNumber": cn, "CaseTypeDescription": kind, "FilingDate": filed,
                         "PartyType": role, "FirstName": p.get("FirstName", ""),
                         "MiddleName": p.get("MiddleName", ""), "LastName/CompanyName": p.get("LastName", ""),
                         "PartyAddress": p.get("ActiveAddress", "")})
        if not rows:
            continue
        parsed = probate_case(cn, rows) if kind.endswith("Administration") or kind.startswith("Summary") else civil_case(cn, rows)
        if parsed:
            parsed.update(citrus_case_type=original_type, case_status="OPEN")
            result[cn] = parsed
    return list(result.values())
