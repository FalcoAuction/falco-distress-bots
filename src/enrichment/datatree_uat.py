"""Isolated, internal-only DataTree evaluation. Never imported by the scheduler.

Preview: python -m src.enrichment.datatree_uat cohort.json --output <private-dir>
Execute additionally requires --execute and DATATREE_UAT_CLIENT_ID/SECRET.
Responses and a durable request ledger belong outside Git, not in the CRM.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import uuid

import requests

UAT = "https://dtapiuat.datatree.com"
PRODUCT = "PropertyDetailReport"
# Conservative operational cutoff from the 30-day provisioning email. The signed
# agreement says 60 days; do not silently extend access based on that discrepancy.
ACCESS_END = date(2027, 1, 2)
DELETE_BY = "2027-01-17"
MAX_PROPERTIES = 5


class PilotBlocked(RuntimeError):
    """Safe-to-display error; never includes response bodies or credentials."""


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def parcel_key(value):
    # Do not discard leading zeroes or guess alternate parcel formats.
    return re.sub(r"[\s.-]", "", str(value or "")).upper()


def fingerprint(path, body):
    return hashlib.sha256(canonical([path, body]).encode()).hexdigest()


def validate_cohort(cohort, minimum=MAX_PROPERTIES, maximum=MAX_PROPERTIES):
    if not isinstance(cohort, list) or not minimum <= len(cohort) <= maximum:
        raise PilotBlocked("Exactly five explicit control properties are required"
                           if minimum == maximum == MAX_PROPERTIES else
                           "Cohort size is outside the allowed range")
    ids, parcels = set(), set()
    for row in cohort:
        if not isinstance(row, dict):
            raise PilotBlocked("Each cohort entry must be an object")
        for field in ("id", "apn", "county_fips", "expected_owner", "purpose"):
            if not isinstance(row.get(field), str) or not row[field].strip():
                raise PilotBlocked("Missing cohort identity field: " + field)
        try:
            uuid.UUID(row["id"])
        except ValueError:
            raise PilotBlocked("Invalid baseline record ID") from None
        if not re.fullmatch(r"47\d{3}", row["county_fips"]):
            raise PilotBlocked("Pilot is restricted to Tennessee counties")
        key = (row["county_fips"], parcel_key(row["apn"]))
        if not key[1] or row["id"] in ids or key in parcels:
            raise PilotBlocked("Duplicate or empty cohort identity")
        ids.add(row["id"])
        parcels.add(key)
    return cohort


def report_request(row):
    return {"ProductNames": [PRODUCT], "SearchType": "APN", "APNDetail": {
        "Apn": row["apn"], "StateFips": 47, "CountyFips": int(row["county_fips"])}}


def assess(row, response):
    """Compare evidence only. A match never grants authority or clears a hold."""
    result = {"id": row["id"], "purpose": row["purpose"],
              "qualification": "unchanged_internal_evaluation_only",
              "production_write": False, "status": "unusable_response"}
    if not isinstance(response, dict):
        return result
    reports = response.get("Reports")
    if response.get("LitePropertyList") or not isinstance(reports, list) or len(reports) != 1:
        result["status"] = "ambiguous_or_missing_report"
        return result
    report = reports[0]
    if not isinstance(report, dict) or report.get("ReportName") != PRODUCT:
        result["status"] = "unexpected_product"
        return result
    if report.get("ReportStatus") != "Ready":
        result["status"] = "report_not_ready"
        return result
    data = report.get("Data")
    if not isinstance(data, dict):
        return result
    def obj(value):
        return value if isinstance(value, dict) else {}
    subject = obj(data.get("SubjectProperty"))
    situs = obj(subject.get("SitusAddress"))
    location = obj(data.get("LocationInformation"))
    # Both returned identifiers, when present, must agree with the baseline.
    apns = [v for v in (situs.get("APN"), location.get("APN")) if v]
    try:
        county = str(int(location.get("CountyFips", ""))).zfill(5)
    except (ValueError, TypeError):
        county = ""
    if not apns or county != row["county_fips"] or any(
            parcel_key(v) != parcel_key(row["apn"]) for v in apns):
        result["status"] = "parcel_or_county_conflict"
        return result
    unit = str(obj(subject.get("ParsedStreetAddress")).get("ApartmentOrUnit") or "").strip().upper()
    if unit != str(row.get("unit") or "").strip().upper():
        result["status"] = "unit_conflict"
        return result
    owner = str(obj(data.get("OwnerInformation")).get("OwnerNames") or "").strip()
    normalize_owner = lambda v: re.sub(r"[^A-Z0-9]", "", v.upper())
    owner_match = bool(owner) and normalize_owner(owner) == normalize_owner(row["expected_owner"])
    result.update(status="parcel_confirmed" if owner_match else "owner_needs_review",
                  parcel_match=True, owner_exact_match=owner_match,
                  value_review="assessor_values_are_not_avm_or_payoff",
                  remaining=["current_event", "signing_authority", "availability",
                             "current_payoff", "seller_willingness"])
    return result


class UatClient:
    COHORT_MIN = COHORT_MAX = MAX_PROPERTIES
    RESULT_MESSAGES = ()
    TIMEOUT = (10, 45)

    def __init__(self, output, cohort, client_id, secret, *, session=None, today=None):
        validate_cohort(cohort, self.COHORT_MIN, self.COHORT_MAX)
        self.today = today or datetime.now(timezone.utc).date()
        if self.today >= ACCESS_END:
            raise PilotBlocked("Conservative UAT access window ended; obtain written extension")
        try:
            uuid.UUID(client_id)
        except (ValueError, TypeError, AttributeError):
            raise PilotBlocked("Missing or invalid UAT client ID") from None
        # Reject an email's prose delivery note before making a request.
        if not secret or len(secret) < 16 or any(c.isspace() for c in secret):
            raise PilotBlocked("Missing or malformed separately delivered UAT secret")
        self.client_id, self.secret = client_id, secret
        self.session = session or requests.Session()
        # Do not let environment proxies silently receive the credential.
        self.session.trust_env = False
        self.token = None
        self.cohort = cohort
        self.allowed = {canonical(report_request(row)) for row in cohort}
        self.output = Path(output).resolve()
        repo = Path(__file__).resolve().parents[2]
        if self.output == repo or repo in self.output.parents or any(
                (parent / ".git").exists() for parent in (self.output, *self.output.parents)):
            raise PilotBlocked("Evaluation output must be outside the Git checkout")
        self.output.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.output / "uat-ledger.sqlite", timeout=10)
        self.db.execute("CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        self.db.execute("CREATE TABLE IF NOT EXISTS requests (fingerprint TEXT PRIMARY KEY, "
                        "product TEXT NOT NULL, status TEXT NOT NULL, response TEXT, created_at TEXT NOT NULL)")
        cohort_hash = hashlib.sha256(canonical(cohort).encode()).hexdigest()
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO metadata VALUES ('cohort', ?)", (cohort_hash,))
            self.db.execute("INSERT OR IGNORE INTO metadata VALUES ('delete_by', ?)", (DELETE_BY,))
        if self.db.execute("SELECT value FROM metadata WHERE key='cohort'").fetchone()[0] != cohort_hash:
            self.db.close()
            raise PilotBlocked("Ledger belongs to a different cohort; do not reset pilot usage")

    def close(self):
        self.token = self.secret = ""
        self.db.close()
        self.session.close()

    def _post(self, path, body, *, authenticate=False):
        if datetime.now(timezone.utc).date() >= ACCESS_END:
            raise PilotBlocked("UAT access window ended")
        headers = {"Accept": "application/json", "Content-Type": "application/json",
                   "User-Agent": "FALCO-research/1.0 (+falco.llc)"}
        if not authenticate:
            if not self.token:
                raise PilotBlocked("Authenticate before requesting data")
            headers["Authorization"] = "Bearer " + self.token
        try:
            response = self.session.post(UAT + path, params={"Ver": "1.0"},
                                         json=body, headers=headers, timeout=self.TIMEOUT,
                                         allow_redirects=False)
        except requests.RequestException:
            raise PilotBlocked("UAT transport failure; no automatic retry") from None
        if response.status_code == 400 and self.RESULT_MESSAGES:
            # The vendor answers "nothing found" with HTTP 400; that is a result.
            try:
                message = response.json().get("Message")
            except (ValueError, AttributeError):
                message = None
            if message in self.RESULT_MESSAGES:
                return {"NoMatch": message}
        if response.status_code != 200:
            raise PilotBlocked("UAT HTTP " + str(response.status_code) + "; no automatic retry")
        try:
            return response.json()
        except ValueError:
            raise PilotBlocked("UAT returned invalid JSON; no automatic retry") from None

    def authenticate(self):
        token = self._post("/api/Login/AuthenticateClient", {
            "ClientId": self.client_id, "ClientSecretKey": self.secret}, authenticate=True)
        if not isinstance(token, str) or token.count(".") != 2 or any(c.isspace() for c in token):
            raise PilotBlocked("Unexpected authentication response")
        self.token = token

    def _once(self, path, body, product, limit):
        if datetime.now(timezone.utc).date() >= ACCESS_END:
            raise PilotBlocked("UAT access window ended; cached results remain restricted")
        fp = fingerprint(path, body)
        # Reserve before the request; an interrupted/uncertain request cannot be
        # repeated automatically, even by a second process or after restart.
        self.db.execute("BEGIN IMMEDIATE")
        try:
            previous = self.db.execute("SELECT status,response FROM requests WHERE fingerprint=?",
                                       (fp,)).fetchone()
            if previous:
                self.db.commit()
                if previous[0] == "complete":
                    return json.loads(previous[1])
                raise PilotBlocked("Prior request unresolved or failed; manual reconciliation required")
            used = self.db.execute("SELECT count(*) FROM requests WHERE product=?", (product,)).fetchone()[0]
            if used >= limit:
                raise PilotBlocked("Local pilot request cap reached")
            self.db.execute("INSERT INTO requests VALUES (?,?, 'reserved', NULL, ?)",
                            (fp, product, datetime.now(timezone.utc).isoformat()))
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise
        try:
            result = self._post(path, body)
        except PilotBlocked:
            with self.db:
                self.db.execute("UPDATE requests SET status='failed' WHERE fingerprint=?", (fp,))
            raise
        with self.db:
            self.db.execute("UPDATE requests SET status='complete',response=? WHERE fingerprint=?",
                            (canonical(result), fp))
        return result

    def coverage(self):
        return self._once("/api/Report/GetDataCoverage", {"StateFips": "47"}, "coverage", 1)

    def property_detail(self, row):
        body = report_request(row)
        if canonical(body) not in self.allowed or row not in self.cohort:
            raise PilotBlocked("Property is outside the five-case cohort")
        return self._once("/api/Report/GetReport", body, PRODUCT, MAX_PROPERTIES)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cohort", type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args()
    cohort = validate_cohort(json.loads(args.cohort.read_text(encoding="utf-8")))
    if not args.execute:
        print(canonical({"mode": "preview", "properties": len(cohort),
                         "maximum_property_requests": MAX_PROPERTIES,
                         "production_writes": False, "access_end": ACCESS_END.isoformat(),
                         "conservative_delete_by": DELETE_BY}))
        return
    client = UatClient(args.output, cohort, os.getenv("DATATREE_UAT_CLIENT_ID", ""),
                       os.getenv("DATATREE_UAT_CLIENT_SECRET", ""))
    try:
        client.authenticate()
        client.coverage()
        # Coverage is advisory; never claim it proves a particular parcel exists.
        results = [assess(row, client.property_detail(row)) for row in cohort]
        target = client.output / "evaluation.json"
        temp = target.with_suffix(".tmp")
        temp.write_text(json.dumps({"mode": "internal_evaluation_only", "results": results,
                                    "delete_by": DELETE_BY}, indent=2), encoding="utf-8")
        temp.replace(target)
        print(canonical({"mode": "internal_evaluation_only", "cases": len(results),
                         "production_writes": False}))
    finally:
        client.close()


if __name__ == "__main__":
    try:
        main()
    except PilotBlocked as exc:
        raise SystemExit(str(exc)) from None
