"""Internal-only DataTree fill-rate benchmark. Never imported by the scheduler.

DataTree is the answer key here, not a data source: responses stay in a private
directory outside Git and nothing is written to the CRM or staging.

  cohort  python -m src.enrichment.datatree_benchmark cohort <snapshot.json> --out <cohort.json>
  run     python -m src.enrichment.datatree_benchmark run <cohort.json> --output <private-dir>
          (preview only; add --execute and --credentials <file> to call UAT)
  score   python -m src.enrichment.datatree_benchmark score <cohort.json> --output <private-dir>
"""
from __future__ import annotations

import argparse
import base64
import collections
import csv
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import time

from .datatree_uat import (
    DELETE_BY, PRODUCT, PilotBlocked, UatClient, assess, canonical, fingerprint,
    parcel_key, report_request, validate_cohort,
)

MAX_COHORT = 100
DEFAULT_BATCH = 15
REPORT_PATH = "/api/Report/GetReport"
EXPORT_PATH = "/api/Report/ExportReport"
NO_MATCH = "No matching property found."
# Request shapes below are the ones the vendor console accepted on 2026-12-07.
CORE = ["TotalViewReport", "EnhancedTransactionHistoryReport", "ForeclosureReport",
        "PropertyListingReport", "PropertyStatusIndicator", "SalesComparables"]
DOCUMENTS = ["LastTransferDocument", "LastFinanceDocument"]
# Lanes and how many cohort seats each gets at the default size of 75.
LANE_SHARE = {"pre_foreclosure": 25, "cre": 20, "probate": 12, "tax": 10, "land": 8}
# Counties filled first inside every lane so one county cannot own the sample.
COUNTY_ORDER = ["davidson", "shelby", "hamilton", "knox", "rutherford", "williamson",
                "sumner", "wilson", "montgomery"]
FIELDS = ["parcel_match", "owner", "mailing_address", "assessor_value", "last_sale",
          "recorded_mortgage", "open_mortgage", "estimated_balance", "estimated_equity",
          "tax_delinquency", "foreclosure_record", "vesting", "avm", "comparable_sales",
          "listing", "deed_image", "finance_image", "phone", "current_payoff"]
# A blocked request that a rerun cannot change: skip the lead, keep going.
SKIPPABLE = ("Prior request unresolved", "Local pilot request cap")
# A vendor server error is not a refusal: lose that one request, move on, but stop
# the run if it keeps happening. Auth, quota and transport failures stop at once.
SERVER_ERROR = "UAT HTTP 5"
MAX_SERVER_ERRORS = 2
OWNER_NOISE = {"LLC", "INC", "CORP", "TRUST", "TRUSTEE", "ESTATE", "THE", "AND", "ETAL", "ETUX"}


def _obj(value):
    return value if isinstance(value, dict) else {}


def _ours(row, review):
    """What the free pipeline already holds for this lead, as plain booleans."""
    payload = _obj(row.get("raw_payload"))
    lane = _obj(payload.get("property_lane"))
    economics = _obj(review.get("economics"))
    debts = {d.get("kind") for d in economics.get("known_debt") or [] if isinstance(d, dict)}
    ours = dict.fromkeys(FIELDS, False)
    ours.update(
        parcel_match=True,
        owner=bool(_obj(review.get("decider")).get("name") or review.get("owner_names")),
        mailing_address=bool(lane.get("mailing") or payload.get("mailing_address")),
        assessor_value=bool(economics.get("value")) and not economics.get("value_is_estimate"),
        last_sale=bool(_obj(lane.get("readiness")).get("last_sale")),
        recorded_mortgage="mortgage_original" in debts,
        tax_delinquency="delinquent_tax" in debts,
        foreclosure_record=review.get("lane") == "pre_foreclosure",
        phone=bool(row.get("phone") or lane.get("phones")))
    return ours


def build_cohort(rows, size=75, fips=None):
    """Deterministic lane-by-route-by-county sample from a local staging snapshot."""
    if fips is None:
        from src.bots._regions import TN_FIPS as fips
    if not 1 <= size <= MAX_COHORT:
        raise PilotBlocked("Cohort size is outside the allowed range")
    pools, seen = collections.defaultdict(list), set()
    for row in rows:
        review = _obj(_obj(row.get("raw_payload")).get("pilot_review"))
        key = str(review.get("property_key") or "")
        county = str(review.get("county") or "").strip().lower()
        parcel = str(_obj(review.get("asset")).get("parcel") or "").strip()
        owner = str(_obj(review.get("decider")).get("name") or
                    (review.get("owner_names") or [""])[0] or "").strip()
        if (not key.startswith("tn|") or "|p:" not in key or key in seen or not parcel
                or not owner or county not in fips or review.get("lane") not in LANE_SHARE
                or review.get("route") not in ("first_trace_review", "research_hold")):
            continue
        seen.add(key)
        order = hashlib.sha256(key.encode()).hexdigest()
        pools[review["lane"]].append((order, {
            "id": row["id"], "apn": parcel, "county_fips": fips[county],
            "expected_owner": owner, "purpose": "benchmark", "unit": "",
            "county": county, "lane": review["lane"], "route": review["route"],
            "address": str(_obj(review.get("asset")).get("address") or ""),
            "ours": _ours(row, review)}))

    def take(candidates, seats):
        # Round-robin across counties, stable inside each. Priority counties go first
        # and give three leads a round, so they reach a readable per-county sample.
        by_county = collections.defaultdict(list)
        for order, item in sorted(candidates, key=lambda c: c[0]):
            by_county[item["county"]].append(item)
        counties = [c for c in COUNTY_ORDER if c in by_county] + sorted(
            c for c in by_county if c not in COUNTY_ORDER)
        picked = []
        while len(picked) < seats and any(by_county[c] for c in counties):
            for county in counties:
                for _ in range(3 if county in COUNTY_ORDER else 1):
                    if by_county[county] and len(picked) < seats:
                        picked.append(by_county[county].pop(0))
        return picked

    cohort, total = [], sum(LANE_SHARE.values())
    for lane, share in LANE_SHARE.items():
        seats = max(1, round(size * share / total))
        first = [c for c in pools[lane] if c[1]["route"] == "first_trace_review"]
        held = [c for c in pools[lane] if c[1]["route"] == "research_hold"]
        # Half the seats go to leads closest to a first call, the rest to holds.
        chosen = take(first, (seats + 1) // 2)
        chosen += take(held, seats - len(chosen))
        chosen += take([c for c in first if c[1] not in chosen], seats - len(chosen))
        cohort += chosen
    # Thin lanes leave seats empty; fill them from whatever is left, same ordering.
    rest = [c for lane in LANE_SHARE for c in pools[lane] if c[1] not in cohort]
    return (cohort + take(rest, size - len(cohort)))[:size]


def avm_product(row):
    return "ProcisionLand" if row.get("lane") == "land" else "ProcisionPremier"


def address_request(row):
    """One bounded address lookup, only for a full Tennessee street address."""
    address = " ".join(str(row.get("address") or "").split())
    if not re.match(r"\d+\s+\S+.*,.*\bTN\b", address, re.IGNORECASE):
        return None
    return {"ProductNames": [PRODUCT], "SearchType": "FullAddress", "FullAddress": address,
            "ReferenceId": "bench-" + row["id"] + "-addr"}


def follow_up_requests(row, property_id):
    # The full lead ID keeps every request distinct in the ledger (limit is 50 chars).
    reference = "bench-" + row["id"]
    base = {"SearchType": "Property", "PropertyId": property_id}
    return {"core": (REPORT_PATH, {**base, "ProductNames": CORE + [avm_product(row)],
                                   "ReferenceId": reference + "-core"}),
            # The value model alone, for when the other core reports are refused.
            "avm": (REPORT_PATH, {**base, "ProductNames": [avm_product(row)],
                                  "ReferenceId": reference + "-avm"}),
            "export": (EXPORT_PATH, {
                "ReferenceId": reference + "-mtg", "ProductNames": "PropertyDetailExport",
                "AddOnProductNames": ["OpenMortgageExport"], "CountOnly": "false", "MaxReturn": 1,
                "Filters": [{"FilterName": "PropertyId", "FilterOperator": "is",
                             "FilterValues": [str(property_id)]}]}),
            # Last: the document service is the slow call and the one that has failed.
            "documents": (REPORT_PATH, {**base, "ProductNames": DOCUMENTS,
                                        "ReferenceId": reference + "-docs"})}


def _detail(response):
    reports = _obj(response).get("Reports")
    if _obj(response).get("LitePropertyList") or not isinstance(reports, list) or len(reports) != 1:
        return {}
    report = _obj(reports[0])
    if report.get("ReportName") != PRODUCT or report.get("ReportStatus") != "Ready":
        return {}
    return _obj(report.get("Data"))


def _property_id(detail):
    value = _obj(detail.get("SubjectProperty")).get("PropertyId")
    return value if isinstance(value, int) and value > 0 else None


def _owner_tokens(value):
    return set(re.findall(r"[A-Z0-9]{3,}", str(value or "").upper())) - OWNER_NOISE


def format_variant(row, response, need_owner=True):
    """A hit accepted only as the same parcel printed in another format.

    Requires one Ready report in the stored county and a vendor parcel number (primary
    or alternate) that equals the stored one or sits inside it, or the reverse, once
    spacing and punctuation are removed: counties pad parcels with a county prefix, a
    zero suffix or a tax year, and the vendor often keeps the county's number only as
    the alternate. A different parcel number is never accepted. An address hit must
    also share an owner name token; a hit on our own parcel search need not, because
    the lead's named decision-maker is not always the owner of record.
    """
    detail = _detail(response)
    location = _obj(detail.get("LocationInformation"))
    try:
        county = str(int(location.get("CountyFips", ""))).zfill(5)
    except (ValueError, TypeError):
        return None
    ours = parcel_key(row["apn"])
    situs = _obj(_obj(detail.get("SubjectProperty")).get("SitusAddress"))
    theirs = {parcel_key(v) for v in (location.get("APN"), location.get("AlternateAPN"),
                                      situs.get("APN"))}
    same = any(len(t) >= 7 and len(ours) >= 7 and (t in ours or ours in t) for t in theirs)
    owners = _owner_tokens(_obj(detail.get("OwnerInformation")).get("OwnerNames"))
    if county != row["county_fips"] or not same:
        return None
    if need_owner and not owners & _owner_tokens(row["expected_owner"]):
        return None
    return _property_id(detail)


def disallowed(response):
    """Products the vendor refused because the trial's order allotment is used up."""
    return sorted(r.get("ReportName") for r in _obj(response).get("Reports") or []
                  if isinstance(r, dict) and r.get("ReportStatus") == "Disallowed")


def _iso(value):
    text = str(value or "")
    return text[:4] + "-" + text[4:6] + "-" + text[6:8] if re.fullmatch(r"\d{8}", text) else text


def capped_property(row, response, fetch, need_owner):
    """The property behind a refused detail order, confirmed from the mortgage export.

    A refused PropertyDetailReport still names the one property the vendor resolved the
    search to. The export for that property carries its parcel numbers, county and
    owners, so the same rule as format_variant decides whether it is ours. Returns
    (identity, detail, export response) or None; detail is rebuilt from the export in
    the shape the scorer reads.
    """
    reports = _obj(response).get("Reports") or []
    refused = _obj(reports[0]) if len(reports) == 1 else {}
    pid = refused.get("PropertyId")
    if refused.get("ReportStatus") != "Disallowed" or not isinstance(pid, int) or pid <= 0:
        return None
    path, body = follow_up_requests(row, pid)["export"]
    answer = fetch(path, body, "export")
    data = _obj(_obj(_reports(answer).get("PropertyDetailExport")).get("Data"))
    prop = next((_obj(p) for p in data.get("PropertyData") or [] if _obj(p).get("PropertyId") == pid), None)
    if prop is None:
        return None
    ours = parcel_key(row["apn"])
    theirs = {parcel_key(prop.get(k)) for k in ("APNFormatted", "APNUnformatted", "AlternateAPN")}
    same = any(len(t) >= 7 and len(ours) >= 7 and (t in ours or ours in t) for t in theirs)
    if str(prop.get("Fipscode") or "").zfill(5) != row["county_fips"] or not same:
        return None
    if need_owner and not _owner_tokens(prop.get("OwnersAll")) & _owner_tokens(row["expected_owner"]):
        return None
    detail = {
        "SubjectProperty": {"PropertyId": pid},
        "OwnerInformation": {"OwnerNames": prop.get("OwnersAll"),
                             "MailingAddress": {"StreetAddress": prop.get("MailingStreetAddress")
                                                or prop.get("MailingFullAddress")}},
        "TaxInformation": {"MarketValue": prop.get("MarketValue") or prop.get("MktTotalValue"),
                           "AssessedValue": prop.get("AssdTotalValue")},
        "LastMarketSaleInformation": {"SaleDate": _iso(prop.get("LMSSaleDate")),
                                      "RecordingDate": _iso(prop.get("LMSRecordingDate")),
                                      "SalePrice": float(prop.get("LMSSalePrice") or 0) or None,
                                      "FirstMortgageAmount": float(prop.get("LMSFirstMtgAmount") or 0) or None}}
    return ("exact_parcel" if ours in theirs else "parcel_format_variant"), detail, answer


def walk(row, fetch, skip=(), have=None):
    """Every request for one lead, in order. fetch(path, body, label) returns a response
    or None when it has none; both the live run and the offline scorer drive this."""
    found = {"identity": "not_requested", "property_id": None, "detail": {}, "capped": []}
    first = fetch(REPORT_PATH, report_request(row), PRODUCT)
    if first is None:
        return found
    if disallowed(first):
        found["capped"] = disallowed(first)
        via = capped_property(row, first, fetch, need_owner=False)
        if via is None:
            # Never tested, so not a miss; and an address lookup would be refused too.
            found["identity"] = "order_cap"
            return found
        found.update(identity=via[0], detail=via[1], export=via[2], via="refused_detail")
    elif assess(row, first).get("parcel_match"):
        found.update(identity="exact_parcel", detail=_detail(first))
    elif format_variant(row, first, need_owner=False):
        # The parcel search found it, printed with different padding (Davidson does this).
        found.update(identity="parcel_format_variant", detail=_detail(first))
    else:
        found["identity"] = "no_match" if _obj(first).get("NoMatch") else assess(row, first)["status"]
        body = address_request(row)
        second = fetch(REPORT_PATH, body, "address") if body else None
        if disallowed(second):
            found["capped"] = disallowed(second)
            via = capped_property(row, second, fetch, need_owner=True)
            if via is None:
                found["identity"] = "order_cap"
                return found
            found.update(identity="parcel_format_variant", detail=via[1], export=via[2], via="refused_detail")
        elif second is not None and format_variant(row, second):
            found.update(identity="parcel_format_variant", detail=_detail(second))
    found["property_id"] = _property_id(found["detail"])
    if found["property_id"] is None:
        return found
    for label, (path, body) in follow_up_requests(row, found["property_id"]).items():
        if label in found or (label == "avm" and found.get("core") is not None):
            continue
        # A core answer already in the ledger is replayed, never reordered as the value model.
        if label not in skip or (label == "core" and have is not None and have(path, body)):
            found[label] = fetch(path, body, label)
            found["capped"] += disallowed(found[label])
    return found


def read_credentials(path):
    """KEY=VALUE lines from a private file; values are never printed or logged."""
    values = {}
    for line in Path(path).read_text(encoding="utf-8-sig").splitlines():
        key, sep, value = line.strip().partition("=")
        if sep and not key.startswith("#"):
            values[key.strip()] = value.strip().strip("\"'")
    return values.get("DATATREE_UAT_CLIENT_ID", ""), values.get("DATATREE_UAT_CLIENT_SECRET", "")


class BenchmarkClient(UatClient):
    COHORT_MIN, COHORT_MAX = 1, MAX_COHORT
    RESULT_MESSAGES = (NO_MATCH,)
    PAUSE_SECONDS = 1.0
    SKIP = ("avm",)  # follow-up labels left out; "avm" duplicates the value model inside "core"
    # UAT answers in 5 to 25 seconds and an address search ran past 45; a timeout
    # burns the request for good under the no-retry rule, so wait longer instead.
    TIMEOUT = (10, 180)

    def _token_expiring(self):
        # Read the expiry claim only to decide when to sign in again; never log it.
        try:
            part = self.token.split(".")[1]
            claims = json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4)))
            return float(claims["exp"]) - time.time() < 120
        except (AttributeError, IndexError, KeyError, TypeError, ValueError):
            return False

    def is_cached(self, path, body):
        return bool(self.db.execute(
            "SELECT 1 FROM requests WHERE fingerprint=? AND status='complete'",
            (fingerprint(path, body),)).fetchone())

    def order(self, path, body, label):
        cached = self.is_cached(path, body)
        if not cached and (not self.token or self._token_expiring()):
            self.authenticate()
        result = self._once(path, body, label, len(self.cohort))
        if not cached:
            time.sleep(self.PAUSE_SECONDS)
        return result

    def run_lead(self, row):
        if row not in self.cohort:
            raise PilotBlocked("Property is outside the benchmark cohort")
        return walk(row, self.order, self.SKIP, self.is_cached)

    def usage(self):
        return dict(self.db.execute("SELECT status, count(*) FROM requests GROUP BY status"))


def run(client, batch=DEFAULT_BATCH):
    """Fill the ledger for at most `batch` leads not yet started, then stop.

    Leads already in the ledger replay without network. Nothing is ever retried. A
    refusal (auth, quota, transport) stops the run at once, and so does the vendor
    reporting its order allotment used up on a new request; vendor server errors stop
    it on the third.
    """
    outcomes, fresh, server_errors = {}, 0, 0
    for row in client.cohort:
        if not client.is_cached(REPORT_PATH, report_request(row)):
            if fresh >= batch:
                break
            fresh += 1
        try:
            before = client.usage().get("complete", 0)
            found = client.run_lead(row)
            outcomes[row["id"]] = found["identity"]
            # The detail report's cap is worked around; any other refusal still stops the run.
            stuck = found["identity"] == "order_cap" or set(found["capped"]) - {PRODUCT}
            if stuck and client.usage().get("complete", 0) > before:
                outcomes[row["id"]] += " (order allotment reached: " + ", ".join(
                    sorted(set(found["capped"]))) + ")"
                break
        except PilotBlocked as exc:
            outcomes[row["id"]] = "blocked: " + str(exc)
            if str(exc).startswith(SERVER_ERROR):
                server_errors += 1
                if server_errors > MAX_SERVER_ERRORS:
                    break
            elif not str(exc).startswith(SKIPPABLE):
                break
    return outcomes


def _reports(response):
    reports = _obj(response).get("Reports")
    return {r.get("ReportName"): r for r in reports or [] if isinstance(r, dict)}


def _ready(reports, name):
    return _obj(reports.get(name)).get("ReportStatus") == "Ready"


def score_lead(row, lookup):
    """Per-field DataTree fill for one lead from cached responses only."""
    found = walk(row, lambda path, body, label: lookup(path, body))
    if found["identity"] == "not_requested":
        return None
    filled = dict.fromkeys(FIELDS, False)
    result = {"identity": found["identity"], "filled": filled, "statuses": {},
              "tested": found["identity"] != "order_cap", "capped": sorted(set(found["capped"])),
              "documents_checked": found.get("documents") is not None}
    if found["property_id"] is None:
        return result
    detail = found["detail"]
    sale = _obj(detail.get("LastMarketSaleInformation"))
    tax = _obj(detail.get("TaxInformation"))
    owner = _obj(detail.get("OwnerInformation"))
    reports = {**_reports(found.get("avm")), **_reports(found.get("core")),
               **_reports(found.get("documents"))}
    result["statuses"] = {name: r.get("ReportStatus") for name, r in sorted(reports.items())}
    total = _obj(_obj(reports.get("TotalViewReport")).get("Data"))
    # A loan recorded before the last sale belongs to a prior owner; do not count it.
    since = str(sale.get("RecordingDate") or sale.get("SaleDate") or "")
    finance = [t for t in total.get("Transactions") or []
               if isinstance(t, dict) and t.get("TypeDescription") == "FINANCE"
               and t.get("LoanAmount") and str(t.get("TxDate") or "") >= since]
    vesting = _obj(total.get("LegalAndVestingData"))
    comps = _obj(_obj(reports.get("SalesComparables")).get("Data"))
    exported = _obj(_obj(_reports(found.get("export")).get("PropertyDetailExport")).get("Data"))
    export = next((p for p in exported.get("PropertyData") or []
                   if _obj(p).get("PropertyId") == found["property_id"]), {})
    filled.update(
        parcel_match=True, owner=bool(owner.get("OwnerNames")),
        mailing_address=bool(_obj(owner.get("MailingAddress")).get("StreetAddress")),
        assessor_value=bool(tax.get("MarketValue") or tax.get("AssessedValue")),
        last_sale=bool(sale.get("SaleDate") and sale.get("SalePrice")),
        recorded_mortgage=bool(sale.get("FirstMortgageAmount") or finance),
        open_mortgage=bool(export.get("FirstOpenLienMortgageAmount")),
        estimated_balance=bool(export.get("FirstEstimatedOpenLienBalance")),
        estimated_equity=bool(export.get("HomeEquityValue")),
        tax_delinquency=bool(_obj(_obj(total.get("TaxStatusData")).get("Taxes")).get("DelinquentBills")),
        foreclosure_record=_ready(reports, "ForeclosureReport"),
        vesting=bool(vesting.get("VestingName") and vesting.get("VestingDescription")),
        avm=_ready(reports, avm_product(row)),
        comparable_sales=bool(comps.get("ComparableCount")),
        listing=_ready(reports, "PropertyListingReport"),
        deed_image=_ready(reports, "LastTransferDocument"),
        finance_image=_ready(reports, "LastFinanceDocument"))
    return result


def scorecard(cohort, lookup):
    leads = []
    for row in cohort:
        scored = score_lead(row, lookup)
        if scored:
            leads.append({**{k: row[k] for k in ("id", "county", "lane", "route")},
                          "ours": row["ours"], **scored})

    def tally(group):
        table = {}
        for field in FIELDS:
            vendor = [lead["filled"][field] for lead in group]
            ours = [bool(lead["ours"].get(field)) for lead in group]
            table[field] = {"datatree": sum(vendor), "ours": sum(ours),
                            "datatree_only": sum(v and not o for v, o in zip(vendor, ours)),
                            "ours_only": sum(o and not v for v, o in zip(vendor, ours)),
                            "neither": sum(not v and not o for v, o in zip(vendor, ours))}
        return {"leads": len(group), "tested": sum(lead["tested"] for lead in group),
                "matched": sum(lead["filled"]["parcel_match"] for lead in group),
                "fields": table,
                "documents_checked": sum(lead["documents_checked"] for lead in group),
                "identity": dict(collections.Counter(lead["identity"] for lead in group))}

    def split(key):
        return {value: tally([lead for lead in leads if lead[key] == value])
                for value in sorted({lead[key] for lead in leads})}

    return {"mode": "internal_evaluation_only", "production_writes": False,
            "delete_by": DELETE_BY, "cohort": len(cohort), "scored": len(leads),
            "note": "Filled means the product returned a value, not that the value is "
                    "verified, current or tied to the present owner. Document images are "
                    "counted as available or not; none are downloaded. Leads marked "
                    "order_cap were refused by the trial's order allotment and are not "
                    "tested: read fill against tested or matched, never against leads.",
            "overall": tally(leads), "by_county": split("county"), "by_lane": split("lane"),
            "leads": leads}


def ledger_lookup(output):
    if not (Path(output) / "uat-ledger.sqlite").is_file():
        raise PilotBlocked("No request ledger in the output directory; nothing to score")
    db = sqlite3.connect(Path(output) / "uat-ledger.sqlite", timeout=10)

    def lookup(path, body):
        found = db.execute("SELECT response FROM requests WHERE fingerprint=? AND status='complete'",
                           (fingerprint(path, body),)).fetchone()
        return json.loads(found[0]) if found else None
    lookup.close = db.close
    return lookup


def write_scorecard(cohort, output):
    output = Path(output)
    lookup = ledger_lookup(output)
    try:
        card = scorecard(cohort, lookup)
    finally:
        lookup.close()
    target = output / "benchmark-scorecard.json"
    temp = target.with_suffix(".tmp")
    temp.write_text(json.dumps(card, indent=2), encoding="utf-8")
    temp.replace(target)
    with open(output / "benchmark-leads.csv", "w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(["id", "county", "lane", "route", "identity"]
                        + ["datatree_" + f for f in FIELDS] + ["ours_" + f for f in FIELDS])
        for lead in card["leads"]:
            writer.writerow([lead["id"], lead["county"], lead["lane"], lead["route"], lead["identity"]]
                            + [int(lead["filled"][f]) for f in FIELDS]
                            + [int(bool(lead["ours"].get(f))) for f in FIELDS])
    return card


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    build = commands.add_parser("cohort")
    build.add_argument("snapshot", type=Path)
    build.add_argument("--out", required=True, type=Path)
    build.add_argument("--size", type=int, default=75)
    for name in ("run", "score"):
        sub = commands.add_parser(name)
        sub.add_argument("cohort", type=Path)
        sub.add_argument("--output", required=True, type=Path)
    runner = commands.choices["run"]
    runner.add_argument("--batch", type=int, default=DEFAULT_BATCH,
                        help="most new leads to start in this invocation")
    runner.add_argument("--credentials", type=Path,
                        help="private KEY=VALUE file; default is the environment")
    runner.add_argument("--skip-documents", action="store_true",
                        help="leave the deed and mortgage image check for a later pass")
    runner.add_argument("--export-and-value-only", action="store_true",
                        help="order only the mortgage export and the value model")
    runner.add_argument("--execute", action="store_true")
    args = parser.parse_args()

    if args.command == "cohort":
        cohort = build_cohort(json.loads(args.snapshot.read_text(encoding="utf-8")), args.size)
        validate_cohort(cohort, 1, MAX_COHORT)
        args.out.write_text(json.dumps(cohort, indent=1), encoding="utf-8")
        print(canonical({"properties": len(cohort), "by_lane": collections.Counter(
            r["lane"] for r in cohort), "by_county": collections.Counter(r["county"] for r in cohort)}))
        return
    cohort = validate_cohort(json.loads(args.cohort.read_text(encoding="utf-8")), 1, MAX_COHORT)
    if args.command == "run":
        if not args.execute:
            batch = min(args.batch, len(cohort))
            print(canonical({"mode": "preview", "new_leads_this_run": batch,
                             "maximum_requests": batch * 5,
                             "maximum_product_orders": batch * (4 + len(CORE) + len(DOCUMENTS)),
                             "production_writes": False, "conservative_delete_by": DELETE_BY}))
            return
        client_id, secret = (read_credentials(args.credentials) if args.credentials else
                             (os.getenv("DATATREE_UAT_CLIENT_ID", ""),
                              os.getenv("DATATREE_UAT_CLIENT_SECRET", "")))
        client = BenchmarkClient(args.output, cohort, client_id, secret)
        client.SKIP = (("core", "documents") if args.export_and_value_only else
                       ("avm", "documents") if args.skip_documents else ("avm",))
        try:
            outcomes = run(client, args.batch)
            usage = client.usage()
        finally:
            client.close()
        print(canonical({"outcomes": collections.Counter(
            o.split(":")[0].split(" (")[0] for o in outcomes.values()), "leads_touched": len(outcomes),
            "cohort": len(cohort), "ledger_requests": usage}))
        for outcome in sorted({o for o in outcomes.values() if o.startswith("blocked") or "(" in o}):
            print(outcome)
    card = write_scorecard(cohort, args.output)
    print(canonical({"scored": card["scored"], "cohort": card["cohort"],
                     "scorecard": str(Path(args.output) / "benchmark-scorecard.json")}))


if __name__ == "__main__":
    try:
        main()
    except PilotBlocked as exc:
        raise SystemExit(str(exc)) from None
