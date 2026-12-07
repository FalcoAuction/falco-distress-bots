"""Internal-only DataTree fill-rate benchmark. Never imported by the scheduler.

DataTree is the answer key here, not a data source: responses stay in a private
directory outside Git and nothing is written to the CRM or staging.

  cohort  python -m src.enrichment.datatree_benchmark cohort <snapshot.json> --out <cohort.json>
  run     python -m src.enrichment.datatree_benchmark run <cohort.json> --output <private-dir>
          (preview only; add --execute and DATATREE_UAT_CLIENT_ID/SECRET to call UAT)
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
import sqlite3
import time

from .datatree_uat import (
    DELETE_BY, PRODUCT, PilotBlocked, UatClient, assess, canonical, fingerprint,
    report_request, validate_cohort,
)

MAX_COHORT = 100
REPORT_PATH = "/api/Report/GetReport"
CORE = ["TotalViewReport", "EnhancedTransactionHistoryReport", "ForeclosureReport",
        "PropertyListingReport", "PropertyStatusIndicator", "SalesComparables"]
DOCUMENTS = ["LastTransferDocument", "LastFinanceDocument"]
# Lanes and how many cohort seats each gets at the default size of 75.
LANE_SHARE = {"pre_foreclosure": 25, "cre": 20, "probate": 12, "tax": 10, "land": 8}
# Counties filled first inside every lane so one county cannot own the sample.
COUNTY_ORDER = ["davidson", "shelby", "hamilton", "knox", "rutherford", "williamson",
                "sumner", "wilson", "montgomery"]
FIELDS = ["parcel_match", "owner", "mailing_address", "assessor_value", "last_sale",
          "recorded_mortgage", "tax_delinquency", "foreclosure_record", "vesting",
          "avm", "comparable_sales", "listing", "deed_image", "finance_image",
          "phone", "current_payoff"]
# A blocked request that a rerun cannot change: skip the lead, keep going.
SKIPPABLE = ("Prior request unresolved", "Local pilot request cap")


def _obj(value):
    return value if isinstance(value, dict) else {}


def _ours(row, review):
    """What the free pipeline already holds for this lead, as plain booleans."""
    payload = _obj(row.get("raw_payload"))
    lane = _obj(payload.get("property_lane"))
    economics = _obj(review.get("economics"))
    debts = {d.get("kind") for d in economics.get("known_debt") or [] if isinstance(d, dict)}
    return {
        "parcel_match": True,
        "owner": bool(_obj(review.get("decider")).get("name") or review.get("owner_names")),
        "mailing_address": bool(lane.get("mailing") or payload.get("mailing_address")),
        "assessor_value": bool(economics.get("value")) and not economics.get("value_is_estimate"),
        "last_sale": bool(_obj(lane.get("readiness")).get("last_sale")),
        "recorded_mortgage": "mortgage_original" in debts,
        "tax_delinquency": "delinquent_tax" in debts,
        "foreclosure_record": review.get("lane") == "pre_foreclosure",
        "vesting": False, "avm": False, "comparable_sales": False, "listing": False,
        "deed_image": False, "finance_image": False,
        "phone": bool(row.get("phone") or lane.get("phones")),
        "current_payoff": False,
    }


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


def follow_up_requests(row, property_id):
    reference = "bench-" + row["id"][:8]
    base = {"SearchType": "Property", "PropertyId": property_id}
    return {"core": {**base, "ProductNames": CORE + [avm_product(row)],
                     "ReferenceId": reference + "-core"},
            "documents": {**base, "ProductNames": DOCUMENTS,
                          "ReferenceId": reference + "-docs"}}


def confirmed_property_id(row, response):
    """Vendor PropertyId only when the exact stored parcel and county came back."""
    if not assess(row, response).get("parcel_match"):
        return None
    data = _obj(response["Reports"][0].get("Data"))
    value = _obj(data.get("SubjectProperty")).get("PropertyId")
    return value if isinstance(value, int) and value > 0 else None


class BenchmarkClient(UatClient):
    COHORT_MIN, COHORT_MAX = 1, MAX_COHORT
    PAUSE_SECONDS = 1.0

    def _token_expiring(self):
        # Read the expiry claim only to decide when to sign in again; never log it.
        try:
            part = self.token.split(".")[1]
            claims = json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4)))
            return float(claims["exp"]) - time.time() < 120
        except (AttributeError, IndexError, KeyError, TypeError, ValueError):
            return False

    def order(self, body, label):
        if not self.token or self._token_expiring():
            self.authenticate()
        cached = self.db.execute("SELECT 1 FROM requests WHERE fingerprint=? AND status='complete'",
                                 (fingerprint(REPORT_PATH, body),)).fetchone()
        result = self._once(REPORT_PATH, body, label, len(self.cohort))
        if not cached:
            time.sleep(self.PAUSE_SECONDS)
        return result

    def run_lead(self, row):
        if row not in self.cohort:
            raise PilotBlocked("Property is outside the benchmark cohort")
        property_id = confirmed_property_id(row, self.order(report_request(row), PRODUCT))
        if property_id is None:
            return "no_confirmed_parcel"
        for label, body in follow_up_requests(row, property_id).items():
            self.order(body, label)
        return "complete"


def run(client, limit=None):
    """Fill the ledger. Stops on the first transport failure; never retries."""
    outcomes = {}
    for row in client.cohort[:limit]:
        try:
            outcomes[row["id"]] = client.run_lead(row)
        except PilotBlocked as exc:
            outcomes[row["id"]] = "blocked: " + str(exc)
            if not str(exc).startswith(SKIPPABLE):
                break
    return outcomes


def _reports(response):
    reports = _obj(response).get("Reports")
    return {r.get("ReportName"): r for r in reports or [] if isinstance(r, dict)}


def _ready(reports, name):
    return _obj(reports.get(name)).get("ReportStatus") == "Ready"


def score_lead(row, lookup):
    """Per-field DataTree fill for one lead. lookup(body) returns a cached response or None."""
    filled = dict.fromkeys(FIELDS, False)
    identity = lookup(report_request(row))
    if identity is None:
        return None
    property_id = confirmed_property_id(row, identity)
    result = {"identity": assess(row, identity)["status"], "filled": filled, "statuses": {}}
    if property_id is None:
        return result
    detail = _obj(identity["Reports"][0].get("Data"))
    sale = _obj(detail.get("LastMarketSaleInformation"))
    tax = _obj(detail.get("TaxInformation"))
    owner = _obj(detail.get("OwnerInformation"))
    filled.update(
        parcel_match=True, owner=bool(owner.get("OwnerNames")),
        mailing_address=bool(_obj(owner.get("MailingAddress")).get("StreetAddress")),
        assessor_value=bool(tax.get("MarketValue") or tax.get("AssessedValue")),
        last_sale=bool(sale.get("SaleDate") and sale.get("SalePrice")),
        recorded_mortgage=bool(sale.get("FirstMortgageAmount")))
    requests_ = follow_up_requests(row, property_id)
    reports = {**_reports(lookup(requests_["core"])), **_reports(lookup(requests_["documents"]))}
    result["statuses"] = {name: r.get("ReportStatus") for name, r in sorted(reports.items())}
    total = _obj(_obj(reports.get("TotalViewReport")).get("Data"))
    finance = [t for t in total.get("Transactions") or []
               if isinstance(t, dict) and t.get("TypeDescription") == "FINANCE" and t.get("LoanAmount")]
    vesting = _obj(total.get("LegalAndVestingData"))
    comps = _obj(_obj(reports.get("SalesComparables")).get("Data"))
    filled.update(
        recorded_mortgage=filled["recorded_mortgage"] or bool(finance),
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
        return {"leads": len(group), "fields": table}

    def split(key):
        return {value: tally([lead for lead in leads if lead[key] == value])
                for value in sorted({lead[key] for lead in leads})}

    return {"mode": "internal_evaluation_only", "production_writes": False,
            "delete_by": DELETE_BY, "cohort": len(cohort), "scored": len(leads),
            "note": "Filled means the product returned a value, not that the value is "
                    "verified, current or tied to the present owner.",
            "overall": tally(leads), "by_county": split("county"), "by_lane": split("lane"),
            "leads": leads}


def ledger_lookup(output):
    if not (Path(output) / "uat-ledger.sqlite").is_file():
        raise PilotBlocked("No request ledger in the output directory; nothing to score")
    db = sqlite3.connect(Path(output) / "uat-ledger.sqlite", timeout=10)

    def lookup(body):
        found = db.execute("SELECT response FROM requests WHERE fingerprint=? AND status='complete'",
                           (fingerprint(REPORT_PATH, body),)).fetchone()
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
    commands.choices["run"].add_argument("--limit", type=int)
    commands.choices["run"].add_argument("--execute", action="store_true")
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
        leads = cohort[:args.limit]
        if not args.execute:
            print(canonical({"mode": "preview", "leads": len(leads),
                             "maximum_requests": len(leads) * 3,
                             "maximum_product_orders": len(leads) * (1 + len(CORE) + 1 + len(DOCUMENTS)),
                             "production_writes": False, "conservative_delete_by": DELETE_BY}))
            return
        client = BenchmarkClient(args.output, cohort, os.getenv("DATATREE_UAT_CLIENT_ID", ""),
                                 os.getenv("DATATREE_UAT_CLIENT_SECRET", ""))
        try:
            outcomes = run(client, args.limit)
        finally:
            client.close()
        print(canonical({"outcomes": collections.Counter(
            o.split(":")[0] for o in outcomes.values()), "attempted": len(outcomes)}))
        for outcome in sorted({o for o in outcomes.values() if o.startswith("blocked")}):
            print(outcome)
    card = write_scorecard(cohort, args.output)
    print(canonical({"scored": card["scored"], "cohort": card["cohort"],
                     "scorecard": str(Path(args.output) / "benchmark-scorecard.json")}))


if __name__ == "__main__":
    try:
        main()
    except PilotBlocked as exc:
        raise SystemExit(str(exc)) from None
