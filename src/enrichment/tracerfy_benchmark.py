"""Internal-only Tracerfy skip-trace benchmark. Never imported by the scheduler.

Measures how many benchmark leads return a phone, so the full stack can be read end
to end. It is a measurement, not a contact step: nothing is written to the CRM or
staging, no number is dialed or texted, and results stay in a private directory.

Only FALCO's own records are sent (owner name, property and mailing address from the
local staging snapshot). Vendor evaluation data, DataTree included, is never an input.

  plan   python -m src.enrichment.tracerfy_benchmark plan <cohort.json> <snapshot.json> --output <dir>
  run    python -m src.enrichment.tracerfy_benchmark run --output <dir> --credentials <file>
         (preview only; add --execute to spend credits, --sandbox for the free mock)
  score  python -m src.enrichment.tracerfy_benchmark score --output <dir>
"""
from __future__ import annotations

import argparse
import collections
import hashlib
import json
from pathlib import Path
import re
import time

import requests

LIVE = "https://tracerfy.com"
SANDBOX = "https://mock.tracerfy.com"
STATES = set("AL AK AZ AR CA CO CT DE DC FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT "
             "NE NV NH NJ NM NY NC ND OH OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY".split())
STREET_END = set("ST RD DR AVE AV CT LN WAY CIR PIKE BLVD PL TRL HWY CV PKWY TER LOOP RUN PASS "
                 "TRCE XING SQ ROAD DRIVE STREET AVENUE COURT LANE CIRCLE PLACE TRAIL COVE PARKWAY".split())
ENTITY = re.compile(r"\b(LLC|L L C|INC|CORP|CORPORATION|LP|LLP|LTD|TRUST|TRUSTEES?|CHURCH|BANK|"
                    r"ASSOC\w*|PROPERTIES|HOLDINGS|PARTNERS\w*|COMPANY|CO|ESTATE|MINISTR\w+|"
                    r"INVESTMENTS?|GROUP|ENTERPRISES?|MANAGEMENT|DEVELOPMENTS?|LOGISTICS?|"
                    r"FOUNDATION|AUTHORITY|CITY OF|COUNTY)\b", re.IGNORECASE)
NAME_PREFIX = {"MC", "MAC", "DE", "DEL", "VAN", "ST", "LA", "O"}
NAME_NOISE = {"ETAL", "ETUX", "ETVIR", "ET", "AL", "UX", "JR", "SR", "II", "III", "IV", "TRUSTEE"}
PHONE_FIELDS = (["primary_phone"] + ["mobile_%d" % n for n in range(1, 6)]
                + ["landline_%d" % n for n in range(1, 4)])
COLUMNS = {"address_column": "address", "city_column": "city", "state_column": "state",
           "zip_column": "zip", "first_name_column": "first_name",
           "last_name_column": "last_name", "mail_address_column": "mail_address",
           "mail_city_column": "mail_city", "mail_state_column": "mail_state",
           "mailing_zip_column": "mailing_zip"}


class TraceBlocked(RuntimeError):
    """Safe-to-display error; never includes a key, a response body or contact data."""


def _obj(value):
    return value if isinstance(value, dict) else {}


def parse_address(text):
    """Street, city, state and ZIP from the address forms the county sources print.
    Returns None unless there is a numbered street (or PO box) and a city."""
    rest = " ".join(str(text or "").replace(".", "").split()).strip(" ,")
    found = re.search(r"[ ,]+(\d{5})(?:-?\d{4})?$", rest)
    zip_code = found.group(1) if found else ""
    rest = rest[:found.start()].strip(" ,") if found else rest
    found = re.search(r"[ ,]+([A-Za-z]{2})$", rest)
    state = found.group(1).upper() if found and found.group(1).upper() in STATES else ""
    rest = rest[:found.start()].strip(" ,") if state else rest
    if "," in rest:
        street, city = (part.strip() for part in rest.rsplit(",", 1))
    else:
        words = rest.split()
        ends = [i for i, word in enumerate(words) if word.upper() in STREET_END]
        cut = ends[-1] + 1 if ends else len(words)
        # "1208 E PARKWAY S MEMPHIS": a direction after the street type belongs to the street.
        if ends and len(words) > cut + 1 and words[cut].upper() in {"N", "S", "E", "W", "NE", "NW", "SE", "SW"}:
            cut += 1
        street, city = " ".join(words[:cut]), " ".join(words[cut:])
    if not city or re.search(r"\bcounty\b", city, re.IGNORECASE):
        return None
    if not re.match(r"(\d+\s+\S|P\s?O\s+BOX\s+\d)", street, re.IGNORECASE):
        return None
    return {"address": street, "city": city, "state": state or "TN", "zip": zip_code}


def parse_person(name, first_name_first=False):
    """First and last name of the first person named, or None for an entity.
    County rolls print LAST FIRST; court filings print First Last."""
    text = re.split(r"\s*(?:&|/|\bAND\b)\s*", str(name or ""), maxsplit=1, flags=re.IGNORECASE)[0]
    if ENTITY.search(str(name or "")):
        return None
    comma = "," in text
    words = [w for w in re.sub(r"[^A-Za-z,' -]", " ", text).replace(",", " , ").split()
             if w.upper() not in NAME_NOISE]
    if comma and "," in words:
        cut = words.index(",")
        last, rest = " ".join(words[:cut]), [w for w in words[cut + 1:] if w != ","]
        first = rest[0] if rest else ""
    else:
        words = [w for w in words if w != ","]
        if len(words) < 2:
            return None
        if first_name_first:
            first, last = words[0], words[-1]
        else:
            take = 2 if words[0].upper() in NAME_PREFIX and len(words) > 2 else 1
            last, first = " ".join(words[:take]), words[take]
    if len(first) < 2 or len(last) < 2:
        return None
    return {"first_name": first.title(), "last_name": last.title()}


def trace_row(row):
    """One staged lead to a Tracerfy normal-trace row, or the reason it cannot be traced."""
    payload = _obj(row.get("raw_payload"))
    review = _obj(payload.get("pilot_review"))
    lane = _obj(payload.get("property_lane"))
    probate = review.get("lane") == "probate"
    owner = _obj(review.get("decider")).get("name") or (review.get("owner_names") or [""])[0]
    if not owner:
        return None, "no_owner_name"
    person = None if lane.get("owner_type") == "entity" else parse_person(owner, probate)
    if person is None:
        return None, "entity_owner_needs_signer"
    situs = parse_address(_obj(review.get("asset")).get("address"))
    mailing = parse_address(lane.get("mailing") or payload.get("mailing_address"))
    assumed = False
    if mailing is None:
        if probate:
            # The property was the decedent's; it says nothing about the representative.
            return None, "no_address_for_representative"
        if review.get("lane") != "pre_foreclosure" or situs is None:
            return None, "no_mailing_address"
        # A borrower in foreclosure on a house usually lives in it; flagged, not assumed silently.
        mailing, assumed = situs, True
    situs = situs or mailing
    return {**person, **situs, "mail_address": mailing["address"], "mail_city": mailing["city"],
            "mail_state": mailing["state"], "mailing_zip": mailing["zip"],
            "mailing_assumed_from_property": assumed}, None


def build_plan(cohort, snapshot, routes=None):
    """routes limits tracing to leads on those review routes; the rest are listed
    with the reason, so a lead that is not cleared for a trace is never sent."""
    staged = {row["id"]: row for row in snapshot}
    leads = []
    for item in cohort:
        source = staged.get(item["id"])
        row, reason = trace_row(source) if source else (None, "not_in_snapshot")
        if row and routes and item["route"] not in routes:
            row, reason = None, "route_not_cleared_for_trace"
        leads.append({"id": item["id"], "county": item["county"], "lane": item["lane"],
                      "route": item["route"], "had_phone": bool(_obj(item.get("ours")).get("phone")),
                      "trace": row, "skip": reason})
    return leads


def match_key(record):
    squash = lambda value: re.sub(r"[^A-Z0-9]", "", str(value or "").upper())
    return squash(record.get("address")) + "|" + squash(record.get("last_name"))


class Tracerfy:
    def __init__(self, key, base=LIVE, session=None):
        if not key or any(c.isspace() for c in key):
            raise TraceBlocked("Missing or malformed Tracerfy API key")
        self.base = base
        self.session = session or requests.Session()
        self.session.trust_env = False  # no proxy from the environment sees the key
        self.headers = {"Authorization": "Bearer " + key, "Accept": "application/json",
                        "User-Agent": "FALCO-research/1.0 (+falco.llc)"}

    def _call(self, method, path, **kwargs):
        try:
            response = self.session.request(method, self.base + path, headers=self.headers,
                                            timeout=(10, 90), allow_redirects=False, **kwargs)
        except requests.RequestException:
            raise TraceBlocked("Tracerfy transport failure; no automatic retry") from None
        if response.status_code != 200:
            raise TraceBlocked("Tracerfy HTTP " + str(response.status_code) + "; no automatic retry")
        try:
            return response.json()
        except ValueError:
            raise TraceBlocked("Tracerfy returned invalid JSON") from None

    def balance(self):
        value = _obj(self._call("GET", "/v1/api/analytics/")).get("balance")
        if not isinstance(value, (int, float)):
            raise TraceBlocked("Tracerfy did not report a credit balance")
        return value

    def submit(self, rows):
        fields = {"json_data": json.dumps(rows), "trace_type": "normal", **COLUMNS}
        # (None, value) parts make requests send multipart form fields without a file.
        queue = _obj(self._call("POST", "/v1/api/trace/",
                                files={k: (None, v) for k, v in fields.items()}))
        if not isinstance(queue.get("queue_id"), int):
            raise TraceBlocked("Tracerfy did not return a queue id")
        return queue

    def pending(self, queue_id):
        for queue in self._call("GET", "/v1/api/queues/") or []:
            if _obj(queue).get("id") == queue_id:
                return bool(queue.get("pending"))
        return None  # not listed: the caller asks for the results directly

    def results(self, queue_id):
        records = self._call("GET", "/v1/api/queue/%d" % queue_id)
        if not isinstance(records, list):
            raise TraceBlocked("Tracerfy returned an unexpected result shape")
        return records


def run(client, output, wait=time.sleep, max_polls=20, check_identity=True):
    """Submit the plan once, wait, save results. A second call never resubmits.

    Refuses to start unless the account already holds a credit for every row, so
    the run cannot trigger a top-up or a partial batch.
    """
    output = Path(output)
    plan = json.loads((output / "tracerfy-plan.json").read_text(encoding="utf-8"))
    rows = [{k: v for k, v in lead["trace"].items() if k != "mailing_assumed_from_property"}
            for lead in plan if lead["trace"]]
    digest = hashlib.sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest()
    state_file = output / "tracerfy-state.json"
    state = json.loads(state_file.read_text(encoding="utf-8")) if state_file.is_file() else {}
    if state and state.get("plan") != digest:
        raise TraceBlocked("A different plan was already submitted from this directory")
    if not state:
        if not rows:
            raise TraceBlocked("No traceable leads in the plan")
        before = client.balance()
        if before < len(rows):
            raise TraceBlocked("Credit balance is below the %d this run can use" % len(rows))
        # Written before the request: an interrupted submit must never be sent twice.
        state = {"plan": digest, "rows": len(rows), "balance_before": before, "queue_id": None}
        state_file.write_text(json.dumps(state), encoding="utf-8")
        state["queue_id"] = client.submit(rows)["queue_id"]
        state_file.write_text(json.dumps(state), encoding="utf-8")
    if state.get("queue_id") is None:
        raise TraceBlocked("An earlier submit did not finish; check the account before resubmitting")
    records = None
    for _ in range(max_polls):
        listed = client.pending(state["queue_id"])
        if listed is not True:
            records = client.results(state["queue_id"])
            # An unlisted job with no rows yet may still be running; a listed,
            # finished job with no rows is a real zero-hit result.
            if records or listed is False:
                break
        wait(25)  # the queue list allows one request per 20 seconds
    else:
        raise TraceBlocked("Trace still pending; run again later to collect results")
    if check_identity:
        known = {match_key(row) for row in rows}
        records = [r for r in records if isinstance(r, dict) and match_key(r) in known]
    (output / "tracerfy-results.json").write_text(json.dumps(records), encoding="utf-8")
    state["balance_after"] = client.balance()
    state_file.write_text(json.dumps(state), encoding="utf-8")
    return state


def funnel(output):
    """Counts only. Phone numbers stay in the private results file."""
    output = Path(output)
    plan = json.loads((output / "tracerfy-plan.json").read_text(encoding="utf-8"))
    results_file = output / "tracerfy-results.json"
    records = json.loads(results_file.read_text(encoding="utf-8")) if results_file.is_file() else None
    hits = {}
    for record in records or []:
        phones = {record.get(f) for f in PHONE_FIELDS if record.get(f)}
        mobiles = {record.get("mobile_%d" % n) for n in range(1, 6)} - {None, ""}
        hits[match_key(record)] = {"phones": len(phones), "mobiles": len(mobiles),
                                   "email": any(record.get("email_%d" % n) for n in range(1, 6))}
    card_file = output / "benchmark-scorecard.json"
    card = json.loads(card_file.read_text(encoding="utf-8")) if card_file.is_file() else {"leads": []}
    property_data = {lead["id"]: lead for lead in card["leads"]}
    leads = []
    for lead in plan:
        hit = hits.get(match_key(lead["trace"])) if lead["trace"] else None
        vendor = _obj(property_data.get(lead["id"]))
        filled = _obj(vendor.get("filled"))
        leads.append({
            "id": lead["id"], "county": lead["county"], "lane": lead["lane"], "route": lead["route"],
            "traceable": bool(lead["trace"]), "skip": lead["skip"],
            "mailing_assumed": bool(lead["trace"] and lead["trace"]["mailing_assumed_from_property"]),
            "phone": bool(hit and hit["phones"]), "mobile": bool(hit and hit["mobiles"]),
            "email": bool(hit and hit["email"]), "had_phone": lead["had_phone"],
            "property_tested": bool(vendor.get("tested")),
            "property_matched": bool(filled.get("parcel_match")),
            "value_and_debt": bool((filled.get("avm") or filled.get("assessor_value"))
                                   and (filled.get("estimated_balance") or filled.get("open_mortgage")))})

    def tally(group):
        count = lambda key: sum(bool(lead[key]) for lead in group)
        return {"leads": len(group), "traceable": count("traceable"), "phone": count("phone"),
                "mobile": count("mobile"), "email": count("email"),
                "phone_from_free_sources_before": count("had_phone"),
                "mailing_assumed": count("mailing_assumed"),
                "property_tested": count("property_tested"),
                "property_matched": count("property_matched"),
                "value_and_debt": count("value_and_debt"),
                "full_stack": sum(lead["phone"] and lead["value_and_debt"] for lead in group),
                "not_traceable": dict(collections.Counter(
                    lead["skip"] for lead in group if lead["skip"]))}

    split = lambda key: {v: tally([l for l in leads if l[key] == v])
                         for v in sorted({l[key] for l in leads})}
    summary = {"mode": "internal_evaluation_only", "production_writes": False, "outreach": False,
               "traced": records is not None,
               "note": "A phone hit means a number came back, not that the owner answers it. "
                       "No number here has been checked against any do-not-call list.",
               "overall": tally(leads), "by_lane": split("lane"), "by_county": split("county"),
               "by_route": split("route"), "leads": leads}
    (output / "full-stack-funnel.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary


def read_key(path):
    for line in Path(path).read_text(encoding="utf-8-sig").splitlines():
        key, sep, value = line.strip().partition("=")
        if sep and key.strip() == "TRACERFY_API_KEY":
            return value.strip().strip("\"'")
    return ""


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    plan = commands.add_parser("plan")
    plan.add_argument("cohort", type=Path)
    plan.add_argument("snapshot", type=Path)
    plan.add_argument("--route", action="append",
                      help="trace only leads on this review route (repeatable)")
    for name in ("run", "score"):
        commands.add_parser(name)
    for sub in commands.choices.values():
        sub.add_argument("--output", required=True, type=Path)
    runner = commands.choices["run"]
    runner.add_argument("--credentials", type=Path)
    runner.add_argument("--sandbox", action="store_true")
    runner.add_argument("--execute", action="store_true")
    args = parser.parse_args()

    if args.command == "plan":
        leads = build_plan(json.loads(args.cohort.read_text(encoding="utf-8")),
                           json.loads(args.snapshot.read_text(encoding="utf-8")), args.route)
        (args.output / "tracerfy-plan.json").write_text(json.dumps(leads, indent=1), encoding="utf-8")
    elif args.command == "run":
        rows = sum(bool(lead["trace"]) for lead in json.loads(
            (args.output / "tracerfy-plan.json").read_text(encoding="utf-8")))
        if not args.execute:
            print(json.dumps({"mode": "preview", "rows": rows, "maximum_credits": rows,
                              "maximum_cost_usd": round(rows * 0.02, 2), "outreach": False}))
            return
        client = Tracerfy("sandbox" if args.sandbox else read_key(args.credentials),
                          SANDBOX if args.sandbox else LIVE)
        # The sandbox answers with canned people, so identity matching would drop them all.
        state = run(client, args.output, check_identity=not args.sandbox)
        print(json.dumps({"rows": state["rows"], "credits_used":
                          state["balance_before"] - state["balance_after"]}))
    overall = funnel(args.output)["overall"]
    print(json.dumps(overall))


if __name__ == "__main__":
    try:
        main()
    except TraceBlocked as exc:
        raise SystemExit(str(exc)) from None
