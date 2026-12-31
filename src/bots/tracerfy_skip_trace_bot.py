"""Tracerfy instant trace for rows the final check cleared (trace_now).

One synchronous request per lead (POST /v1/api/trace/lookup/, person lookup).
The response carries, per phone, the vendor's Do Not Call and TCPA flags and
the line type, and per person a litigator and a deceased flag. Five credits
($0.10) on a hit, nothing on a miss.

What this bot will and will not do:

  * It runs only when both paid-data switches are on (_paid.py) and asks the
    database for the final spend decision immediately before each request.
  * It reads only rows on the first-trace route whose stored final check says
    trace_now, with no phone, never looked up here before. Statewide. The
    lanes come from FALCO_TRACERFY_LANES (default: pre_foreclosure).
  * It refuses to start unless the account already holds the credits the run
    can use, so a run can never trigger a top-up or a monthly-billing charge.
  * A number becomes the lead's phone only when the vendor matched the owner
    of record and flags the number clean (not DNC, not TCPA) and the person
    is not a litigator and not deceased. Every other number stays in
    phone_metadata.tracerfy_skip_trace and is never written to phone or
    alternate_phones, so the CRM cannot dial it.
  * No retries. An HTTP error stops the run; the next run starts again.

The vendor's flags are a screen, not the registry: FALCO's own National Do
Not Call Registry subscription and the Tennessee register are a separate
obligation this bot does not satisfy.

Run via:
  python -m src.bots.tracerfy_skip_trace_bot

Env:
  FALCO_TRACERFY_API_KEY          account token
  FALCO_MAX_TRACERFY_PER_RUN      default 25
  FALCO_TRACERFY_LANES            comma list, default pre_foreclosure

Distress type: N/A (contact enrichment of existing rows).
"""
from __future__ import annotations

import os
import re
import traceback as tb
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

try:
    import requests
except ImportError:  # pragma: no cover
    requests = None  # type: ignore

from ._base import BotBase, _supabase
from ._paid import PaidLookupBlocked, paid_run, qualified_trace_input

LIVE = "https://tracerfy.com"
SANDBOX = "https://mock.tracerfy.com"   # tests only: it returns invented people
TABLE = "homeowner_requests_staging"
KEY = "tracerfy_skip_trace"
CREDITS_PER_HIT = 5
DEFAULT_MAX_PER_RUN = 25
DEFAULT_LANES = ("pre_foreclosure",)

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


class TraceBlocked(RuntimeError):
    """Safe to log: never carries a key, a response body or contact data."""


def _d(value: Any) -> Dict[str, Any]:
    return value if isinstance(value, dict) else {}


def parse_address(text: Any) -> Optional[Dict[str, str]]:
    """Street, city, state and ZIP from the address forms the county sources print.
    None unless there is a numbered street (or PO box) and a city."""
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


def parse_person(name: Any, first_name_first: bool = False) -> Optional[Dict[str, str]]:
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


def lookup_input(row: Dict[str, Any]) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    """The person lookup for one cleared row, or the reason there is none.

    The person is the card's decider. The address is the property: the vendor
    searches for that person at that address, and a borrower in foreclosure
    on a house usually lives in it."""
    review = _d(row.get("pilot_review"))
    owner = _d(review.get("decider")).get("name") or row.get("owner_name_records") or row.get("full_name")
    if not owner:
        return None, "no_owner_name"
    person = parse_person(owner, review.get("lane") == "probate")
    if person is None:
        return None, "entity_or_unparsed_owner"
    place = parse_address(row.get("property_address"))
    if place is None:
        return None, "unparsed_property_address"
    return {**place, **person, "find_owner": False}, None


def _digits(value: Any) -> Optional[str]:
    d = re.sub(r"\D", "", str(value or ""))
    if len(d) == 11 and d.startswith("1"):
        d = d[1:]
    return d if len(d) == 10 else None


def _same_person(wanted: Dict[str, Any], person: Dict[str, Any]) -> bool:
    """Same last name and same first initial as the owner the lookup asked for."""
    squash = lambda v: re.sub(r"[^A-Z]", "", str(v or "").upper())
    last, first = squash(wanted.get("last_name")), squash(wanted.get("first_name"))
    got_last, got_first = squash(person.get("last_name")), squash(person.get("first_name"))
    return bool(last and first and got_last == last and got_first[:1] == first[:1])


def read_result(wanted: Dict[str, Any], body: Any) -> Dict[str, Any]:
    """What one lookup response allows. Pure: no network, no database.

    outcome: no_hit | owner_not_matched | deceased | litigator | no_phones |
             all_flagged | clean
    phones:  every number returned for the matched person, each with its flags
             and "clean" (the only numbers that may become the lead's phone).
    """
    body = _d(body)
    people = [p for p in body.get("persons") or [] if isinstance(p, dict)]
    out: Dict[str, Any] = {"outcome": "no_hit", "phones": [], "emails": [],
                           "credits_deducted": body.get("credits_deducted") if isinstance(body.get("credits_deducted"), int) else None}
    if body.get("hit") is not True or not people:
        return out
    person = next((p for p in people if _same_person(wanted, p)), None)
    if person is None:
        return {**out, "outcome": "owner_not_matched"}
    litigator, deceased = person.get("litigator"), person.get("deceased")
    phones = []
    for p in person.get("phones") or []:
        number = _digits(_d(p).get("number"))
        if not number or any(x["phone"] == number for x in phones):
            continue
        dnc, tcpa = p.get("dnc"), p.get("tcpa")
        # A flag that is missing or not a boolean is unknown, and unknown is not clean.
        clean = dnc is False and tcpa is False and litigator is False and deceased is False
        phones.append({"phone": number, "type": str(p.get("type") or ""), "dnc": dnc, "tcpa": tcpa,
                       "rank": p.get("rank") if isinstance(p.get("rank"), int) else 99, "clean": clean})
    # Mobiles first (a landline cannot be texted and is more often shared), then the vendor's rank.
    phones.sort(key=lambda x: (0 if x["type"].lower() == "mobile" else 1, x["rank"]))
    emails = [str(_d(e).get("email")).strip().lower() for e in person.get("emails") or [] if _d(e).get("email")]
    out.update(phones=phones, emails=emails, litigator=litigator, deceased=deceased)
    if deceased is not False:
        out["outcome"] = "deceased"
    elif litigator is not False:
        out["outcome"] = "litigator"
    elif not phones:
        out["outcome"] = "no_phones"
    elif not any(p["clean"] for p in phones):
        out["outcome"] = "all_flagged"
    else:
        out["outcome"] = "clean"
    return out


class Tracerfy:
    def __init__(self, key: str, base: str = LIVE, session=None):
        if not key or any(c.isspace() for c in key):
            raise TraceBlocked("Missing or malformed Tracerfy API key")
        self.base = base
        self.session = session or requests.Session()
        self.session.trust_env = False   # no proxy from the environment sees the key
        self.headers = {"Authorization": "Bearer " + key, "Accept": "application/json",
                        "User-Agent": "FALCO-pipeline/1.0 (+falco.llc)"}

    def _call(self, method: str, path: str, **kwargs) -> Any:
        try:
            response = self.session.request(method, self.base + path, headers=self.headers,
                                            timeout=(10, 60), allow_redirects=False, **kwargs)
        except requests.RequestException:
            raise TraceBlocked("Tracerfy transport failure; no automatic retry") from None
        if response.status_code != 200:
            raise TraceBlocked("Tracerfy HTTP " + str(response.status_code) + "; no automatic retry")
        try:
            return response.json()
        except ValueError:
            raise TraceBlocked("Tracerfy returned invalid JSON") from None

    def balance(self) -> float:
        value = _d(self._call("GET", "/v1/api/analytics/")).get("balance")
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise TraceBlocked("Tracerfy did not report a credit balance")
        return value

    def lookup(self, query: Dict[str, Any]) -> Dict[str, Any]:
        body = self._call("POST", "/v1/api/trace/lookup/", json=query)
        if not isinstance(body, dict) or not isinstance(body.get("hit"), bool):
            raise TraceBlocked("Tracerfy returned an unexpected result shape")
        return body


class TracerfySkipTraceBot(BotBase):
    name = "tracerfy_skip_trace"
    description = "Tracerfy instant trace for rows the final check cleared, with the vendor's DNC, TCPA and litigator flags"
    throttle_seconds = 0.0

    def scrape(self) -> List[Any]:
        return []

    def _client(self, key: str) -> Tracerfy:
        return Tracerfy(key)

    def _candidates(self, client, lanes: Tuple[str, ...]) -> List[Dict[str, Any]]:
        """Cleared rows with no phone and no earlier lookup here, soonest deadline first."""
        rows: List[Dict[str, Any]] = []
        start = 0
        while True:
            page = (client.table(TABLE)
                    .select("id,pipeline_lead_key,phone,email,property_address,owner_name_records,full_name,county,"
                            "phone_metadata,pilot_review:raw_payload->pilot_review,pretrace_check:raw_payload->pretrace_check")
                    .eq("raw_payload->pilot_review->>route", "first_trace_review")
                    .eq("raw_payload->pretrace_check->>queue", "trace_now")
                    .is_("phone", "null").order("id").range(start, start + 199).execute().data) or []
            rows.extend(page)
            if len(page) < 200:
                break
            start += 200
        out = []
        for r in rows:
            if _d(r.get("pilot_review")).get("lane") not in lanes or r.get("email"):
                continue
            if KEY in _d(r.get("phone_metadata")):
                continue    # looked up before, hit or miss: never bought twice
            r["__table__"] = TABLE
            out.append(r)
        out.sort(key=lambda r: (str(_d(r.get("pretrace_check")).get("deadline") or "9999-12-31"), str(r["id"])))
        return out

    def _write(self, client, row: Dict[str, Any], result: Dict[str, Any]) -> Dict[str, Any]:
        """Record a paid lookup at once, and return the phone columns to set
        when the run's lookups are done. Setting a phone on a reviewed row
        advances the database's clearance revision, which makes every other
        cleared row stale: written straight away, the first number found
        would hold the rest of the run (no trace was ever bought after one).
        The record of the lookup itself touches neither."""
        meta = dict(_d(row.get("phone_metadata")))
        clean = [p["phone"] for p in result["phones"] if p["clean"]]
        meta[KEY] = {
            "outcome": result["outcome"], "resolved_at": datetime.now(timezone.utc).isoformat(),
            "primary_phone": clean[0] if clean else None,
            "all_phones": result["phones"], "emails": result["emails"],
            "litigator": result.get("litigator"), "deceased": result.get("deceased"),
            "flags_source": "Tracerfy instant trace (vendor screen, not the registry)",
        }
        if result["outcome"] == "litigator":
            meta["dnc"] = True          # the CRM refuses calls and texts on a lead flagged this way
        client.table(TABLE).update({"phone_metadata": meta}).eq("id", row["id"]).execute()
        phones: Dict[str, Any] = {}
        if clean:
            phones["phone"] = clean[0]
            if clean[1:]:
                phones["alternate_phones"] = clean[1:]
        return phones

    @paid_run
    def run(self) -> Dict[str, Any]:
        started = datetime.now(timezone.utc)
        counts = {k: 0 for k in ("attempted", "clean", "no_hit", "owner_not_matched", "deceased", "litigator",
                                 "no_phones", "all_flagged", "held", "skipped_input")}
        error: Optional[str] = None
        pending: List[Tuple[str, Dict[str, Any]]] = []     # (row id, phone columns), written after the loop
        traced_groups: set = set()
        zero = dict(fetched_count=0, parsed_count=0, staged_count=0, duplicate_count=0)

        def done(status: str, message: Optional[str] = None) -> Dict[str, Any]:
            self._report_health(status=status, started_at=started, finished_at=datetime.now(timezone.utc),
                                fetched_count=counts["attempted"],
                                parsed_count=counts["attempted"] - counts["no_hit"],
                                staged_count=counts["clean"], duplicate_count=0, error_message=message)
            self.logger.info("tracerfy: %s", counts)
            return {"name": self.name, "status": status, **counts, "error": message,
                    "estimated_cost_usd": round((counts["attempted"] - counts["no_hit"]) * CREDITS_PER_HIT * 0.02, 2),
                    "staged": counts["clean"], "duplicates": 0, "fetched": counts["attempted"]}

        self._report_health(status="running", started_at=started, finished_at=None, **zero)
        key = os.environ.get("FALCO_TRACERFY_API_KEY", "").strip()
        if requests is None or not key:
            return done("failed", "requests_not_installed" if requests is None else "FALCO_TRACERFY_API_KEY not set")
        client = _supabase()
        if client is None:
            return done("failed", "no_supabase_client")
        try:
            cap = max(0, int(os.environ.get("FALCO_MAX_TRACERFY_PER_RUN") or DEFAULT_MAX_PER_RUN))
        except ValueError:
            cap = DEFAULT_MAX_PER_RUN
        lanes = tuple(x.strip() for x in (os.environ.get("FALCO_TRACERFY_LANES") or ",".join(DEFAULT_LANES)).split(",") if x.strip())

        try:
            candidates = self._candidates(client, lanes)[:cap]
            self.logger.info("tracerfy: %d cleared rows to look up (cap %d, lanes %s)", len(candidates), cap, ",".join(lanes))
            if not candidates:
                return done("zero_yield")
            vendor = self._client(key)
            # Credits must already cover every lookup: with a card on file the
            # vendor bills a shortfall monthly instead of refusing the request.
            if vendor.balance() < len(candidates) * CREDITS_PER_HIT:
                return done("failed", "credit balance is below what this run can use; nothing was looked up")
            for row in candidates:
                group = _d(row.get("pilot_review")).get("owner_group_key")
                if group and group in traced_groups:
                    # The clearance was given before this owner's other record
                    # got a number; the next run's check decides this one.
                    counts["held"] += 1
                    self.logger.info("paid lookup held id=%s reason=owner_group_traced_this_run", row["id"])
                    continue
                query, reason = lookup_input(row)
                if query is None:
                    counts["skipped_input"] += 1
                    self.logger.info("no lookup for id=%s: %s", row["id"], reason)
                    continue
                try:
                    qualified_trace_input(client, row)   # last database operation before the request
                except PaidLookupBlocked as exc:
                    counts["held"] += 1
                    self.logger.info("paid lookup held id=%s reason=%s", row["id"], exc)
                    continue
                counts["attempted"] += 1
                result = read_result(query, vendor.lookup(query))
                # A failed write here stops the run: the lookup is paid for and
                # must not be bought again blind on the next row or the next run.
                phones = self._write(client, row, result)
                counts[result["outcome"]] += 1
                if phones:
                    pending.append((row["id"], phones))
                    if group:
                        traced_groups.add(group)
        except TraceBlocked as exc:
            error = str(exc)
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}\n{tb.format_exc()}"
        # Numbers go on after the last lookup, whatever stopped the loop.
        unwritten = 0
        for row_id, phones in pending:
            try:
                client.table(TABLE).update(phones).eq("id", row_id).execute()
            except Exception as exc:  # noqa: BLE001
                unwritten += 1
                self.logger.error("phone not written id=%s (%s); it is kept under phone_metadata.%s.primary_phone",
                                  row_id, type(exc).__name__, KEY)
        if unwritten and not error:
            error = f"{unwritten} traced number(s) were bought but not written to the phone column"
        if error:
            self.logger.error("FAILED: %s", error.splitlines()[0])
            return done("failed", error)
        return done("ok" if counts["clean"] else "all_dupes" if counts["attempted"] else "zero_yield")


def run() -> dict:
    return TracerfySkipTraceBot().run()


if __name__ == "__main__":
    print({k: v for k, v in run().items()})
