"""RealEstateAPI Property Detail: the recorded loans, value and foreclosure
filing for pre-foreclosure leads that have no recorded loan from a free source.

Why: the free county sources give a recorded deed of trust only in Shelby.
Everywhere else the amortizer has nothing recorded to work from, so no lead
there can be promoted. One Property Detail record carries the open recorded
mortgages (amount, recording date, lender, instrument), the vendor's balance
and value estimates, and any active foreclosure filing.

Verified against the published OpenAPI definition on 2026-12-15
(developer.realestateapi.com/reference/property-detail-api-1):
  POST https://api.realestateapi.com/v2/PropertyDetail, header x-api-key,
  body {"address": "123 Main St, Arlington VA 22205"}, 1 credit a record.
Not verified, because no request has been made: whether a no-match is
charged, and the vendor's terms on storing these fields. Neither is assumed.

Spend rules:
  - Parked unless FALCO_PAID_DATA_ENABLED=1 and the database paid_data
    control is on; both are read again before every request.
  - One request per lead, ever: the outcome (hit, no match or address
    mismatch) is stored and the lead is never looked up again.
  - FALCO_MAX_REALESTATEAPI_PER_RUN caps a run (default 50).
  - No retries. Any transport error or unexpected status stops the run.

What is kept, under phone_metadata.realestateapi_property: loans, estimates
and the foreclosure filing. Owner names, mailing addresses and contact data
in the record are not stored. A record whose house number or ZIP differs
from the lead's address is stored as address_mismatch with no figures.
"""
from __future__ import annotations

import os
import re
import traceback as tb
from datetime import date, datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

try:
    import requests
except ImportError:  # pragma: no cover
    requests = None  # type: ignore

from ._base import BotBase, _supabase
from ._paid import PaidLookupBlocked, paid_run, require_paid_data
from .tracerfy_skip_trace_bot import parse_address

BASE = "https://api.realestateapi.com"
TABLE = "homeowner_requests_staging"
KEY = "realestateapi_property"
DEFAULT_MAX_PER_RUN = 50
DEFAULT_LANES = ("pre_foreclosure",)
COST_PER_RECORD_USD = 0.10


class LookupBlocked(RuntimeError):
    """The vendor could not be used; the run stops without retrying."""


def _d(value: Any) -> Dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _num(value: Any) -> Optional[float]:
    if isinstance(value, bool) or value is None:
        return None
    try:
        n = float(str(value).replace(",", "").replace("$", "").strip())
    except ValueError:
        return None
    return n if n > 0 else None


def _day(value: Any) -> Optional[str]:
    text = str(value or "")[:10]
    try:
        date.fromisoformat(text)
    except ValueError:
        return None
    return text


def lookup_input(row: Dict[str, Any]) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    """The request body for one lead, or (None, why not)."""
    parts = parse_address(row.get("property_address"))
    if not parts:
        return None, "address_not_parsed"
    if not parts["zip"]:
        return None, "zip_missing"
    return {"address": f"{parts['address']}, {parts['city']} {parts['state']} {parts['zip']}"}, None


def _instrument(loan: Dict[str, Any]) -> Optional[str]:
    if loan.get("documentNumber"):
        return f"instrument {loan['documentNumber']}"
    if loan.get("book") and loan.get("page"):
        return f"book {loan['book']} page {loan['page']}"
    return None


def read_record(query: Dict[str, Any], body: Any) -> Dict[str, Any]:
    """Reduce a Property Detail response to what the pipeline keeps."""
    data = _d(_d(body).get("data"))
    if not data:
        return {"outcome": "no_match"}
    found = _d(_d(data.get("propertyInfo")).get("address"))
    asked_house = re.match(r"\d+", query["address"])
    asked_zip = re.search(r"(\d{5})$", query["address"])
    if (not asked_house or not asked_zip or str(found.get("house") or "").strip() != asked_house.group(0)
            or str(found.get("zip") or "")[:5] != asked_zip.group(1)):
        return {"outcome": "address_mismatch"}
    loans = []
    for m in data.get("currentMortgages") if isinstance(data.get("currentMortgages"), list) else []:
        m = _d(m)
        amount, recorded = _num(m.get("amount")), _day(m.get("recordingDate")) or _day(m.get("documentDate"))
        if not amount or not recorded:
            continue
        loans.append({
            "amount": amount, "recorded": recorded, "position": m.get("position"),
            "lender": m.get("lenderName"), "loan_type": m.get("loanType"), "instrument": _instrument(m),
            "rate_pct": _num(m.get("interestRate")), "term": m.get("term"), "term_type": m.get("termType"),
            "maturity": _day(m.get("maturityDate")),
        })
    filings = []
    for f in data.get("foreclosureInfo") if isinstance(data.get("foreclosureInfo"), list) else []:
        f = _d(f)
        if f.get("active") is not True:
            continue
        filings.append({
            "document_type": f.get("documentType"), "recorded": _day(f.get("recordingDate")),
            "auction_date": _day(f.get("auctionDate")), "default_amount": _num(f.get("defaultAmount")),
            "original_loan_amount": _num(f.get("originalLoanAmount")), "opening_bid": _num(f.get("openingBid")),
            "trustee": f.get("trusteeFullName"), "lender": f.get("lenderName"), "case_number": f.get("caseNumber"),
        })
    return {
        "outcome": "hit", "vendor_id": data.get("id"), "loans": loans, "foreclosures": filings,
        "free_clear": data.get("freeClear") if isinstance(data.get("freeClear"), bool) else None,
        "vendor_estimated_balance": _num(data.get("estimatedMortgageBalance")),
        "vendor_open_balance": _num(data.get("openMortgageBalance")),
        "vendor_estimated_value": _num(data.get("estimatedValue")),
        "vendor_estimated_equity": _num(data.get("estimatedEquity")),
        "vendor_updated": _day(data.get("lastUpdateDate")),
    }


class RealEstateAPI:
    def __init__(self, key: str, base: str = BASE, session=None):
        if not key or any(c.isspace() for c in key):
            raise LookupBlocked("Missing or malformed RealEstateAPI key")
        self.base = base
        self.session = session or requests.Session()
        self.session.trust_env = False   # no proxy from the environment sees the key
        self.headers = {"x-api-key": key, "Accept": "application/json", "Content-Type": "application/json",
                        "User-Agent": "FALCO-pipeline/1.0 (+falco.llc)"}

    def property_detail(self, query: Dict[str, Any]) -> Any:
        try:
            response = self.session.post(self.base + "/v2/PropertyDetail", headers=self.headers, json=query,
                                         timeout=(10, 60), allow_redirects=False)
        except requests.RequestException:
            raise LookupBlocked("RealEstateAPI transport failure; no automatic retry") from None
        if response.status_code == 404:
            return {}
        if response.status_code != 200:
            raise LookupBlocked("RealEstateAPI HTTP " + str(response.status_code) + "; no automatic retry")
        try:
            return response.json()
        except ValueError:
            raise LookupBlocked("RealEstateAPI returned invalid JSON") from None


class RealEstateAPIPropertyBot(BotBase):
    name = "realestateapi_property"
    description = "RealEstateAPI property record: recorded loans, value and foreclosure filing for leads with no recorded loan"
    throttle_seconds = 0.0

    def scrape(self) -> List[Any]:
        return []

    def _client(self, key: str) -> RealEstateAPI:
        return RealEstateAPI(key)

    def _candidates(self, client, lanes: Tuple[str, ...]) -> List[Dict[str, Any]]:
        """Reviewed leads with no recorded loan on the card and no earlier lookup, soonest sale first."""
        rows: List[Dict[str, Any]] = []
        start = 0
        while True:
            page = (client.table(TABLE)
                    .select("id,pipeline_lead_key,property_address,trustee_sale_date,phone_metadata,"
                            "lane:raw_payload->pilot_review->>lane,"
                            "known_debt:raw_payload->pilot_review->economics->known_debt")
                    .eq("raw_payload->pilot_review->>route", "first_trace_review")
                    .in_("raw_payload->pilot_review->>lane", list(lanes))
                    .order("id").range(start, start + 199).execute().data) or []
            rows.extend(page)
            if len(page) < 200:
                break
            start += 200
        out = []
        for r in rows:
            meta = _d(r.get("phone_metadata"))
            if KEY in meta or meta.get("rod_lookup"):
                continue    # looked up before, hit or miss, or already has a Register lookup
            debts = r.get("known_debt") if isinstance(r.get("known_debt"), list) else []
            if any(_d(x).get("kind") == "mortgage_original" for x in debts):
                continue    # a free recorded source already covers this lead
            out.append(r)
        out.sort(key=lambda r: (str(r.get("trustee_sale_date") or "9999-12-31"), str(r["id"])))
        return out

    def _write(self, client, row: Dict[str, Any], result: Dict[str, Any]) -> None:
        meta = dict(_d(row.get("phone_metadata")))
        meta[KEY] = {**result, "resolved_at": datetime.now(timezone.utc).isoformat(),
                     "source_label": "RealEstateAPI property record"}
        client.table(TABLE).update({"phone_metadata": meta}).eq("id", row["id"]).execute()

    @paid_run
    def run(self) -> Dict[str, Any]:
        started = datetime.now(timezone.utc)
        counts = {k: 0 for k in ("attempted", "hit", "with_loan", "no_match", "address_mismatch", "skipped_input")}
        error: Optional[str] = None

        def done(status: str, message: Optional[str] = None) -> Dict[str, Any]:
            self._report_health(status=status, started_at=started, finished_at=datetime.now(timezone.utc),
                                fetched_count=counts["attempted"], parsed_count=counts["hit"],
                                staged_count=counts["with_loan"], duplicate_count=0, error_message=message)
            self.logger.info("realestateapi: %s", counts)
            return {"name": self.name, "status": status, **counts, "error": message,
                    "estimated_cost_usd": round(counts["attempted"] * COST_PER_RECORD_USD, 2),
                    "staged": counts["with_loan"], "duplicates": 0, "fetched": counts["attempted"]}

        self._report_health(status="running", started_at=started, finished_at=None,
                            fetched_count=0, parsed_count=0, staged_count=0, duplicate_count=0)
        key = os.environ.get("FALCO_REALESTATEAPI_KEY", "").strip()
        if requests is None or not key:
            return done("failed", "requests_not_installed" if requests is None else "FALCO_REALESTATEAPI_KEY not set")
        client = _supabase()
        if client is None:
            return done("failed", "no_supabase_client")
        try:
            cap = max(0, int(os.environ.get("FALCO_MAX_REALESTATEAPI_PER_RUN") or DEFAULT_MAX_PER_RUN))
        except ValueError:
            cap = DEFAULT_MAX_PER_RUN
        lanes = tuple(x.strip() for x in (os.environ.get("FALCO_REALESTATEAPI_LANES") or ",".join(DEFAULT_LANES)).split(",") if x.strip())

        try:
            candidates = self._candidates(client, lanes)[:cap]
            self.logger.info("realestateapi: %d leads to look up (cap %d, lanes %s)", len(candidates), cap, ",".join(lanes))
            if not candidates:
                return done("zero_yield")
            vendor = self._client(key)
            for row in candidates:
                query, reason = lookup_input(row)
                if query is None:
                    counts["skipped_input"] += 1
                    self.logger.info("no lookup for id=%s: %s", row["id"], reason)
                    continue
                require_paid_data(client)   # both switches, read again before every request
                counts["attempted"] += 1
                result = read_record(query, vendor.property_detail(query))
                # A failed write stops the run: the record is paid for and must
                # not be bought again blind on the next row or the next run.
                self._write(client, row, result)
                counts[result["outcome"]] += 1
                if result.get("loans"):
                    counts["with_loan"] += 1
        except PaidLookupBlocked as exc:
            return done("parked_paid_data", str(exc))
        except LookupBlocked as exc:
            error = str(exc)
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}\n{tb.format_exc()}"
        if error:
            self.logger.error("FAILED: %s", error.splitlines()[0])
            return done("failed", error)
        return done("ok" if counts["with_loan"] else "all_dupes" if counts["attempted"] else "zero_yield")


def run() -> dict:
    return RealEstateAPIPropertyBot().run()


if __name__ == "__main__":
    print(run())
