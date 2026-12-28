"""Mortgage amortizer — replaces "original principal = current balance"
with actual amortized balance for every defensible-mortgage lead.

The math: a loan with original principal P, rate r (monthly), term n
months, and elapsed e months has remaining balance:
  B = P × [(1+r)^n - (1+r)^e] / [(1+r)^n - 1]

Inputs (in priority order):
  1. mortgage_signal.amount + mortgage_signal.match_year + interest_rate
     + loan_term  (HMDA-anchored — uses exact rate + term)
  2. rod_lookup.original_principal + document_date  (ROD-verified — uses
     TN-average 30Y rate for the origination year)
  3. the lane card's recorded deed of trust (raw_payload.pilot_review.
     economics.known_debt, kind mortgage_original, with its source) — uses
     TN-average rate from the loan date. Only an entry that carries the date
     of the loan itself is used (see _pilot_review.loan_date_of): a notice
     entry is dated the day it was published and is never aged from that
  4. nashville_ledger extracted.original_principal + structured.trust_date
     (notice-extracted — uses TN-average rate)

Writes:
  phone_metadata.mortgage_balance_amortized = {
    original_principal, rate_pct, term_years, years_elapsed,
    current_balance, equity_estimate (vs property_value),
    method ('hmda' | 'tn_avg_rate'), confidence
  }
  Promotes current_balance to mortgage_balance column when confidence
  >= 0.65.

Run via:
  python -m src.bots.mortgage_amortizer_bot
"""
from __future__ import annotations

import os
import re
import sys
import traceback as tb
from datetime import date, datetime, timezone
from typing import Any, Dict, List, Optional

from ._base import BotBase, _supabase
from ._slim_read import STAGING, full_rows
from ._pilot_review import loan_date_of
from ._provenance import record_field


# TN-average 30Y fixed mortgage rates by origination year (Freddie Mac PMMS)
# One rate table for every balance estimate (shared with the lien stack).
from ..enrichment.lien_stack import DEFAULT_RATE, TN_AVG_30Y_RATES  # noqa: E402
# Only balances built from a recorded loan document reach mortgage_balance,
# the column the lead quality rules read for equity.
RECORDED_DOT = "recorded_deed_of_trust"
PROMOTE_SOURCES = {"ustitlesearch_rod", "nashville_ledger_extracted", RECORDED_DOT}
DEFAULT_TERM_YEARS = 30


def amortize(
    original_principal: float,
    annual_rate_pct: float,
    term_years: int,
    years_elapsed: float,
) -> float:
    """Standard fixed-rate amortization. Returns remaining principal."""
    if original_principal <= 0:
        return 0.0
    if years_elapsed <= 0:
        return original_principal
    if years_elapsed >= term_years:
        return 0.0
    n = term_years * 12
    paid = min(int(years_elapsed * 12), n)
    r = (annual_rate_pct / 100.0) / 12.0
    if r == 0:
        return original_principal * (1 - paid / n)
    factor_n = (1 + r) ** n
    factor_k = (1 + r) ** paid
    monthly_payment = original_principal * r * factor_n / (factor_n - 1)
    remaining = original_principal * factor_k - monthly_payment * (factor_k - 1) / r
    return max(0.0, remaining)


# Fields that restate the clock or follow from the balance.
_MOVING = {"computed_at", "years_elapsed", "current_balance", "equity_estimate", "first_loan_balance"}
UNCHANGED_SHARE = 0.005


def _same_estimate(previous: Any, new: Dict[str, Any]) -> bool:
    """The stored estimate came from the same loan and still holds to within
    half a percent, so writing it again would add nothing."""
    if not isinstance(previous, dict):
        return False
    if any(previous.get(k) != new.get(k) for k in (set(previous) | set(new)) - _MOVING):
        return False
    old, now = _to_float(previous.get("current_balance")), new["current_balance"]
    if old is None:
        return False
    margin = UNCHANGED_SHARE * max(abs(now), 1.0)
    old_equity, equity = previous.get("equity_estimate"), new["equity_estimate"]
    if (old_equity is None) != (equity is None):
        return False
    return abs(old - now) <= margin and (equity is None or abs(old_equity - equity) <= margin)


def _to_float(s: Any) -> Optional[float]:
    if s is None:
        return None
    try:
        return float(str(s).replace(",", "").replace("$", ""))
    except (ValueError, TypeError):
        return None


def _years_elapsed(origination_iso: str) -> Optional[float]:
    """Parse origination date and return years elapsed to today."""
    if not origination_iso:
        return None
    try:
        if len(origination_iso) >= 10:
            dt = datetime.fromisoformat(origination_iso[:10]).date()
        else:
            dt = datetime.strptime(origination_iso, "%Y").date()
        return (date.today() - dt).days / 365.25
    except Exception:
        return None


def recorded_loan(raw: Any) -> Optional[Dict[str, Any]]:
    """The recorded original loan on the lane card, or None.

    Reads only entries the lane review wrote as mortgage_original with an
    amount, the date of the loan and a named source. An entry dated only by
    the notice that printed it is not a recorded loan here: aging a loan
    from its publication date returned nearly the whole original amount.
    With several, the most recently recorded one is used (the loan a current
    sale notice enforces is usually the latest), and how many were on the
    card is kept."""
    review = raw.get("pilot_review") if isinstance(raw, dict) else None
    economics = review.get("economics") if isinstance(review, dict) else None
    debts = economics.get("known_debt") if isinstance(economics, dict) else None
    found = []
    for d in debts if isinstance(debts, list) else []:
        if not isinstance(d, dict) or d.get("kind") != "mortgage_original":
            continue
        amount, day = _to_float(d.get("amount")), loan_date_of(d)
        source = d.get("source") if isinstance(d.get("source"), dict) else {}
        if day and amount and amount > 0 and source.get("label"):
            found.append({"original_principal": amount, "loan_date": day,
                          "source_label": source["label"], "source_url": source.get("url")})
    if not found:
        return None
    return {**max(found, key=lambda f: f["loan_date"]), "recorded_loans_on_card": len(found)}


def vendor_loan(pm: Any) -> Optional[Dict[str, Any]]:
    """The recorded loan in a stored RealEstateAPI property record, or None.

    Only an open loan that carries its recording reference (instrument, or
    book and page), an amount and a recording date counts: without the
    reference it is a vendor's figure, not a citation of a recorded document.
    The first-position loan is used; with no position given, the latest.

    A first loan that cannot be the debt behind a foreclosure is refused
    whole (None): under $10,000, under 5% of the vendor's value estimate, or
    recorded more than 25 years ago. Those are small liens or long-paid loans
    filed as "first", and a balance built on one would show false equity.
    Every other open loan on the record is returned as a junior lien."""
    record = pm.get("realestateapi_property") if isinstance(pm, dict) else None
    loans = record.get("loans") if isinstance(record, dict) and record.get("outcome") == "hit" else None
    found = []
    for m in loans if isinstance(loans, list) else []:
        if not isinstance(m, dict) or not m.get("instrument"):
            continue
        amount, day = _to_float(m.get("amount")), str(m.get("recorded") or "")[:10]
        try:
            date.fromisoformat(day)
        except ValueError:
            continue
        if amount and amount > 0:
            found.append((m, amount, day))
    if not found:
        return None
    first = [f for f in found if str(f[0].get("position") or "").lower().startswith(("first", "1"))]
    m, amount, day = max(first or found, key=lambda f: f[2])
    value = _to_float(record.get("vendor_estimated_value"))
    age = _years_elapsed(day)
    if amount < 10000 or (value and amount < 0.05 * value) or (age is not None and age > 25):
        return None
    juniors = [{"amount": a, "recorded": d, "instrument": j["instrument"]} for j, a, d in found if j is not m]
    label = f"RealEstateAPI property record: deed of trust {m['instrument']}, recorded {day}"
    if m.get("lender"):
        label += f", {m['lender']}"
    return {"original_principal": amount, "loan_date": day, "source_label": label, "source_url": None,
            "recorded_loans_on_card": len(found), "rate_pct": _to_float(m.get("rate_pct")),
            "junior_liens": juniors}


def _resolve_origination(pm: Dict[str, Any], raw: Any = None) -> Dict[str, Any]:
    """Return the best available (principal, year, rate, term, source)
    from the lead's phone_metadata. Recorded documents first: ROD > notice >
    HMDA. HMDA is a statistical match, kept only as a fallback hint."""
    out: Dict[str, Any] = {}

    sig = pm.get("mortgage_signal") or {}

    # First: the recorded deed of trust (principal + document date)
    rod = pm.get("rod_lookup") or {}
    if isinstance(rod, dict) and rod.get("original_principal") and rod.get("document_date"):
        principal = _to_float(rod["original_principal"])
        try:
            doc_date = rod["document_date"][:10]
            year_int = int(doc_date[:4])
        except Exception:
            year_int = None
        if principal and year_int:
            return {
                "original_principal": principal,
                "origination_year": year_int,
                "rate_pct": rod.get("rate_pct") or TN_AVG_30Y_RATES.get(year_int, DEFAULT_RATE),
                "term_years": DEFAULT_TERM_YEARS,
                "method": "rod+tn_avg_rate",
                "source": "ustitlesearch_rod",
                "confidence": 0.85,
            }

    # Second: the recorded deed of trust on the lane card, with its source
    loan = recorded_loan(raw)
    if loan:
        year_int = int(loan["loan_date"][:4])
        return {
            **loan,
            "origination_year": year_int,
            "rate_pct": TN_AVG_30Y_RATES.get(year_int, DEFAULT_RATE),
            "term_years": DEFAULT_TERM_YEARS,
            "method": "recorded_dot+tn_avg_rate",
            "source": RECORDED_DOT,
            "confidence": 0.8,
        }

    # Then: the same recorded document as a data vendor's record carries it
    loan = vendor_loan(pm)
    if loan:
        year_int = int(loan["loan_date"][:4])
        rate = loan.pop("rate_pct")
        return {
            **loan,
            "origination_year": year_int,
            "rate_pct": rate if rate and 1 <= rate <= 20 else TN_AVG_30Y_RATES.get(year_int, DEFAULT_RATE),
            "term_years": DEFAULT_TERM_YEARS,
            "method": "vendor_recorded_dot+recorded_rate" if rate and 1 <= rate <= 20 else "vendor_recorded_dot+tn_avg_rate",
            "source": RECORDED_DOT,
            "confidence": 0.75,
        }

    # Third: the foreclosure notice's recorded loan amount
    if isinstance(sig, dict) and sig.get("source") == "nashville_ledger_extracted":
        principal = _to_float(sig.get("amount"))
        # trust_date from raw_payload.structured (need to fetch from lead)
        # We'll handle this in the bot's loop by passing raw_payload.
        if principal:
            out = {
                "original_principal": principal,
                "method": "nashville_ledger+tn_avg_rate",
                "source": "nashville_ledger_extracted",
                "confidence": 0.85,
            }
            return out

    # Last: HMDA. A probable loan matched by census tract, year and amount band,
    # not a recorded document, so it never becomes mortgage_balance on its own
    if isinstance(sig, dict) and sig.get("source") == "hmda_match":
        principal = _to_float(sig.get("amount"))
        match_year = sig.get("match_year")
        rate = _to_float(sig.get("interest_rate"))
        term_str = sig.get("loan_term")
        term = _to_float(term_str)
        if principal and match_year:
            try:
                year_int = int(match_year)
            except (ValueError, TypeError):
                year_int = None
            if year_int:
                out = {
                    "original_principal": principal,
                    "origination_year": year_int,
                    "rate_pct": rate or TN_AVG_30Y_RATES.get(year_int, DEFAULT_RATE),
                    "term_years": int(term / 12) if term and term > 60 else DEFAULT_TERM_YEARS,
                    "method": "hmda" if rate else "hmda+tn_avg_rate",
                    "source": "hmda_match",
                    "confidence": sig.get("confidence", 0.65),
                }
                return out

    return out


def _defensible_source(pm: Dict[str, Any], raw: Any = None) -> bool:
    """Only leads whose mortgage figure came from a recorded or matched
    source are amortized: a Register of Deeds lookup, an anchored HMDA match,
    or a figure printed in a Nashville Ledger notice."""
    sig = pm.get("mortgage_signal") or {}
    is_hmda_anchored = (
        isinstance(sig, dict)
        and sig.get("source") == "hmda_match"
        and (sig.get("sale_anchored") or sig.get("year_anchored"))
    )
    is_nl = (
        isinstance(sig, dict)
        and sig.get("source") == "nashville_ledger_extracted"
    )
    return bool(pm.get("rod_lookup") or is_hmda_anchored or is_nl or recorded_loan(raw) or vendor_loan(pm))


def provenance_metadata(origination: Dict[str, Any]) -> Dict[str, Any]:
    """What the history line for a promoted balance says about how it was
    made. Only facts of the loan: the same balance from the same loan must
    produce the same line on every run, or the table's one-row-per-
    observation rule cannot see the repeat. The time elapsed is left out for
    that reason; a balance that really moved is a new value, so a new row."""
    return {"method": origination["method"], "rate_pct": origination["rate_pct"],
            "origination_year": origination["origination_year"]}


def build_estimate(pm: Dict[str, Any], raw_payload: Any, property_value: Any):
    """(origination, estimate record, balance) for one lead, or None when no
    loan with a year is on file. The one place a balance is worked out: the
    daily run and the notice-date repair both call it, so they cannot
    disagree."""
    origination = _resolve_origination(pm, raw_payload)

    # Special case: NL needs trust_date from raw_payload
    if origination.get("source") == "nashville_ledger_extracted":
        raw = raw_payload or {}
        structured = raw.get("structured") or {} if isinstance(raw, dict) else {}
        td = structured.get("trust_date")
        if td:
            m = re.search(r"/(\d{4})", str(td))
            if m:
                yr = int(m.group(1))
                origination["origination_year"] = yr
                origination["rate_pct"] = TN_AVG_30Y_RATES.get(yr, DEFAULT_RATE)
                origination["term_years"] = DEFAULT_TERM_YEARS

    if not origination.get("origination_year") or not origination.get("original_principal"):
        return None

    years_elapsed = (
        date.today().year - origination["origination_year"]
        + 0.5  # mid-year estimate
    )
    if origination.get("loan_date"):   # a recorded date: no mid-year guess
        years_elapsed = _years_elapsed(origination["loan_date"]) or 0
    if years_elapsed < 0:
        years_elapsed = 0
    current_balance = amortize(
        origination["original_principal"],
        origination["rate_pct"],
        origination["term_years"],
        years_elapsed,
    )

    # Other open recorded loans count at their full original
    # amount: no schedule is assumed for a second lien.
    juniors = origination.get("junior_liens") or []
    junior_total = sum(j["amount"] for j in juniors)
    current_balance += junior_total

    avm = _to_float(property_value)
    equity = (avm - current_balance) if avm else None

    amort_record = {
        "original_principal": origination["original_principal"],
        "rate_pct": origination["rate_pct"],
        "term_years": origination["term_years"],
        "origination_year": origination["origination_year"],
        "years_elapsed": round(years_elapsed, 2),
        "current_balance": round(current_balance, 2),
        "equity_estimate": round(equity, 2) if equity is not None else None,
        "method": origination["method"],
        "source": origination["source"],
        "confidence": origination.get("confidence", 0.65),
        "computed_at": datetime.now(timezone.utc).isoformat(),
    }
    if origination["source"] == RECORDED_DOT:
        amort_record.update(
            loan_date=origination["loan_date"], source_label=origination["source_label"],
            source_url=origination.get("source_url"),
            recorded_loans_on_card=origination["recorded_loans_on_card"], is_estimate=True,
            junior_liens=juniors, junior_liens_total=round(junior_total, 2),
            first_loan_balance=round(current_balance - junior_total, 2),
            basis=("Scheduled balance of the recorded original loan at "
                   + ("its recorded rate" if origination["method"].endswith("recorded_rate")
                      else "the average 30-year rate for its year")
                   + (f", plus {len(juniors)} later recorded loan(s) at the original amount"
                      if juniors else "")
                   + ". Not a payoff: a loan in default usually owes more."))
    return origination, amort_record, current_balance


class MortgageAmortizerBot(BotBase):
    name = "mortgage_amortizer"
    description = (
        "Amortizes original principal forward to today's current balance "
        "using exact HMDA rate (when available) or TN-average rate. "
        "Replaces 'mortgage_balance = original principal' on every "
        "defensible-mortgage lead."
    )
    throttle_seconds = 0
    expected_min_yield = 0
    max_leads_per_run = 1000

    def scrape(self) -> List[Any]:
        return []

    def run(self) -> Dict[str, Any]:
        started = datetime.now(timezone.utc)
        self._report_health(
            status="running", started_at=started, finished_at=None,
            fetched_count=0, parsed_count=0, staged_count=0, duplicate_count=0,
        )

        client = _supabase()
        if client is None:
            return self._fail(started, "no_supabase_client")

        attempted = 0
        amortized = 0
        skipped_no_origination = 0
        unchanged = 0
        read_error: Optional[str] = None
        promoted = 0
        sample = os.environ.get("FALCO_AMORTIZER_SAMPLE") == "1"

        for table in ("homeowner_requests_staging", "homeowner_requests"):
            page = 0
            while True:
                try:
                    # Light scan: the two phone_metadata keys the gate
                    # reads. Rejected staging rows are not read at all. The
                    # full row is fetched only for leads that pass the gate.
                    r = client.table(table).select(
                        "id, rod_lookup:phone_metadata->rod_lookup, "
                        "mortgage_signal:phone_metadata->mortgage_signal, "
                        "known_debt:raw_payload->pilot_review->economics->known_debt, "
                        "realestateapi_property:phone_metadata->realestateapi_property"
                    )
                    if table == STAGING:
                        r = r.neq("staging_status", "rejected")
                    # Ordered: this loop updates the table it is paging, and an
                    # unordered page can repeat or skip the rows just written.
                    r = r.order("id").range(page * 1000, (page + 1) * 1000 - 1).execute()
                    rows = getattr(r, "data", None) or []
                    if not rows:
                        break
                    wanted = [x["id"] for x in rows if _defensible_source(
                        x, {"pilot_review": {"economics": {"known_debt": x.get("known_debt")}}})]
                    full = full_rows(
                        client, table,
                        "id, county, phone_metadata, mortgage_balance, "
                        "property_value, raw_payload, owner_name_records",
                        wanted,
                    )
                    for lead in (full[i] for i in wanted if i in full):
                        pm = lead.get("phone_metadata") or {}
                        if not isinstance(pm, dict):
                            continue
                        # Only process defensible-source leads
                        if not _defensible_source(pm, lead.get("raw_payload")):
                            continue

                        attempted += 1
                        built = build_estimate(pm, lead.get("raw_payload"), lead.get("property_value"))
                        if built is None:
                            skipped_no_origination += 1
                            continue
                        origination, amort_record, current_balance = built
                        years_elapsed, equity = amort_record["years_elapsed"], amort_record["equity_estimate"]
                        amortized += 1

                        if sample:
                            self.logger.info(
                                f"  SAMPLE id={lead['id'][:8]} "
                                f"orig=${origination['original_principal']:,.0f} "
                                f"({origination['origination_year']}, {origination['rate_pct']:.2f}%, "
                                f"{origination['term_years']}yr, {years_elapsed:.1f}yr elapsed) "
                                f"-> ${current_balance:,.0f} "
                                f"equity=${equity:,.0f}" if equity else f"avm=?"
                            )
                            continue

                        # Write back
                        previous = pm.get("mortgage_balance_amortized")
                        pm["mortgage_balance_amortized"] = amort_record
                        update: Dict[str, Any] = {"phone_metadata": pm}
                        # Promote amortized current_balance to mortgage_balance
                        # for high-confidence leads
                        if amort_record["confidence"] >= 0.65 and origination["source"] in PROMOTE_SOURCES:
                            update["mortgage_balance"] = int(round(current_balance))
                            promoted += 1
                        # The balance moves about once a year. Rewriting the row and
                        # adding a history line on every run stored the same figure
                        # hundreds of times per lead.
                        in_step = ("mortgage_balance" not in update or (
                            isinstance(previous, dict) and previous.get("current_balance") is not None
                            and _to_float(lead.get("mortgage_balance")) == round(previous["current_balance"])))
                        if in_step and _same_estimate(previous, amort_record):
                            unchanged += 1
                            continue
                        try:
                            client.table(table).update(update).eq("id", lead["id"]).execute()
                        except Exception as e:
                            self.logger.warning(f"  update failed id={lead['id']}: {e}")
                            continue
                        if (
                            update.get("mortgage_balance")
                            and table == "homeowner_requests"
                        ):
                            try:
                                record_field(
                                    client, lead["id"], "mortgage_balance",
                                    int(round(current_balance)),
                                    "amortized:" + origination["source"],
                                    confidence=amort_record["confidence"],
                                    metadata=provenance_metadata(origination),
                                )
                            except Exception:
                                pass

                    if len(rows) < 1000:
                        break
                    page += 1
                except Exception as e:
                    self.logger.error(f"page query error {table}: {e}")
                    read_error = f"{table}_read_incomplete: {type(e).__name__}"
                    break

        self.logger.info(
            f"attempted={attempted} amortized={amortized} "
            f"promoted={promoted} unchanged={unchanged} skipped={skipped_no_origination}"
        )
        finished = datetime.now(timezone.utc)
        self._report_health(
            status="failed" if read_error else "ok", started_at=started, finished_at=finished,
            fetched_count=attempted, parsed_count=amortized,
            staged_count=promoted, duplicate_count=unchanged,
            error_message=read_error,
        )
        return {
            "name": self.name, "status": "failed" if read_error else "ok", "error": read_error,
            "attempted": attempted, "amortized": amortized,
            "promoted": promoted, "skipped": skipped_no_origination,
            "fetched": attempted, "staged": promoted, "duplicates": unchanged,
        }

    def _fail(self, started, msg: str) -> Dict[str, Any]:
        finished = datetime.now(timezone.utc)
        self._report_health(
            status="failed", started_at=started, finished_at=finished,
            fetched_count=0, parsed_count=0, staged_count=0, duplicate_count=0,
            error_message=msg,
        )
        return {"name": self.name, "status": "failed", "error": msg,
                "fetched": 0, "staged": 0, "duplicates": 0}


def run() -> dict:
    bot = MortgageAmortizerBot()
    return bot.run()


if __name__ == "__main__":
    print(run())
