"""
Williamson County Appointments of Substitute Trustee, from TitleSearcher
(https://www.titlesearcher.com), on pay-as-you-go funds.

In Tennessee a lender records an Appointment of Substitute Trustee before it
advertises a non-judicial foreclosure sale, so this is the earliest public
foreclosure signal. Williamson recorded about ten between 2026-11-01 and
2026-12-31.

TitleSearcher has no search by document type alone: every search needs a
name. The substitute trustee is a party on every appointment and a dozen
firms do nearly all of them, so each run:

  1. searches each firm in TRUSTEE_SEARCHES for appointments (type AT) in
     the last days_back days. The search and its hit counts are free;
  2. opens a firm's index name only when it shows more filings than are
     already staged under it. Opening a name is the one charge: $0.25 on
     pay-as-you-go, whatever the number of filings. The site asks for
     confirmation first; the bot reads the amount off that page and never
     confirms more than MAX_RATE, or more than the run's cap in total;
  3. reads the trust deed's instrument page for the loan amount, the loan
     date, the borrowers and the subdivision and lot. No charge was asked
     for instrument pages on 2026-12-31;
  4. finds the parcel on the free Franklin and Brentwood parcel layers (see
     _williamson_parcel_match.py). A filing with no certain match is staged
     without an address.

Spend: the bot counts its own confirmed opens. The account's balance page
still showed the full deposit after five confirmed opens on 2026-12-31, so
it is not trusted as a meter. FALCO_TITLESEARCHER_MAX_SPEND_PER_RUN is the
cap in dollars (default 2.00). Document images ($2.00 each) are never
requested. A filing by a trustee outside TRUSTEE_SEARCHES is not seen.

Access rules: TitleSearcher is run by Business Information Systems, the
vendor of the Davidson portal. Its terms bar resale of the data. This runs
only on the written consent Patrick reports receiving from the vendor on
2026-12-30: scripted access for FALCO's own use, and the data is never sold
or handed on as data. Three seconds between requests.

Off unless FALCO_TITLESEARCHER_ENABLED=1, the paid-data switch
(FALCO_PAID_DATA_ENABLED=1) is on, and FALCO_TITLESEARCHER_USERNAME /
FALCO_TITLESEARCHER_PASSWORD are set. Check a new setup without writing
anything (it spends up to the cap, 25 cents a name):

    python -m src.bots.titlesearcher_substitute_trustee_bot --dry-run [--env-file PATH]

Distress type: SUBSTITUTION_OF_TRUSTEE.
"""

from __future__ import annotations

import json
import os
import sys
from datetime import date, timedelta
from typing import Any, Dict, List, Optional

from ._base import BotBase, LeadPayload, _supabase
from ._paid import paid_data_enabled
from ._shelby_register import years_since
from ._titlesearcher import (BASE, LOAN_DOC, billed_rate, csrf_token, deed_of_trust_ref, is_trustee_name, open_params,
                             parse_detail, parse_names, parse_rows, search_params, signed_in)
from ._williamson_parcel_match import COUNTY_FIELDS, FRANKLIN_FIELDS, candidates, choose, owner_where, parcels_where
from .davidson_substitute_trustee_bot import DavidsonSubstituteTrusteeBot, PortalUnavailable, split
from .ustitlesearch_rod_bot import DEFAULT_RATE, TN_AVG_30Y_RATES, _amortize
from .williamson_assessor_bot import BRENTWOOD, FRANKLIN

COUNTY = "Williamson"
COUNTY_NUMBER = "T4"    # countySearchPage.php?cnum=
# One search word per foreclosure trustee active in Tennessee. Each is a free
# search; only index names that read as a trustee firm are ever opened.
TRUSTEE_SEARCHES = ("RUBIN", "BROCK", "MACKIE", "WILSON", "SHAPIRO", "MCCALLA", "ALDRIDGE", "ROBERTSON", "PADGETT",
                    "FOUNDATION", "CLEAR", "NESTOR", "LOGS", "MARINOSCI", "ALBERTELLI", "ALAW", "VYLLA", "WESTERN",
                    "NATIONWIDE")
MAX_RATE = 0.25         # the posted pay-as-you-go charge to open a name
DEFAULT_CAP = 2.00


def configured() -> bool:
    env = os.environ.get
    return (env("FALCO_TITLESEARCHER_ENABLED", "").strip() == "1" and paid_data_enabled()
            and bool(env("FALCO_TITLESEARCHER_USERNAME", "").strip())
            and bool(env("FALCO_TITLESEARCHER_PASSWORD", "")))


def spend_cap() -> float:
    """Dollars a run may spend. A value that does not read as a number, or a
    negative one, spends nothing."""
    raw = os.environ.get("FALCO_TITLESEARCHER_MAX_SPEND_PER_RUN", "").strip()
    if not raw:
        return DEFAULT_CAP
    try:
        return max(float(raw), 0.0)
    except ValueError:
        return 0.0


def names_to_open(names: List[Dict[str, Any]], staged: List[Dict[str, Any]]) -> List[str]:
    """Index names of one search that show more filings than are staged under
    them. staged: [{trustees: [...]}] for filings already held in the window."""
    out = []
    for entry in names:
        if not is_trustee_name(entry["name"]) or entry["hits"] <= 0:
            continue
        held = sum(1 for row in staged if entry["name"] in (row.get("trustees") or []))
        if entry["hits"] > held:
            out.append(entry["name"])
    return out


def build_lead(bot: BotBase, row: Dict[str, Any], dot: Optional[Dict[str, Any]], today: Optional[date] = None,
               parcel: Optional[Dict[str, Any]] = None) -> Optional[LeadPayload]:
    if not row["grantors"]:
        return None
    parties = split(row, dot)
    borrower_found = bool(parties["borrowers"])
    if not borrower_found:
        # Stage it anyway: an unstaged filing is paid for again on every run.
        parties = {**parties, "basis": "unidentified"}
    lender = parties["lenders"][0] if parties["lenders"] else None
    ref = deed_of_trust_ref(row)
    loan: Dict[str, Any] = {}
    balance = None
    if dot and dot.get("consideration") and dot.get("recorded"):
        rate = TN_AVG_30Y_RATES.get(int(dot["recorded"][:4]), DEFAULT_RATE)
        balance = round(_amortize(float(dot["consideration"]), rate, years_since(dot["recorded"], today)), -2)
        loan = {"original_amount": dot["consideration"], "loan_date": dot["recorded"],
                "rate_assumed_pct": rate, "amortized_balance": balance,
                "method": "scheduled amortization; a defaulted loan's payoff is usually higher"}
    where = f"book {row['book']} page {row['page']}" if row.get("book") else f"inst. {row['instrument']}"
    note = f"Substitute trustee appointed {row['recorded'] or '?'} ({COUNTY} {where})"
    if lender:
        note += f" by {lender}"
    if row["grantees"]:
        note += f"; trustee {', '.join(row['grantees'])}"
    if not borrower_found:
        note += ". Borrower not identified; check the filing."
    legal = ", ".join(f"{label} {dot[key]}" for label, key in (("lot", "lot"), ("section", "section"), ("block", "block"))
                      if dot and dot.get(key))
    if dot and dot.get("subdivision"):
        legal = f"{legal}, {dot['subdivision']}".strip(", ")
    if parcel:
        note += f". Address from the county parcel layers ({parcel['basis'].replace('_', ' ')})"
        note += f"; legal: {parcel['legal']}." if parcel.get("legal") else "."
        if not parcel.get("total_appraisal"):
            note += " No current county value: the parcel is outside the Franklin layer."
    else:
        note += f". No certain parcel match; legal: {legal}." if legal else ". No street address on the register."
    checked = (today or date.today()).isoformat()
    return LeadPayload(
        bot_source=bot.name,
        pipeline_lead_key=bot.make_lead_key(bot.name, f"williamson|{row['instrument']}"),
        distress_type="SUBSTITUTION_OF_TRUSTEE",
        county=COUNTY,
        property_address=parcel["address"] if parcel else None,
        full_name=parties["borrowers"][0] if borrower_found else None,
        owner_name_records="; ".join(parties["borrowers"]) or None,
        mortgage_balance=balance,
        source_url=BASE,   # pages sit behind the sign-in; the instrument number is the reference
        admin_notes=note,
        raw_payload={
            "source": "titlesearcher", "state": "TN", "instrument": row["instrument"], "code": row["code"],
            "book": row.get("book"), "page": row.get("page"),
            "recorded": row["recorded"], "lenders": parties["lenders"], "borrowers": parties["borrowers"],
            "party_basis": parties["basis"], "substitute_trustees": row["grantees"],
            "deed_of_trust": ref, "appointment_cross_references": row["xrefs"] or None,
            "deed_of_trust_grantees": (dot or {}).get("grantees") or None,
            "description": row.get("description"),
            "lot": (dot or {}).get("lot"), "section": (dot or {}).get("section"), "block": (dot or {}).get("block"),
            "subdivision": (dot or {}).get("subdivision"), "parcel_id": (parcel or {}).get("apn"),
            # parcel_id, checked_on and source_url are the names the pretrace
            # check reads a county owner record by.
            "parcel_match": ({**parcel, "parcel_id": parcel.get("apn"), "checked_on": checked} if parcel else None),
            "loan": loan or None,
            "dot_checked_at": checked if dot else None,
        },
    )


class TitleSearcherSubstituteTrusteeBot(DavidsonSubstituteTrusteeBot):
    name = "titlesearcher_substitute_trustee"
    description = "Williamson County Appointments of Substitute Trustee (earliest foreclosure signal), TitleSearcher pay-as-you-go"
    throttle_seconds = 3.0
    expected_min_yield = 0      # about five filings a month
    frozen_after_runs = 10_000

    days_back = 21
    max_new_per_run = 12
    dry_run = False
    spent = 0.0

    def run(self) -> Dict[str, Any]:
        if not configured():
            return {"name": self.name, "status": "off", "fetched": 0, "staged": 0, "duplicates": 0,
                    "error": "FALCO_TITLESEARCHER_ENABLED is not 1, paid data is off, or the sign-in is not set"}
        result = BotBase.run(self)
        if isinstance(result, dict):
            result["spent_usd"] = round(self.spent, 2)
        return result

    def _sign_in(self) -> None:
        page = self._request("sign-in page", "GET", BASE + "/index.php")
        if signed_in(page.text):
            raise PortalUnavailable("sign-in: the session was already signed in; nothing was read")
        token = csrf_token(page.text)
        if not token:
            raise PortalUnavailable("sign-in: the page carried no form token")
        res = self._request("sign-in", "POST", BASE + "/countySelect.php", data={
            "csrf_token": token, "userName": os.environ["FALCO_TITLESEARCHER_USERNAME"].strip(),
            "password": os.environ["FALCO_TITLESEARCHER_PASSWORD"], "loginb": "Go"})
        if not signed_in(res.text):
            raise PortalUnavailable("sign-in: user and password not accepted")
        self._signed_in = True
        res = self._request("county", "GET", BASE + "/countySearchPage.php", params={"cnum": COUNTY_NUMBER})
        if COUNTY.upper() not in res.text.upper():
            raise PortalUnavailable("county: the site did not open the county asked for")

    def _sign_out(self) -> None:
        if not getattr(self, "_signed_in", False):
            return
        self._signed_in = False
        try:
            self._request("sign-out", "GET", BASE + "/index.php", params={"logout": "1"})
        except PortalUnavailable as exc:
            self.logger.error(f"{exc}. The session may still be open on the site.")

    def _staged(self, start: date) -> List[Dict[str, Any]]:
        """Filings already staged in the window: lead key and trustee names."""
        client = None if self.dry_run else _supabase()
        if client is None:
            return []
        res = (client.table("homeowner_requests_staging").select("pipeline_lead_key,raw_payload")
               .eq("bot_source", self.name).gte("staged_at", (start - timedelta(days=7)).isoformat()).limit(500).execute())
        out = []
        for row in res.data or []:
            raw = row.get("raw_payload") if isinstance(row.get("raw_payload"), dict) else {}
            if (raw.get("recorded") or "") >= start.isoformat():
                out.append({"key": row["pipeline_lead_key"], "trustees": raw.get("substitute_trustees") or []})
        return out

    def _open(self, index_name: str, cap: float) -> Optional[List[Dict[str, Any]]]:
        """The filings under one name of the search just run, or None when it
        was not opened. Spends at most MAX_RATE, and only inside the cap."""
        page = self._request("open name", "GET", BASE + "/nameSearch.php", params=open_params(index_name))
        rate = billed_rate(page.text)
        if rate is None:
            rows = parse_rows(page.text)
            if rows:
                return rows   # already open in this session; nothing was asked for
            raise PortalUnavailable("open name: neither a charge notice nor a list of filings came back")
        if rate > MAX_RATE:
            self.logger.warning(f"the site asked ${rate:.2f} to open a name, over the ${MAX_RATE:.2f} expected; not opened")
            return None
        if self.spent + rate > cap + 1e-9:
            return None
        # Count it before asking: a charge that may have been made is a charge.
        self.spent += rate
        page = self._request("confirm charge", "GET", BASE + "/nameSearch.php", params=open_params(index_name, rate))
        return parse_rows(page.text)

    def _collect(self) -> List[LeadPayload]:
        end = self._today()
        start = end - timedelta(days=self.days_back)
        cap = spend_cap()
        staged = self._staged(start)
        rows: Dict[str, Dict[str, Any]] = {}
        capped = 0
        for word in TRUSTEE_SEARCHES:
            res = self._request("search", "GET", BASE + "/nameSearch.php",
                                params=search_params(word, start.strftime("%m/%d/%Y"), end.strftime("%m/%d/%Y")))
            names = parse_names(res.text)
            if names is None:
                raise PortalUnavailable("search: the site did not return a search result")
            for index_name in names_to_open(names, staged):
                if self.spent + MAX_RATE > cap + 1e-9:
                    capped += 1
                    continue
                found = self._open(index_name, cap)
                for row in found or []:
                    if row["code"] == "AT" and start.isoformat() <= (row["recorded"] or "") <= end.isoformat():
                        rows.setdefault(row["instrument"], row)
        if capped:
            self.logger.warning(f"spend cap ${cap:.2f} reached; {capped} name(s) with new filings wait for the next run")
        self.logger.info(f"{len(rows)} appointment(s) {start} to {end}; spent ${self.spent:.2f} of ${cap:.2f}")
        keyed = {self.make_lead_key(self.name, f"williamson|{inst}"): row for inst, row in rows.items()}
        known = {r["key"] for r in staged} | (set() if self.dry_run else self._known(set(keyed)))
        fresh = sorted((row for key, row in keyed.items() if key not in known),
                       key=lambda row: (row["recorded"], row["instrument"]), reverse=True)
        leads: List[LeadPayload] = []
        for row in fresh[:self.max_new_per_run]:
            ref = deed_of_trust_ref(row)
            dot = None
            if ref:
                try:
                    page = self._request("trust deed", "GET", BASE + "/viewDetails.php",
                                         params={"instNum": ref["instrument"], "year": ref["year"] or ""})
                except PortalUnavailable as exc:
                    self.logger.warning(f"{exc}; the rest wait for the next run")
                    break
                if billed_rate(page.text) is not None:
                    self.logger.warning("the site asked for a charge to read an instrument page; not confirmed")
                    break
                dot = parse_detail(page.text)
                if dot.get("instrument") != ref["instrument"] or not LOAN_DOC.search(dot.get("doc_type") or ""):
                    dot = None  # not the page asked for, or not a trust deed
            parcel = None
            if dot:
                try:
                    parcel = self._parcel(dot, split(row, dot)["borrowers"])
                except PortalUnavailable as exc:
                    self.logger.warning(f"{exc}; this filing and the rest wait for the next run")
                    break
            lead = build_lead(self, row, dot, today=end, parcel=parcel)
            if lead:
                leads.append(lead)
        self.logger.info(f"staging {len(leads)} lead(s), {sum(1 for l in leads if l.mortgage_balance)} with a loan, "
                         f"{sum(1 for l in leads if l.property_address)} with an address")
        return leads

    def _layer(self, url: str, where: str, fields: str) -> List[Dict[str, Any]]:
        res = self.fetch(url, params={"where": where, "outFields": fields, "returnGeometry": "false", "f": "json"})
        try:
            data = res.json() if res is not None and res.status_code == 200 else None
        except ValueError:
            data = None
        if not isinstance(data, dict) or "features" not in data:
            raise PortalUnavailable("parcel layer: no answer")
        return data["features"]

    def _parcel(self, dot: Dict[str, Any], borrowers: List[str]) -> Optional[Dict[str, Any]]:
        """The filing's parcel, or None when no match is certain. Up to three
        requests: two borrowers on the county layer, then the Franklin layer."""
        found: Dict[str, Dict[str, Any]] = {}
        for borrower in borrowers[:2]:
            where = owner_where(borrower)
            if where:
                found.update(candidates(self._layer(BRENTWOOD, where, COUNTY_FIELDS), borrowers))
        if not found:
            return None
        where = parcels_where(sorted(found)[:20])
        return choose(found, self._layer(FRANKLIN, where, FRANKLIN_FIELDS) if where else [], dot)


def run() -> dict:
    return TitleSearcherSubstituteTrusteeBot().run()


def dry_run(limit: int = 6) -> dict:
    """Sign in, search, open names inside the cap, read a few trust deeds and
    print what would be staged. Writes nothing, but the opens are charged."""
    if not configured():
        return {"status": "off", "error": "set FALCO_TITLESEARCHER_ENABLED=1, FALCO_PAID_DATA_ENABLED=1 and the user and password"}
    bot = TitleSearcherSubstituteTrusteeBot()
    bot.dry_run = True
    bot.max_new_per_run = limit
    try:
        leads = bot.scrape()
    except PortalUnavailable as exc:
        return {"status": "failed", "error": str(exc), "spent_usd": round(bot.spent, 2)}
    return {"status": "ok", "spent_usd": round(bot.spent, 2), "would_stage": [
        {"instrument": l.raw_payload["instrument"], "recorded": l.raw_payload["recorded"],
         "borrowers": l.raw_payload["borrowers"], "lenders": l.raw_payload["lenders"],
         "loan": l.raw_payload["loan"], "lot": l.raw_payload["lot"], "subdivision": l.raw_payload["subdivision"],
         "address": l.property_address, "parcel_match": l.raw_payload["parcel_match"]} for l in leads]}


if __name__ == "__main__":
    if "--env-file" in sys.argv:   # a worktree has no .env of its own
        from dotenv import load_dotenv
        load_dotenv(sys.argv[sys.argv.index("--env-file") + 1], override=False)
    print(json.dumps(dry_run() if "--dry-run" in sys.argv else run(), indent=2, default=str))
    sys.exit(0)
