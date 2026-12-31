"""
Davidson County Appointments of Substitute Trustee, from the Register of
Deeds subscriber portal (https://davidsonportal.com).

In Tennessee a lender records an Appointment of Substitute Trustee before it
advertises a non-judicial foreclosure sale, so this is the earliest public
foreclosure signal. Davidson records about three a business day (36 between
2026-12-14 and 2026-12-30).

Per filing:
  1. the search results row gives the instrument, recording date, the
     borrower(s) and lender (grantors), the new trustee (grantee) and a
     link to the deed of trust;
  2. the deed of trust's page gives the borrowers on the loan, the lender,
     the recorded consideration (the original loan amount), the loan's
     recording date and the lot and subdivision.
That is one detail request per filing. The loan is amortized forward at the
year's average 30-year rate for a rough payoff; a loan in default is usually
owed more, so it is stored as an estimate.

The portal shows no street address and Parcel is usually blank. The address
comes from Metro Nashville's free public parcel layer, matched on the deed
of trust's lot and subdivision and the borrowers (see
_davidson_parcel_match.py for the three accepted matches). A filing with no
certain match is staged without an address. If the parcel layer does not
answer, the filing is left for the next run instead.

Access rules: the portal is a paid subscription ($50 a month, one user) run
by Business Information Systems. Its sister site's posted terms bar access
other than through the provided interface, so this runs only on the written
consent Patrick reports receiving from the vendor on 2026-12-30: scripted
access for FALCO's own use, and the data is never sold or handed on as
data. Document images (view_image.php) are never requested. Five seconds
between requests, at most 12 detail requests a run.

One sign-in at a time per user. If the user is already signed in somewhere
else, the run stops without ending that session. Every run signs out when
it finishes so the account is free again.

Off unless FALCO_DAVIDSON_PORTAL_ENABLED=1 and
FALCO_DAVIDSON_PORTAL_USERNAME / FALCO_DAVIDSON_PORTAL_PASSWORD are set.
Check a new setup without writing anything:

    python -m src.bots.davidson_substitute_trustee_bot --dry-run [--env-file PATH]

Distress type: SUBSTITUTION_OF_TRUSTEE.
"""

from __future__ import annotations

import json
import os
import random
import sys
import time
from datetime import date, timedelta
from typing import Any, Dict, List, Optional

from ._base import BotBase, LeadPayload
from ._davidson_parcel_match import (FIELDS, LAYER, choose_by_deed, choose_by_legal, choose_by_owner, deed_where,
                                     legal_where, owner_where)
from ._davidson_portal import (BASE, LAND, LOAN_DOC, deed_of_trust_ref, detail_url, is_search_page, parse_detail,
                               parse_results, search_form)
from ._shelby_register import _LENDERISH, split_parties, years_since
from .shelby_substitute_trustee_bot import ShelbySubstituteTrusteeBot
from .ustitlesearch_rod_bot import DEFAULT_RATE, TN_AVG_30Y_RATES, _amortize

USER_API = BASE + "/axios/user.axios.php"
# The fields the portal's own sign-in script carries to index.php.
_HANDOFF = (("UserID", "AccountID"), ("User", "UserName"), ("SuperAdmin", "SuperAdmin"), ("Admin", "Admin"),
            ("ParentID", "ParentAccountID"), ("LandRecords", "LandRecords"), ("EFile", "EFile"),
            ("Escrow", "Escrow"), ("DeactiveDate", "DeactiveDate"), ("FullName", "FullName"),
            ("Password", "Password"), ("AccountStatus", "AccountStatus"),
            ("ShowColumnMessage", "ShowColumnMessage"))


def _js(value: Any) -> str:
    """A value as the portal's own script would write it into an address."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


class PortalUnavailable(RuntimeError):
    """Sign-in or a page read did not work. The message never holds a URL,
    because the portal's sign-in passes account fields in one."""


def configured() -> bool:
    env = os.environ.get
    return (env("FALCO_DAVIDSON_PORTAL_ENABLED", "").strip() == "1"
            and bool(env("FALCO_DAVIDSON_PORTAL_USERNAME", "").strip())
            and bool(env("FALCO_DAVIDSON_PORTAL_PASSWORD", "")))


def split(row: Dict[str, Any], dot: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    """Borrowers and lenders on an appointment."""
    parties = split_parties(row["grantors"], (dot or {}).get("grantors") or None)
    if parties["basis"] == "deed_of_trust":
        # A person on the appointment who is not on the deed of trust is the
        # borrower under another name (married, maiden), not a lender.
        people = [n for n in parties["lenders"] if not _LENDERISH.search(n)]
        parties = {**parties, "borrowers": parties["borrowers"] + people,
                   "lenders": [n for n in parties["lenders"] if n not in people]}
    return parties


def build_lead(bot: BotBase, row: Dict[str, Any], dot: Optional[Dict[str, Any]], today: Optional[date] = None,
               parcel: Optional[Dict[str, Any]] = None) -> Optional[LeadPayload]:
    if not row["grantors"]:
        return None
    parties = split(row, dot)
    borrower_found = bool(parties["borrowers"])
    if not borrower_found:
        # Stage it anyway: an unstaged filing is re-read on every run.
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
    note = f"Substitute trustee appointed {row['recorded'] or '?'} (Davidson inst. {row['instrument']})"
    if lender:
        note += f" by {lender}"
    if row["grantees"]:
        note += f"; trustee {', '.join(row['grantees'])}"
    if not borrower_found:
        note += ". Borrower not identified; check the filing."
    legal = ", ".join(f"{label} {dot[key]}" for label, key in (("lot", "lot"), ("unit", "unit"), ("block", "block"))
                      if dot and dot.get(key))
    if dot and dot.get("subdivision"):
        legal = f"{legal}, {dot['subdivision']}".strip(", ")
    if parcel:
        note += f". Address from the Metro parcel layer ({parcel['basis'].replace('_', ' ')}); legal: {parcel['legal']}."
        if not parcel["owner_is_borrower"]:
            note += f" Assessor owner is {parcel['owner']}, not the borrower: check for a sale."
    else:
        note += f". No certain parcel match; legal: {legal}." if legal else ". No street address on the register."
    return LeadPayload(
        bot_source=bot.name,
        pipeline_lead_key=bot.make_lead_key(bot.name, f"davidson|{row['instrument']}"),
        distress_type="SUBSTITUTION_OF_TRUSTEE",
        county="Davidson",
        property_address=parcel["address"] if parcel else None,
        full_name=parties["borrowers"][0] if borrower_found else None,
        owner_name_records="; ".join(parties["borrowers"]) or None,
        mortgage_balance=balance,
        source_url=BASE,   # pages sit behind the sign-in; the instrument number is the reference
        admin_notes=note,
        raw_payload={
            "source": "davidson_portal", "state": "TN", "instrument": row["instrument"], "code": row["code"],
            "recorded": row["recorded"], "lenders": parties["lenders"], "borrowers": parties["borrowers"],
            "party_basis": parties["basis"], "substitute_trustees": row["grantees"],
            "deed_of_trust": ref, "appointment_cross_references": row["xrefs"] or None,
            "deed_of_trust_grantees": (dot or {}).get("grantees") or None,
            "description": row.get("description"),
            "lot": (dot or {}).get("lot"), "unit": (dot or {}).get("unit"), "block": (dot or {}).get("block"),
            "subdivision": (dot or {}).get("subdivision"), "parcel_id": (dot or {}).get("parcel_id") or (parcel or {}).get("apn"),
            # parcel_id, checked_on and source_url are the names the pretrace
            # check reads a county owner record by.
            "parcel_match": ({**parcel, "parcel_id": parcel.get("apn"), "source_url": LAYER,
                              "checked_on": (today or date.today()).isoformat()} if parcel else None),
            "loan": loan or None,
            "dot_checked_at": (today or date.today()).isoformat() if dot else None,
        },
    )


class DavidsonSubstituteTrusteeBot(BotBase):
    name = "davidson_substitute_trustee"
    description = "Davidson County Appointments of Substitute Trustee (earliest foreclosure signal), subscriber portal"
    throttle_seconds = 5.0
    expected_min_yield = 0      # weekends and holidays record nothing
    frozen_after_runs = 10_000

    days_back = 21
    # One detail request each. About three new filings a business day.
    max_new_per_run = 12
    dry_run = False

    _known = ShelbySubstituteTrusteeBot._known

    def run(self) -> Dict[str, Any]:
        if not configured():
            # No health row: a bot that is switched off is not a silent source.
            return {"name": self.name, "status": "off", "fetched": 0, "staged": 0, "duplicates": 0,
                    "error": "FALCO_DAVIDSON_PORTAL_ENABLED is not 1 or the portal sign-in is not set"}
        return super().run()

    def _request(self, what: str, method: str, url: str, **kwargs):
        """One throttled request. Failures name the step, never the URL."""
        wait = self.throttle_seconds - (time.time() - self._last_request_at.get("portal", 0))
        if wait > 0:
            time.sleep(wait)
        self._last_request_at["portal"] = time.time()
        try:
            res = self.session.request(method, url, timeout=45, **kwargs)
        except Exception as exc:  # noqa: BLE001
            raise PortalUnavailable(f"{what}: {type(exc).__name__}") from None
        if res.status_code != 200:
            raise PortalUnavailable(f"{what}: HTTP {res.status_code}")
        return res

    def _sign_in(self) -> None:
        user = os.environ["FALCO_DAVIDSON_PORTAL_USERNAME"].strip()
        res = self._request("sign-in", "POST", USER_API, data={
            "action": "confirmUser", "user": user, "password": os.environ["FALCO_DAVIDSON_PORTAL_PASSWORD"]})
        try:
            account = res.json()[0]
            user_id = account["AccountID"]
        except Exception:  # noqa: BLE001
            raise PortalUnavailable("sign-in: user and password not accepted") from None
        res = self._request("session", "POST", USER_API, data={
            "action": "storeSession", "UserID": user_id, "EndSession": "false"})
        if "CURRENTLY ACTIVE" in res.text:
            # Someone is using the account. Ending their session is their call.
            raise PortalUnavailable("the portal user is signed in somewhere else; nothing was read")
        self._signed_in = True
        self._hand_off(account)
        self._request("land records", "GET", LAND + "/content.php",
                      params={"state": "tn", "county": "davidson", "random": random.randint(100000, 999999)})

    def _hand_off(self, account: Dict[str, Any]) -> None:
        """Carry the account to index.php the way the portal's sign-in script
        does. It builds the address by joining strings, so an empty field
        arrives as the word "null"; leave one out and the portal returns the
        sign-in page, searches still work, and sign-out answers HTTP 500,
        which leaves the user locked as active (seen live 2026-12-30)."""
        res = self._request("session handoff", "GET", BASE + "/index.php",
                            params={name: _js(account.get(key)) for name, key in _HANDOFF})
        if "Log-Out" not in res.text:
            raise PortalUnavailable("session handoff: the portal did not open the signed-in page")
        self._request("land records", "GET", LAND + "/index.php")

    def _sign_out(self) -> None:
        if not getattr(self, "_signed_in", False):
            return
        self._signed_in = False
        try:
            res = self._request("sign-out", "GET", USER_API, params={"action": "clearUser"})
            if "continue" not in res.text:
                raise PortalUnavailable("sign-out: not confirmed")
        except PortalUnavailable as exc:
            self.logger.error(f"{exc}. The portal may show the user as signed in somewhere else: "
                              "sign in on the site, choose End Session, then Log-Out.")

    def scrape(self) -> List[LeadPayload]:
        self._signed_in = False
        try:
            self._sign_in()
            return self._collect()
        finally:
            self._sign_out()

    def _today(self) -> date:
        return date.today()

    def _collect(self) -> List[LeadPayload]:
        end = self._today()
        start = end - timedelta(days=self.days_back)
        res = self._request("search", "POST", LAND + "/content.php",
                            data=search_form(start.strftime("%m/%d/%Y"), end.strftime("%m/%d/%Y")))
        if not is_search_page(res.text):
            raise PortalUnavailable("search: the portal did not return the land records page")
        rows = {r["instrument"]: r for r in parse_results(res.text)
                if r["code"].startswith("APTSUBTR") and start.isoformat() <= (r["recorded"] or "") <= end.isoformat()}
        self.logger.info(f"{len(rows)} appointment(s) {start} to {end}")
        keyed = {self.make_lead_key(self.name, f"davidson|{inst}"): row for inst, row in rows.items()}
        known = set() if self.dry_run else self._known(set(keyed))
        # Newest first: the value of this signal is how early it is.
        fresh = sorted((row for key, row in keyed.items() if key not in known),
                       key=lambda row: (row["recorded"], row["instrument"]), reverse=True)
        leads: List[LeadPayload] = []
        for row in fresh[:self.max_new_per_run]:
            ref = deed_of_trust_ref(row)
            dot = None
            if ref:
                try:
                    page = self._request("deed of trust", "GET", detail_url(ref["instrument"]))
                except PortalUnavailable as exc:
                    self.logger.warning(f"{exc}; the rest wait for the next run")
                    break
                dot = parse_detail(page.text)
                if dot.get("instrument") != ref["instrument"] or not LOAN_DOC.search(dot.get("doc_type") or ""):
                    dot = None  # not the page asked for, or not a deed of trust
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

    def _parcels(self, where: str) -> List[Dict[str, Any]]:
        res = self.fetch(LAYER, params={"where": where, "outFields": FIELDS, "returnGeometry": "false", "f": "json"})
        try:
            data = res.json() if res is not None and res.status_code == 200 else None
        except ValueError:
            data = None
        if not isinstance(data, dict) or "features" not in data:
            raise PortalUnavailable("parcel layer: no answer")
        return data["features"]

    def _parcel(self, dot: Dict[str, Any], borrowers: List[str]) -> Optional[Dict[str, Any]]:
        """The filing's parcel, or None when no match is certain. One to four
        requests: the deed, the lot and subdivision, then up to two owners."""
        where = deed_where(dot.get("xrefs") or [])
        if where:
            match = choose_by_deed(self._parcels(where), borrowers)
            if match:
                return match
        where = legal_where(dot.get("lot"), dot.get("unit"), dot.get("subdivision"))
        if where:
            match = choose_by_legal(self._parcels(where), dot.get("lot"), dot.get("unit"), dot.get("subdivision"), borrowers)
            if match:
                return match
        for borrower in borrowers[:2]:
            where = owner_where(borrower)
            match = where and choose_by_owner(self._parcels(where), dot.get("subdivision"), borrowers)
            if match:
                return match
        return None


def run() -> dict:
    return DavidsonSubstituteTrusteeBot().run()


def dry_run(limit: int = 3) -> dict:
    """Sign in, search, read a few deeds of trust and print what would be
    staged. Writes nothing."""
    if not configured():
        return {"status": "off", "error": "set FALCO_DAVIDSON_PORTAL_ENABLED=1 and the portal user and password"}
    bot = DavidsonSubstituteTrusteeBot()
    bot.dry_run = True
    bot.max_new_per_run = limit
    try:
        leads = bot.scrape()
    except PortalUnavailable as exc:
        return {"status": "failed", "error": str(exc)}
    return {"status": "ok", "would_stage": [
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
