"""County records that can show what happened after a foreclosure sale.

Each reader takes leads (id, address, parcel, sale_date) and answers per id:

  {"deed": {...}}   the county's latest deed on the one matching parcel;
                    _foreclosure_outcome.decide says whether it is a result
  {"deed": None}    the parcel was read and shows nothing newer
  {"hold": reason}  no single exact parcel, or no usable county record
  {"unread": True}  the source did not answer; nothing is concluded

What each county prints (checked live 2026-12-23):

  shelby       Register of Deeds index, type STR, "Substitute Trustee's Deed":
               every one recorded, with street, price and grantee
  davidson     Metro parcel layer: owner, deed date, price and an instrument
               number whose prefix is the deed type. TR- is a trustee's deed,
               a family trust's trustee included
  rutherford   county parcel layer: grantee, date, price, no deed type, so
               it can only show that ownership changed
  hamilton     the saved weekly assessor export: owner and sale date, its
               deed type column is empty, so ownership changed at most
  86 others    the Comptroller's weekly parcel index: owner, sale date and
               price, no deed type, so ownership changed at most
  montgomery   nothing: the open layer's newest sale is 2023-10-30
  williamson   nothing: the open layers print no transfer date
  knox, chester, hickman   nothing permitted

The state's TPAD site prints deed types but refuses our agent, so it is not
asked (see tpad_enricher_bot).
"""

from __future__ import annotations

import re
import sqlite3
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from requests.adapters import HTTPAdapter

from . import _trustee_list_owner as roll
from ._comptroller import _record, county_key, street_key_from_lead
from ._foreclosure_outcome import buyer_kind
from ._hamilton_assessor_file import _saved, assessor_rows
from ._preforeclosure_review import shelby_parcel
from ._shelby_register import BASE, parse_detail, parse_results, trustees
from ._trustee_list_match import split_address, street_identity
from .davidson_parcels_bot import LAYER as DAVIDSON, _sql_list
from .rutherford_assessor_bot import RUTHERFORD_BASE

STR = "STR"
SEARCH_DAYS = 31
BATCH = 50
DAVIDSON_FIELDS = "PropAddr,PropSuite,PropZip,Owner,OwnDate,OwnInstr,SalePrice,STANPAR"
RUTHERFORD_FIELDS = "ParcelID,FormattedLocation,LocationZip,Grantee,SaleDate,SalePrice,LegalReference"
NO_SOURCE = {"montgomery": "no_current_county_source", "williamson": "no_current_county_source"}


class Unread(Exception):
    """A county did not serve a usable answer."""


def reader_for(county: Any) -> str:
    c = roll.norm_county(county)
    if c in ("shelby", "davidson", "rutherford", "hamilton"):
        return c
    return "comptroller" if roll.path_for(c) == "comptroller" else "none"


def _iso_ms(value: Any) -> Optional[str]:
    return (date(1970, 1, 1) + timedelta(milliseconds=value)).isoformat() if isinstance(value, (int, float)) else None


def _digits(value: Any) -> str:
    return re.sub(r"[^A-Z0-9]", "", str(value or "").upper())


def _variants(identity: Dict[str, Any]) -> List[str]:
    base = f"{identity['number']} {identity['street']}"
    return [f"{base} {identity['unit']}", f"{base} UNIT {identity['unit']}"] if identity["unit"] else [base]


def _pick(rows: List[Dict[str, Any]], lead: Dict[str, Any]) -> Dict[str, Any]:
    """The one county row for a lead: its parcel number, else its exact
    street, unit and ZIP. rows: parcel, identity, zip."""
    want = _digits(lead.get("parcel"))
    hits = [r for r in rows if want and _digits(r["parcel"]) == want]
    if not hits:
        where = split_address(lead.get("address"))
        if not where["identity"]:
            return {"hold": "no_usable_address"}
        hits = [r for r in rows if r["identity"] == where["identity"]
                and not (where["zip"] and r["zip"] and where["zip"] != r["zip"])]
    if len({r["parcel"] for r in hits}) != 1:
        return {"hold": "several_parcels" if hits else "parcel_not_matched"}
    return {"row": hits[0]}


def _answers(rows: List[Dict[str, Any]], leads: List[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    out = {}
    for lead in leads:
        found = _pick(rows, lead)
        out[lead["id"]] = {"deed": found["row"]["deed"]} if "row" in found else found
    return out


def _arcgis(bot, url: str, where: str, fields: str) -> List[Dict[str, Any]]:
    res = bot.fetch(url, method="POST", data={"where": where, "outFields": fields, "returnGeometry": "false", "f": "json"})
    try:
        body = res.json() if res is not None and res.status_code == 200 else None
    except ValueError:
        body = None
    if not isinstance(body, dict) or body.get("error") or not isinstance(body.get("features"), list) \
            or body.get("exceededTransferLimit"):
        raise Unread
    return [f.get("attributes") or {} for f in body["features"]]


def _by_address(bot, url: str, address_field: str, parcel_field: str, fields: str, leads, shape) -> Dict[str, Dict[str, Any]]:
    out: Dict[str, Dict[str, Any]] = {}
    for start in range(0, len(leads), BATCH):
        chunk = leads[start:start + BATCH]
        streets = sorted({v for l in chunk if (i := split_address(l.get("address"))["identity"]) for v in _variants(i)})
        parcels = sorted({str(l["parcel"]) for l in chunk if l.get("parcel")})
        parts = [f"{field} IN ({_sql_list(values)})" for field, values in ((address_field, streets), (parcel_field, parcels)) if values]
        if not parts:
            out.update({l["id"]: {"hold": "no_usable_address"} for l in chunk})
            continue
        try:
            rows = [shape(a) for a in _arcgis(bot, url, " OR ".join(parts), fields)]
        except Unread:
            out.update({l["id"]: {"unread": True} for l in chunk})
            continue
        out.update(_answers(rows, chunk))
    return out


# ── Davidson ────────────────────────────────────────────────────────────────


def davidson_row(a: Dict[str, Any]) -> Dict[str, Any]:
    address = re.sub(r"\s+", " ", str(a.get("PropAddr") or "")).strip()
    suite = str(a.get("PropSuite") or "").strip()
    if suite and address.endswith(" " + suite):
        address = f"{address[:-len(suite)].strip()} UNIT {suite}"
    instrument = str(a.get("OwnInstr") or "").strip()
    day = re.match(r"[A-Z]+-(\d{4})(\d{2})(\d{2})\s", instrument)
    return {"parcel": a.get("STANPAR"), "identity": street_identity(address), "zip": str(a.get("PropZip") or "").strip()[:5],
            "address": address,
            "deed": {"trustee_deed": instrument.startswith("TR-"), "label_shared_with_trusts": True, "buyer": a.get("Owner"), "price": a.get("SalePrice"),
                     "deed_date": _iso_ms(a.get("OwnDate")), "recorded_on": "-".join(day.groups()) if day else None,
                     "source": "Metro Nashville parcel record", "ref": instrument or None}}


def davidson(bot, leads):
    return _by_address(bot, DAVIDSON, "PropAddr", "STANPAR", DAVIDSON_FIELDS, leads, davidson_row)


def shelby_deed_rows(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Register index rows in the shape the missed-sales check reads."""
    out = []
    for r in rows:
        place = register_address(r)
        street = " ".join(x for x in (r.get("street_number"), r.get("street_name")) if x)
        out.append({"instrument": r["instrument"], "recorded_on": r["recorded"], "deed_date": None,
                    "identity": place["identity"], "zip": place["zip"], "address": street or None,
                    "price": r["transfer_amount"], "buyer": "; ".join(trustees(r["grantees"])), "sure": True})
    return out


def davidson_trustee_deeds(bot, since: date) -> List[Dict[str, Any]]:
    rows = _arcgis(bot, DAVIDSON, f"OwnDate >= DATE '{since.isoformat()}' AND OwnInstr LIKE 'TR-%' AND SalePrice > 0", DAVIDSON_FIELDS)
    out = []
    for r in map(davidson_row, rows):
        d = r["deed"]
        # Nothing here tells a foreclosure from a family trust selling its house
        # unless a lender is the one that took it.
        out.append({"instrument": d["ref"], "recorded_on": d["recorded_on"] or d["deed_date"], "deed_date": d["deed_date"],
                    "identity": r["identity"], "zip": r["zip"] or None, "address": r["address"] or None, "price": d["price"],
                    "buyer": d["buyer"], "sure": buyer_kind(d["buyer"]) == "lender"})
    return out


# ── Rutherford ──────────────────────────────────────────────────────────────


def rutherford_row(a: Dict[str, Any]) -> Dict[str, Any]:
    return {"parcel": a.get("ParcelID"), "identity": street_identity(a.get("FormattedLocation")),
            "zip": str(a.get("LocationZip") or "").strip()[:5],
            "deed": {"trustee_deed": False, "buyer": a.get("Grantee"), "price": a.get("SalePrice"),
                     "deed_date": _iso_ms(a.get("SaleDate")), "recorded_on": None, "source": "Rutherford County parcel record",
                     "ref": f"book and page {a['LegalReference']}" if a.get("LegalReference") else None}}


def rutherford(bot, leads):
    return _by_address(bot, RUTHERFORD_BASE, "FormattedLocation", "ParcelID", RUTHERFORD_FIELDS, leads, rutherford_row)


# ── Files already on the runner ─────────────────────────────────────────────


def hamilton(bot, leads):
    """The export hamilton_assessor kept. A deed in it is a fact whatever the
    file's age; a missing one proves nothing."""
    saved = _saved(datetime.now(timezone.utc))
    if not saved:
        return {l["id"]: {"unread": True} for l in leads}
    numbers = {i["number"] for l in leads if (i := split_address(l.get("address"))["identity"])}
    rows = []
    for r in assessor_rows(saved["content"]):
        street = re.sub(r"\s+", " ", r["ST_ADDRESS"]).strip()
        if street.split(" ")[0] not in numbers:
            continue
        month, day, year = (r["SALE_1_DATE"].strip().split("-") + ["", "", ""])[:3]
        rows.append({"parcel": " ".join(r["STATE_GRID"].split()) or r["GISLINK"], "identity": street_identity(street), "zip": "",
                     "deed": {"trustee_deed": False, "buyer": " & ".join(x.strip() for x in (r["OWNER_NAME_1"], r["OWNER_NAME_2"]) if x.strip()),
                              "price": _number(r["SALE_1_CONSIDERATION"]), "deed_date": f"{year}-{month}-{day}" if year else None,
                              "recorded_on": None, "source": "Hamilton County assessor file",
                              "ref": f"book {r['SALE_1_BOOK'].strip()} page {r['SALE_1_PAGE'].strip()}" if r["SALE_1_BOOK"].strip() else None}})
    return _answers(rows, [{**l, "parcel": None} for l in leads])


def _number(value: Any) -> Optional[float]:
    try:
        return float(str(value).replace(",", "").replace("$", ""))
    except ValueError:
        return None


def comptroller(bot, leads):
    if not roll.COMPTROLLER_DB.exists():
        return {l["id"]: {"unread": True} for l in leads}
    out: Dict[str, Dict[str, Any]] = {}
    con = sqlite3.connect(str(roll.COMPTROLLER_DB))
    con.row_factory = sqlite3.Row
    try:
        held = {r[0] for r in con.execute("SELECT DISTINCT county FROM parcels")}
        for l in leads:
            ck, key = county_key(roll.norm_county(l["county"])), street_key_from_lead(l.get("address"))
            identity = split_address(l.get("address"))["identity"]
            if ck not in held:
                out[l["id"]] = {"unread": True}
                continue
            if not key or identity and identity["unit"]:
                out[l["id"]] = {"hold": "no_usable_address"}    # the state file's street key drops units
                continue
            rows = con.execute("SELECT * FROM parcels WHERE county=? AND street_key=?", (ck, key)).fetchall()
            if len(rows) != 1:
                out[l["id"]] = {"hold": "several_parcels" if rows else "parcel_not_matched"}
                continue
            r = _record(rows[0])
            sold = str(r["last_sale_date"] or "")
            out[l["id"]] = {"deed": {"trustee_deed": False, "buyer": r["owner"], "price": r["last_sale_price"],
                                     "deed_date": f"{sold[:4]}-{sold[4:6]}-{sold[6:8]}" if re.fullmatch(r"\d{8}", sold) else None,
                                     "recorded_on": None, "source": "Tennessee Comptroller parcel file",
                                     "ref": f"parcel {r['parcelid']}"}}
    finally:
        con.close()
    return out


# ── Shelby Register ─────────────────────────────────────────────────────────


class ShelbyDeeds:
    """Substitute Trustee's Deeds from the Register's free index, at the
    Register's 30 second spacing. The first request it does not serve ends
    the Register work of this run."""

    def __init__(self, bot, out_of_time):
        self.bot, self.out_of_time = bot, out_of_time
        # One attempt each: a retry would break the spacing the Register asks for.
        bot.session.mount(BASE, HTTPAdapter(max_retries=0))
        self.windows: Dict[tuple, List[Dict[str, Any]]] = {}
        self.open = False
        self.details = 0

    def _get(self, url, **kwargs):
        if self.out_of_time():
            raise Unread
        spacing, self.bot.throttle_seconds = self.bot.throttle_seconds, 30.0
        try:
            res = self.bot.fetch(url, allow_redirects=False, **kwargs)
        finally:
            self.bot.throttle_seconds = spacing
        if res is None or res.status_code != 200:
            self.out_of_time = lambda: True
            raise Unread
        return res.text

    def recorded(self, start: date, end: date) -> List[Dict[str, Any]]:
        key = (start, end)
        if key not in self.windows:
            if not self.open:
                self._get(BASE + "/index.php")      # session cookie
                self.open = True
            page = self._get(BASE + "/p2.php", method="POST", data={
                "itype1": STR, "itype2": "", "startdate": start.strftime("%m/%d/%Y"),
                "enddate": end.strftime("%m/%d/%Y"), "searchtype": "ITYPE"})
            rows = [r for r in parse_results(page) if r["code"] == STR and r["recorded"]]
            if not rows and (end - start).days >= 7:
                raise Unread        # Shelby records these every week: an empty page is a changed page
            self.windows[key] = rows
        return self.windows[key]

    def since(self, day: date, today: date) -> List[Dict[str, Any]]:
        """Every deed recorded from day on. Fixed month blocks, so leads with
        different sale dates share the same few searches."""
        anchor = date(2026, 11, 1)
        start = anchor + timedelta(days=SEARCH_DAYS * ((day - anchor).days // SEARCH_DAYS))
        rows: List[Dict[str, Any]] = []
        while start <= today:
            end = min(start + timedelta(days=SEARCH_DAYS - 1), today)
            rows += self.recorded(start, end)
            start = end + timedelta(days=1)
        return [r for r in rows if r["recorded"] >= day.isoformat()]

    def detail(self, row: Dict[str, Any]) -> Dict[str, Any]:
        self.details += 1
        page = self._get(row["detail_url"])
        found = parse_detail(page)
        if row["instrument"] not in page or not found.get("doc_type"):
            raise Unread
        return found


def register_address(row: Dict[str, Any]) -> Dict[str, Any]:
    return {"identity": street_identity(f"{row.get('street_number') or ''} {row.get('street_name') or ''}"),
            "zip": str(row.get("zip") or "")[:5] or None}


def shelby_candidates(rows: List[Dict[str, Any]], lead: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Deeds recorded on or after the sale at the lead's house number. An
    exact street and ZIP comes first; a near one is settled by its parcel."""
    where = split_address(lead.get("address"))
    who = where["identity"]
    if not who:
        return []
    out = []
    for r in rows:
        place = register_address(r)
        if not place["identity"] or place["identity"]["number"] != who["number"] or r["recorded"] < lead["sale_date"]:
            continue
        if where["zip"] and place["zip"] and where["zip"] != place["zip"]:
            continue
        exact = place["identity"] == who and bool(where["zip"]) and where["zip"] == place["zip"]
        if exact or shelby_parcel(lead.get("parcel")):
            out.append({**r, "exact": exact})
    return sorted(out, key=lambda r: (not r["exact"], r["recorded"]))


def shelby(register: ShelbyDeeds, leads, today: date, max_details: int = 6) -> Dict[str, Dict[str, Any]]:
    out: Dict[str, Dict[str, Any]] = {}
    for lead in leads:
        try:
            rows = register.since(date.fromisoformat(lead["from"]), today)
            answer: Dict[str, Any] = {"deed": None}
            if not split_address(lead.get("address"))["identity"]:
                answer = {"hold": "no_usable_address"}
            for row in shelby_candidates(rows, lead):
                if register.details >= max_details:
                    raise Unread
                deed = register.detail(row)
                mine, theirs = shelby_parcel(lead.get("parcel")), shelby_parcel(deed.get("parcel_id"))
                if (mine and theirs and mine != theirs) or not (row["exact"] or mine and mine == theirs):
                    continue
                if not re.search(r"\bTRUSTEE'?S?\s+DEED\b", deed.get("doc_type") or "", re.I):
                    continue
                if (deed.get("instrument_date") or row["recorded"]) < lead["sale_date"]:
                    continue
                answer = {"deed": {"trustee_deed": True, "buyer": "; ".join(trustees(deed["grantees"] or row["grantees"])),
                                   "price": row["transfer_amount"], "deed_date": deed.get("instrument_date"),
                                   "recorded_on": row["recorded"], "source": "Shelby County Register of Deeds",
                                   "ref": f"instrument {row['instrument']}"}}
                break
            out[lead["id"]] = answer
        except Unread:
            out[lead["id"]] = {"unread": True}
    return out
