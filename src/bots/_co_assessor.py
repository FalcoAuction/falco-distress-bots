"""Bounded Jefferson assessor evidence, separate from NED assertions.

Arapahoe's download agreement has not been accepted. No gated search, title
verification, valuation estimate, database writes or import-time requests.
"""
from __future__ import annotations

import hashlib
import json
import re
import time
from datetime import date

import requests

from ._fl_public_access import policy_text, robots_policy

ROOT = "https://gisportal.jeffco.us"
QUERY_URL = ROOT + "/server2/rest/services/Parcel/MapServer/20/query"
LICENSE_URL = ROOT + "/portal/sharing/rest/content/items/7eda540b83f14c3cb088a8d532100cf1?f=json"
LICENSE_SHA256 = "f63eb867469b3aa60df51a9db48184c46cba54272e97cbaa549b69c76d0fa271"
ATTRIBUTION = "Jefferson County Colorado BIT GIS Section and Jefferson County Assessor"
FIELDS = (
    "PIN,PARCELID,SCH,OWNNAM,OWNNAM2,OWNNAM3,PRPADDRESS,PRPSTRNUM,"
    "PRPSTRDIR,PRPSTRNAM,PRPSTRTYP,PRPSTRSFX,PRPSTRUNT,PRPCTYNAM,PRPSTENAM,PRPZIP5,"
    "MAILSTRNBR,MAILSTRDIR,MAILSTRNAM,MAILSTRTYP,MAILSTRSFX,MAILSTRUNT,"
    "MAILCTYNAM,MAILSTENAM,MAILZIP5,ASMDT,TOTACTVAL,ASMASDTOT,STTTYPUSE,STTSTRC"
)
_ALIASES = dict(zip(
    "NORTH SOUTH EAST WEST NORTHEAST NORTHWEST SOUTHEAST SOUTHWEST STREET AVENUE ROAD DRIVE COURT PLACE LANE CIRCLE BOULEVARD PARKWAY TRAIL TERRACE HIGHWAY".split(),
    "N S E W NE NW SE SW ST AVE RD DR CT PL LN CIR BLVD PKWY TRL TER HWY".split(),
))
_UNIT = re.compile(r"\s+(?:UNIT|APT|APARTMENT|SUITE|STE|#)\s*([A-Z0-9-]+)$", re.I)


def _clean(value):
    return " ".join(str(value or "").upper().split())


def _street(value):
    return " ".join(_ALIASES.get(token, token) for token in
                    re.sub(r"[.,]", "", _clean(value)).split())


def _address(value):
    """Require explicit street/city boundary and a Colorado ZIP."""
    match = re.fullmatch(r"(.+?),\s*([^,]+?),?\s+CO\s+(\d{5})(?:-\d{4})?", _clean(value))
    if not match:
        return None
    street, city, zipcode = match.groups()
    unit = _UNIT.search(street)
    base = street[:unit.start()] if unit else street
    number = re.match(r"^(\d{1,5})\s+", base)
    if not number or any(c in base for c in "#;/&"):
        return None
    return {"street": _street(base), "unit": unit[1] if unit else "",
            "city": city.strip(" ,"), "zip": zipcode, "number": number[1].zfill(5)}


def _read(session, url, params=None, missing_ok=False):
    previous = getattr(session, "_falco_co_assessor_last_request", None)
    if previous is not None:
        remaining = max(1, getattr(session, "_falco_co_assessor_delay", 0)) - (time.monotonic() - previous)
        if remaining > 0:
            time.sleep(remaining)
    session._falco_co_assessor_last_request = time.monotonic()
    response = session.get(url, params=params, timeout=30, allow_redirects=False, stream=True)
    try:
        if missing_ok and response.status_code == 404:
            return None
        if response.status_code != 200:
            raise RuntimeError(f"Assessor HTTP {response.status_code}; no redirect or access bypass")
        content = bytearray()
        for chunk in response.iter_content(65536):
            content.extend(chunk)
            if len(content) > 2 * 1024 * 1024:
                raise RuntimeError("Assessor response exceeds 2 MB bound")
        return bytes(content)
    finally:
        response.close()


def _check_policy(session):
    today = date.today().isoformat()
    cached = getattr(session, "_falco_co_assessor_policy", None)
    if cached and cached[0] == today:
        return cached[1]
    raw = _read(session, ROOT + "/robots.txt", missing_ok=True)
    text = raw.decode("utf-8", errors="replace") if raw else ""
    agent = session.headers.get("User-Agent", "*")
    delay = max(robots_policy(text, url, agent) for url in (QUERY_URL, LICENSE_URL))
    session._falco_co_assessor_delay = delay
    license_data = json.loads(_read(session, LICENSE_URL))
    if not isinstance(license_data, dict):
        raise RuntimeError("Jefferson assessor license response layout changed")
    license_text = policy_text(license_data.get("licenseInfo", ""))
    if (license_data.get("access") != "public"
            or license_data.get("url") != QUERY_URL.rsplit("/20/query", 1)[0]
            or hashlib.sha256(license_text.encode()).hexdigest() != LICENSE_SHA256):
        raise RuntimeError("Jefferson assessor license or public service identity changed")
    session._falco_co_assessor_policy = (today, delay)
    return delay


def _candidate(attributes, address):
    # All components are required for identity; no owner-name or substring match.
    base = " ".join(_clean(attributes.get(key)) for key in
                    ("PRPSTRNUM", "PRPSTRDIR", "PRPSTRNAM", "PRPSTRTYP", "PRPSTRSFX")
                    if attributes.get(key))
    base = re.sub(r"^0+(?=\d)", "", base)
    unit = _clean(attributes.get("PRPSTRUNT"))
    unit = re.sub(r"^(?:UNIT|APT|SUITE|STE|#)\s*", "", unit)
    return (_street(base) == address["street"] and unit == address["unit"]
            and _clean(attributes.get("PRPCTYNAM")) == address["city"]
            and _clean(attributes.get("PRPSTENAM")) == "CO"
            and _clean(attributes.get("PRPZIP5")) == address["zip"])


def _positive_number(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return value if 0 < value < 1e12 else None


def _match(attributes):
    mailing_street = " ".join(_clean(attributes.get(key)) for key in
        ("MAILSTRNBR", "MAILSTRDIR", "MAILSTRNAM", "MAILSTRTYP", "MAILSTRSFX")
        if attributes.get(key))
    if attributes.get("MAILSTRUNT"):
        mailing_street += " UNIT " + _clean(attributes["MAILSTRUNT"])
    return {
        "parcel_id": attributes.get("PARCELID") or attributes.get("PIN"),
        "pin": attributes.get("PIN"), "schedule_number": attributes.get("SCH"),
        "property_address": attributes.get("PRPADDRESS"),
        "unit": attributes.get("PRPSTRUNT"), "city": attributes.get("PRPCTYNAM"),
        "state": "CO", "zip": attributes.get("PRPZIP5"),
        "owner_of_record": [attributes[k].strip() for k in ("OWNNAM", "OWNNAM2", "OWNNAM3")
                            if isinstance(attributes.get(k), str) and attributes[k].strip()],
        "mailing_address": {"street": mailing_street or None,
                            "city": attributes.get("MAILCTYNAM"),
                            "state": attributes.get("MAILSTENAM"),
                            "zip": attributes.get("MAILZIP5")},
        "assessor_actual_value": _positive_number(attributes.get("TOTACTVAL")),
        "assessor_actual_value_field": "TOTACTVAL",
        "tax_assessed_value": _positive_number(attributes.get("ASMASDTOT")),
        "tax_assessed_value_field": "ASMASDTOT",
        "source_assessment_date_raw": attributes.get("ASMDT"),
        "value_vintage": "unknown", "property_use_raw": attributes.get("STTTYPUSE"),
        "structure_raw": attributes.get("STTSTRC"),
    }


def enrich_case(case, session=None):
    """Return evidence only. Never mutate case or upgrade its research hold."""
    evidence = {"county": case.get("county"), "state": "CO", "source_url": QUERY_URL,
                "checked_on": date.today().isoformat(), "status": "blocked",
                "candidate_count": 0, "match_count": 0, "match": None,
                "license_url": "https://creativecommons.org/licenses/by/4.0/",
                "attribution": ATTRIBUTION, "match_method": "exact_street_unit_city_zip",
                "current_title_verified": False, "auction_ready": False}
    if case.get("state") != "CO" or case.get("county") != "Jefferson":
        evidence.update(reason="arapahoe_agreement_not_accepted" if case.get("county") == "Arapahoe"
                        else "unsupported_county_or_state", source_url=None, license_url=None,
                        attribution=None)
        return evidence
    address = _address(case.get("address") or case.get("property_address"))
    if not address:
        evidence.update(status="unmatched", reason="address_format_requires_review")
        return evidence
    own_session = session is None
    session = session or requests.Session()
    try:
        _check_policy(session)
        where = f"PRPSTRNUM = '{address['number']}' AND PRPZIP5 = '{address['zip']}'"
        if address["unit"]:
            # Narrow a condominium building to the explicitly printed unit;
            # the full street/city/state/ZIP comparison still runs afterward.
            units = [address["unit"]] + [prefix + " " + address["unit"] for prefix in ("UNIT", "APT", "SUITE", "STE", "#")]
            where += " AND (" + " OR ".join("PRPSTRUNT = '" + unit + "'" for unit in units) + ")"
        params = {"f": "json", "where": where,
                  "outFields": FIELDS, "returnGeometry": "false", "resultRecordCount": 20}
        raw = _read(session, QUERY_URL, params=params)
        data = json.loads(raw)
        evidence.update(response_sha256=hashlib.sha256(raw).hexdigest(), query=params)
        if not isinstance(data, dict) or data.get("error") or not isinstance(data.get("features"), list):
            raise RuntimeError("Assessor query error or changed response layout")
        features = data["features"]
        evidence["candidate_count"] = len(features)
        if data.get("exceededTransferLimit") or len(features) > 20:
            evidence.update(status="ambiguous", reason="query_truncated")
            return evidence
        matches = []
        for feature in features:
            attrs = feature.get("attributes") if isinstance(feature, dict) else None
            if not isinstance(attrs, dict) or not {"PRPSTRNUM", "PRPSTRNAM", "PRPSTRUNT", "PRPZIP5"} <= attrs.keys():
                raise RuntimeError("Assessor field layout changed")
            if _candidate(attrs, address):
                matches.append(attrs)
        evidence["match_count"] = len(matches)
        if len(matches) != 1:
            evidence.update(status="ambiguous" if matches else "unmatched", reason="nonunique_match" if matches else "no_exact_match")
        elif not (matches[0].get("PARCELID") or matches[0].get("PIN")):
            evidence.update(status="unmatched", reason="missing_parcel_identifier")
        else:
            evidence.update(status="matched", reason="unique_assessor_address_match", match=_match(matches[0]))
    except (requests.RequestException, RuntimeError, ValueError, TypeError) as exc:
        evidence.update(status="blocked", reason=str(exc))
    finally:
        if own_session:
            session.close()
    return evidence
