"""A lane spec: which feed, what counts as a real job in it, and what the
operator believes about the money, each belief marked measured or assumed.

A spec is a JSON file. See specs/ for two worked examples.

  name          lower case letters, digits, underscores
  title         one line
  feed          kind      "arcgis" (a FeatureServer or MapServer layer address),
                          "socrata" (a /resource/xxxx-xxxx.json address) or
                          "file" (a CSV or JSON file beside the spec)
                url       the address, or the file's path relative to the spec
                date_field       when the event happened
                posted_field     optional: when it appeared in the feed
                place_fields     fields that identify the place
                contact_fields   fields that name the decision maker
                sample_cap       rows kept for the sample (default 300, at most 500)
  real_job      filters       list of {field, op, value}; every one must hold.
                              ops: eq ne in not_in contains blank not_blank gte lte
                max_age_days  older than this is stale (default 90)
  hand_checks   open_share    {open, checked, source}: of rows looked up by hand,
                              how many could be shown to be still open. A row that
                              cannot be shown open counts as not open.
  market        payer                 who would pay (words)
                payers_reachable      {value, basis, source}
                finder_pay_allowed    {value: yes|no|not_checked, source}
                payer_signed          true once a payer has put a share in writing
                already_sold          {value: yes|no|not_checked, source}
                force                 {value: yes|no|not_checked, source}
  assumptions   each is {low, base, high, basis: measured|assumed, source}
                job_size_usd             what the payer bills for one job
                recurring_usd_per_year   optional, for work that repeats
                payer_margin             share of the bill the payer keeps (default 1)
                share                    operator's share of what the payer keeps
                reach_rate               real jobs where the decision maker is reached
                close_rate               reached jobs the payer wins
                open_share               only when there is no hand check
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, Dict, List

KINDS = ("arcgis", "socrata", "file")
OPS = ("eq", "ne", "in", "not_in", "contains", "blank", "not_blank", "gte", "lte")
TRISTATE = ("yes", "no", "not_checked")
BASES = ("measured", "assumed")
RANGES = ("job_size_usd", "recurring_usd_per_year", "payer_margin", "share", "reach_rate", "close_rate", "open_share")
REQUIRED_RANGES = ("job_size_usd", "share", "reach_rate", "close_rate")
RATES = ("payer_margin", "share", "reach_rate", "close_rate", "open_share")
SAMPLE_CAP_MAX = 500
# A field name goes into a query unquoted, so only plain names are accepted.
FIELD = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")


class SpecError(ValueError):
    """The spec cannot be used as written."""


def _field(name: Any, where: str) -> str:
    if not isinstance(name, str) or not FIELD.match(name):
        raise SpecError(f"{where}: field names are letters, digits and underscores")
    return name


def check(spec: Any) -> Dict[str, Any]:
    """The spec with defaults filled in. Raises SpecError naming what is wrong."""
    if not isinstance(spec, dict):
        raise SpecError("a spec is one JSON object")
    if not re.fullmatch(r"[a-z0-9_]+", str(spec.get("name") or "")):
        raise SpecError("name takes lower case letters, digits and underscores")
    feed = dict(spec.get("feed") or {})
    if feed.get("kind") not in KINDS:
        raise SpecError("feed.kind is one of: " + ", ".join(KINDS))
    if not feed.get("url"):
        raise SpecError("feed.url is missing")
    _field(feed.get("date_field"), "feed.date_field")
    if feed.get("posted_field"):
        _field(feed["posted_field"], "feed.posted_field")
    for key in ("place_fields", "contact_fields"):
        feed[key] = [_field(f, f"feed.{key}") for f in feed.get(key) or []]
    if not feed["place_fields"]:
        raise SpecError("feed.place_fields needs at least one field")
    cap = feed.get("sample_cap", 300)
    if not isinstance(cap, int) or not 1 <= cap <= SAMPLE_CAP_MAX:
        raise SpecError(f"feed.sample_cap is a whole number from 1 to {SAMPLE_CAP_MAX}")
    feed["sample_cap"] = cap

    job = dict(spec.get("real_job") or {})
    filters: List[Dict[str, Any]] = []
    for f in job.get("filters") or []:
        if not isinstance(f, dict) or f.get("op") not in OPS:
            raise SpecError("real_job.filters: op is one of " + ", ".join(OPS))
        _field(f.get("field"), "real_job.filters")
        value = f.get("value")
        if f["op"] in ("in", "not_in") and not (isinstance(value, list) and value):
            raise SpecError(f"real_job.filters: {f['op']} takes a list of values")
        if f["op"] in ("gte", "lte") and (isinstance(value, bool) or not isinstance(value, (int, float))):
            raise SpecError(f"real_job.filters: {f['op']} takes a number")
        if f["op"] in ("eq", "ne", "contains") and (isinstance(value, bool) or not isinstance(value, (str, int, float))):
            raise SpecError(f"real_job.filters: {f['op']} takes text or a number")
        filters.append({"field": f["field"], "op": f["op"], "value": value})
    job["filters"] = filters
    age = job.get("max_age_days", 90)
    if not isinstance(age, int) or age < 1:
        raise SpecError("real_job.max_age_days is a whole number of days")
    job["max_age_days"] = age

    hand = dict(spec.get("hand_checks") or {})
    if hand.get("open_share") is not None:
        o = hand["open_share"]
        if not (isinstance(o, dict) and isinstance(o.get("open"), int) and isinstance(o.get("checked"), int)
                and 0 <= o["open"] <= o["checked"] and o["checked"] > 0):
            raise SpecError("hand_checks.open_share needs whole numbers open and checked, open no larger than checked")

    market = dict(spec.get("market") or {})
    for key in ("finder_pay_allowed", "already_sold", "force"):
        item = dict(market.get(key) or {"value": "not_checked"})
        if item.get("value") not in TRISTATE:
            raise SpecError(f"market.{key}.value is one of: " + ", ".join(TRISTATE))
        market[key] = item
    payers = dict(market.get("payers_reachable") or {"value": None, "basis": "assumed"})
    if payers.get("basis") not in BASES:
        raise SpecError("market.payers_reachable.basis is measured or assumed")
    market["payers_reachable"] = payers
    market["payer_signed"] = market.get("payer_signed") is True

    assumptions = dict(spec.get("assumptions") or {})
    for key in list(assumptions):
        if key not in RANGES:
            raise SpecError(f"assumptions.{key} is not a known assumption")
        a = assumptions[key]
        if not isinstance(a, dict) or a.get("basis") not in BASES:
            raise SpecError(f"assumptions.{key}.basis is measured or assumed")
        nums = [a.get("low"), a.get("base"), a.get("high")]
        if any(isinstance(n, bool) or not isinstance(n, (int, float)) for n in nums) or not 0 <= nums[0] <= nums[1] <= nums[2]:
            raise SpecError(f"assumptions.{key} needs numbers with low <= base <= high")
        if key in RATES and nums[2] > 1:
            raise SpecError(f"assumptions.{key} is a share from 0 to 1")
    missing = [k for k in REQUIRED_RANGES if k not in assumptions]
    if missing:
        raise SpecError("assumptions is missing: " + ", ".join(missing))

    return {**spec, "feed": feed, "real_job": job, "hand_checks": hand, "market": market, "assumptions": assumptions}


def load(path: Path) -> Dict[str, Any]:
    try:
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
    except OSError:
        raise SpecError("the spec file cannot be opened")
    except ValueError:
        raise SpecError("the spec file is not valid JSON")
    return check(raw)
