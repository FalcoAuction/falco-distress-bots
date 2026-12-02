"""Bounded historical Miami-Dade property-tax research, default off.

Only the county's intentionally published PDF is fetched. County website
terms allow retrieval of public government information; robots.txt returned
404 on 2026-12-01 and is checked each run. The separate tax payment portal
is blocked and is never queried. Current unpaid status remains unknown.

The 2026 publication is fixed deliberately. A new annual publication requires
parser/terms review, not a guessed URL or automatically incremented tax year.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import time
from datetime import date
from pathlib import Path
from urllib.robotparser import RobotFileParser

from ._base import BotBase, LeadPayload
from ._fl_expansion import cached_roll, enabled as expansion_enabled
from ._fl_miami_tax import MAX_PDF_BYTES, PUBLICATION_DATE, parse_pdf
from ._fl_roll import DATA_DIR, parcel_tag
from ._pilot_review import build_review, debt, source

SOURCE_URL = "https://www.miamidade.gov/resources/legal-ads/county/tax-collector/2026/2026-05-20-public-notice-delinquent-property-taxes.pdf.pdf"
TERMS_URL = "https://www.miamidade.gov/global/disclaimer/disclaimer.page"
BATCH_SIZE = 250
CACHE_VERSION = 1


def enabled():
    return expansion_enabled() and os.environ.get("FALCO_FL_TAX_ENABLED", "0") == "1"


def atomic_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(data), encoding="utf-8")
    os.replace(temporary, path)


class FlMiamiTaxBot(BotBase):
    name = "fl_miami_tax"
    description = "Miami-Dade advertised tax balances: historical research, 250 rows per pass"
    throttle_seconds = 1.0
    expected_min_yield = 0
    frozen_after_runs = 10_000

    def __init__(self):
        super().__init__()
        self.cache_path = Path(DATA_DIR).parent / "fl_miami_tax" / "notice-2026.json"
        # This existing workflow cache is saved every run. The DOR roll's
        # immutable monthly cache cannot persist progress between daily runs.
        self.cursor_path = Path(DATA_DIR).parent / "candidate_cursors" / "fl-miami-tax-2026.json"
        self._pending_cursor = None
        self._cohort_count = 0

    def _rows(self):
        robots = self.fetch("https://www.miamidade.gov/robots.txt", timeout=30)
        if robots is None or robots.status_code not in (200, 404):
            raise RuntimeError("Miami-Dade robots access unavailable")
        if robots.status_code == 200:
            if robots.text.lstrip("\ufeff \r\n\t").startswith("<"):
                raise RuntimeError("Miami-Dade robots returned an HTML page; access review required")
            # urllib.robotparser does not implement Google's wildcard/end-anchor
            # syntax. A changed policy using it requires explicit access review.
            if re.search(r"(?im)^\s*(?:allow|disallow)\s*:[^\n]*[\*$]", robots.text):
                raise RuntimeError("Miami-Dade robots policy changed; manual access review required")
            policy = RobotFileParser()
            policy.parse(robots.text.lstrip("\ufeff").splitlines())
            if not policy.can_fetch(self.session.headers.get("User-Agent", "*"), SOURCE_URL):
                raise RuntimeError("Miami-Dade robots disallows tax notice")
        cache = json.loads(self.cache_path.read_text(encoding="utf-8")) if self.cache_path.exists() else None
        if cache and cache.get("version") == CACHE_VERSION and cache.get("url") == SOURCE_URL and time.time() - cache.get("loaded_at", 0) < 7 * 86400:
            return cache["rows"], cache["sha256"]
        response = self.fetch(SOURCE_URL, timeout=120)
        if response is None or response.status_code != 200 or len(response.content) > MAX_PDF_BYTES:
            raise RuntimeError("Miami-Dade tax notice unavailable or oversized")
        digest = hashlib.sha256(response.content).hexdigest()
        rows = parse_pdf(response.content)
        atomic_json(self.cache_path, {"version": CACHE_VERSION, "url": SOURCE_URL, "loaded_at": time.time(),
                                      "sha256": digest, "rows": rows})
        return rows, digest

    def scrape(self):
        if not enabled():
            return []
        rows, digest = self._rows()
        self._cohort_count = len(rows)
        cursor = json.loads(self.cursor_path.read_text(encoding="utf-8")) if self.cursor_path.exists() else {}
        offset = int(cursor.get("offset", 0)) if cursor.get("sha256") == digest else 0
        if offset < 0 or offset >= len(rows):
            offset = 0
        batch = rows[offset:offset + BATCH_SIZE]
        self._pending_cursor = {"sha256": digest, "offset": (offset + len(batch)) % len(rows)} if rows else None
        self.logger.info(f"Historical notice: {len(rows)} year/parcel records; batch {offset}:{offset + len(batch)}")
        roll = cached_roll()
        try:
            return [self._lead(row, roll) for row in batch]
        finally:
            if roll:
                roll.db.close()

    def run(self):
        result = super().run()
        result["historical_cohort_records"] = self._cohort_count
        # Never advance on a dry run, partial insert failure, timeout or exception.
        if (self._pending_cursor and result.get("fetched", 0) > 0
                and result.get("staged", 0) + result.get("duplicates", 0) == result["fetched"]
                and result.get("status") in ("ok", "all_dupes", "frozen_source", "below_threshold")):
            atomic_json(self.cursor_path, self._pending_cursor)
        return result

    def _lead(self, row, roll=None):
        # Exact folio only. Do not invoke the Orlando-specific fallback in parcel_by_id.
        parcel = roll.db.execute("SELECT * FROM parcel WHERE co_no = 23 AND parcel_id = ? LIMIT 1",
                                 (row["parcel_id"],)).fetchone() if roll else None
        tag = parcel_tag(dict(parcel)) if parcel else None
        roll_sources = [dict(r) for r in roll.db.execute(
            "SELECT name, modified FROM source WHERE kind = 'NAL' AND co_no = 23")] if parcel else []
        checked = date.today().isoformat()
        notice = source("Miami-Dade 2026 advertised tax list", SOURCE_URL + f"#page={row['page']}", PUBLICATION_DATE)
        roll_source = source("Florida DOR NAL assessment roll", "https://floridarevenue.com/property/Pages/DataPortal_RequestAssessmentRollGISData.aspx", checked)
        owner = tag["owner"] if tag else row["listed_owner"]
        review = build_review(lane="tax", route="research_hold", reviewed_by=self.name, state="FL",
            route_reason="Historical advertised tax balance; current unpaid status and sale authority unverified.",
            county="Miami-Dade", owner_names=owner,
            event={"what": f"Tax year {row['tax_year']} balance advertised May 2026", "status": "unknown", "checked_on": checked, "source": notice},
            asset={"description": "Real-property tax folio", "parcel": row["parcel_id"], "address": tag.get("situs") if tag else None,
                   "tie": "Exact advertised folio matched to the DOR roll." if tag else "Advertised folio; assessor match not available.", "source": notice},
            decider={"name": owner, "role": "owner on assessment roll" if tag else "owner in historical notice", "verified": False,
                     "basis": "Current deed and authority to sell still require verification.", "source": roll_source if tag else notice},
            economics={"value": tag.get("just_value") if tag else None, "value_basis": "DOR just value" if tag else None,
                       "value_is_estimate": True, "value_source": roll_source if tag else None,
                       "known_debt": [debt("delinquent_tax", row["advertised_amount"], PUBLICATION_DATE, notice,
                                           "Historical advertised amount including costs, not a current tax or mortgage payoff.")],
                       "unknowns": ["Current unpaid tax status", "Current ownership", "Mortgage payoff", "Other liens"]},
            availability={"checked_on": checked, "verify_next": ["Verify current unpaid status through a permitted current tax source.",
                "Check recorded title, any tax-deed case and authority to sell.", "Confirm current value and all payoffs before routing."]})
        raw = {"source": "miami_dade_2026_tax_notice", "state": "FL", "county": "miami-dade", **row,
               "publication_date": PUBLICATION_DATE, "historical_notice": True, "current_tax_status": "unknown",
               "source_age_days": (date.today() - date.fromisoformat(PUBLICATION_DATE)).days,
               "tax_signal_type": "TAX_DELINQUENT", "parcel_roll_sources": roll_sources, "pilot_review": review}
        if tag:
            raw["fl_parcel"] = {**tag, "match": "exact_advertised_folio"}
        return LeadPayload(bot_source=self.name,
            pipeline_lead_key=self.make_lead_key(self.name, f"{row['tax_year']}|{row['parcel_id']}"),
            county="Miami-Dade", distress_type="NOTICE_RESEARCH", full_name=owner, owner_name_records=owner,
            property_address=tag.get("situs") if tag else None, property_value=tag.get("just_value") if tag else None,
            source_url=notice["url"], raw_payload=raw,
            admin_notes=f"Historical Miami-Dade tax notice for {row['tax_year']}, folio {row['parcel_id']}. Current unpaid status unknown.")


def run():
    if not enabled():
        return {"name": FlMiamiTaxBot.name, "status": "skipped_disabled", "staged": 0, "duplicates": 0, "fetched": 0}
    return FlMiamiTaxBot().run()
