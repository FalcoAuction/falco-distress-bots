"""Citrus free court bulk export, enabled only by FALCO_FL_EXPANSION_ENABLED.

Access basis: https://citrusclerk.org/203/Public-Records-Requests expressly
provides no-charge bulk filings/dispositions. The app has no click-through
agreement. Its robots.txt returned 404 on 2026-12-01. Recheck each run and
fail closed on a restriction, CAPTCHA, schema change or inaccessible source.
"""
from __future__ import annotations

import base64
from urllib.parse import urljoin
from urllib.robotparser import RobotFileParser

from bs4 import BeautifulSoup

from ._base import BotBase, LeadPayload
from ._fl_citrus import MAX_EXPORT, read_export
from ._fl_expansion import cached_roll, enabled, review_case

BASE = "https://apps.citrusclerk.org"
EXPORT = BASE + "/BulkDataExport/"
UPDATE = BASE + "/BulkDataExport/livewire/update"


class FlCitrusClerkBot(BotBase):
    name = "fl_citrus_clerk"
    description = "Citrus FL free bulk mortgage/commercial foreclosure and probate filings"
    expected_min_yield = 0
    throttle_seconds = 1.0
    frozen_after_runs = 10_000

    def scrape(self):
        if not enabled():
            return []
        robots = self.fetch(BASE + "/robots.txt", timeout=30)
        if robots is None or robots.status_code not in (200, 404):
            raise RuntimeError("Citrus robots access unavailable")
        if robots.status_code == 200:
            if "<html" in robots.text.lower():
                raise RuntimeError("Citrus robots response is HTML; manual access review required")
            # urllib.robotparser treats * and $ as literal characters. Stop
            # for manual review instead of accidentally ignoring a new rule.
            for line in robots.text.splitlines():
                directive, _, path = line.partition(":")
                if directive.strip().lower() in {"allow", "disallow"} and any(c in path.split("#", 1)[0] for c in "*$"):
                    raise RuntimeError("Citrus robots pattern requires manual access review")
            policy = RobotFileParser()
            policy.parse(robots.text.lstrip("\ufeff").splitlines())
            if not all(policy.can_fetch(self.session.headers.get("User-Agent", "*"), u) for u in (EXPORT, UPDATE)):
                raise RuntimeError("Citrus robots disallows bulk export")
        page = self.fetch(EXPORT, timeout=30)
        if page is None or page.status_code != 200:
            raise RuntimeError("Citrus bulk export unavailable")
        soup = BeautifulSoup(page.text, "html.parser")
        component = soup.select_one("[wire\\:snapshot]")
        script = soup.select_one("script[data-update-uri][data-csrf]")
        if not component or not script or urljoin(EXPORT, script["data-update-uri"]) != UPDATE:
            raise RuntimeError("Citrus export form changed; manual access review required")
        payload = {"_token": script["data-csrf"], "components": [{
            "snapshot": component["wire:snapshot"],
            "updates": {"form.filings_or_dispositions": "FileDate", "form.time_frame": "week",
                        "form.export_information": ["Case", "Party"], "form.selected_court_types": ["CA", "CC", "CP"]},
            "calls": [{"path": "", "method": "submitForm", "params": []}]}]}
        # This is the public export form, not a record request or message.
        response = self.session.post(UPDATE, json=payload, timeout=60, allow_redirects=False)
        response.raise_for_status()
        result = response.json()["components"][0]["effects"].get("download")
        if not result or len(result.get("content", "")) > MAX_EXPORT * 2:
            raise RuntimeError("Citrus export missing or oversized")
        cases = read_export(base64.b64decode(result["content"], validate=True))
        roll = cached_roll()
        try:
            return [self._lead(c, roll) for c in cases]
        finally:
            if roll:
                roll.db.close()

    def _lead(self, case, roll=None):
        probate = case["kind"] == "probate"
        owner = case["decedent"] if probate else "; ".join(case["owners"])
        lead = LeadPayload(bot_source=self.name, pipeline_lead_key=self.make_lead_key(self.name, case["case_number"]),
                           county="Citrus", distress_type=case["distress_type"], owner_name_records=owner,
                           full_name=case.get("petitioner") if probate else case["owners"][0], source_url=EXPORT,
                           admin_notes=f"Citrus {case['case_number']}: {case['citrus_case_type']}; subject property unverified.",
                           raw_payload={"source": "citrus_clerk_bulk", "county": "citrus", **case})
        return review_case(lead, case, roll)


def run():
    if not enabled():
        return {"name": FlCitrusClerkBot.name, "status": "skipped_disabled", "staged": 0, "duplicates": 0, "fetched": 0}
    return FlCitrusClerkBot().run()
