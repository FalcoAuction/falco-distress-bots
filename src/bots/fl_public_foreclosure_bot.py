"""Default-off county-published foreclosure reports, never court search portals."""
from __future__ import annotations

import hashlib
import importlib
import json
from datetime import date
from functools import partial
from pathlib import Path

from ._base import BotBase
from ._fl_expansion import cached_roll, enabled
from ._fl_public_access import PublicReportReader
from ._fl_public_review import eligible, make_lead

SOURCES_PATH = Path(__file__).with_name("fl_foreclosure_sources.json")


def sources():
    return json.loads(SOURCES_PATH.read_text(encoding="utf-8"))


class FlPublicForeclosureBot(BotBase):
    expected_min_yield = 0
    throttle_seconds = 2.0
    frozen_after_runs = 10000

    def __init__(self, spec):
        self.spec, self.name = spec, spec["name"]
        self.receipt = {}
        super().__init__()

    def scrape(self):
        if not enabled():
            return []
        today = date.today()
        reader = PublicReportReader(self, self.spec)
        reader.check_terms(today)
        module = importlib.import_module("src.bots." + self.spec["module"])
        parser = getattr(module, self.spec["parser"])
        urls = [self.spec["url"]]
        if self.spec.get("discovery"):
            page = reader.get(self.spec["url"]).decode("utf-8", errors="replace")
            discover = getattr(module, self.spec["discovery"])
            args = self.spec.get("discovery_args", {})
            found = discover(page, today, **args) if self.spec.get("signal") == "filing" or self.spec["county"] == "Hernando" else discover(page, **args)
            urls = [found] if isinstance(found, str) else found
            if len(urls) > 12:
                raise RuntimeError("Too many report links; manual review required")
        records, documents = [], []
        for url in urls:
            content = reader.get(url)
            digest = hashlib.sha256(content).hexdigest()
            data = content.decode("utf-8", errors="replace") if self.spec["format"] == "html" else content
            parsed = parser(data, today)
            if len(parsed) > 2000:
                raise RuntimeError("Report record cap exceeded")
            documents.append({"url": url, "sha256": digest, "bytes": len(content), "records": len(parsed)})
            for row in parsed:
                row.update(source_url=url, source_sha256=digest)
            records.extend(parsed)
        # A publication may repeat a case; conflicting same-day records fail
        # closed, including a cancellation in one of two overlapping reports.
        unique = {}
        for case in records:
            key = (case["case_number"], case.get("sale_date"), case.get("filed"))
            old = unique.get(key)
            if old and any(old.get(k) != case.get(k) for k in ("status", "case_status", "property_address", "parcel_id", "judgment_amount")):
                raise RuntimeError("Conflicting report records require review")
            unique[key] = case
        current = [c for c in unique.values() if eligible(c, today)]
        if len(current) > 1000:
            raise RuntimeError("Current-record cap exceeded")
        self.receipt = {"name": self.name, "county": self.spec["county"], "checked_on": today.isoformat(),
                        "signal": self.spec["signal"], "documents": documents, "parsed": len(unique),
                        "eligible": len(current), "excluded": len(unique) - len(current),
                        "excluded_observations": [{k: c.get(k) for k in ("case_number", "sale_date", "filed", "status", "case_status")}
                                                  for c in unique.values() if not eligible(c, today)],
                        "lifecycle_note": "Dated observations only. Prior staged observations are not current-status assertions; cancellation, reschedule and title review remain required."}
        roll = cached_roll()
        try:
            return [make_lead(self.spec, c, today, roll) for c in current]
        finally:
            if roll:
                roll.db.close()


def run_source(spec):
    if not enabled():
        return {"name": spec["name"], "status": "skipped_disabled", "fetched": 0, "staged": 0, "duplicates": 0}
    return FlPublicForeclosureBot(spec).run()


def registrations():
    return [(s["name"], partial(run_source, s)) for s in sources()]
