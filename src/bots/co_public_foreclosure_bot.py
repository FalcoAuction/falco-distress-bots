"""Default-off early Colorado foreclosure intake from published NED reports."""
from __future__ import annotations

import argparse
import json
import os
from dataclasses import asdict
from datetime import date, timedelta
from pathlib import Path

from ._base import BotBase
from ._co_access import ColoradoReportReader
from ._co_ned import (parse_arapahoe, parse_jefferson,
                     discover_arapahoe_reports, discover_jefferson_reports)
from ._co_review import make_lead

SPECS = json.loads(Path(__file__).with_name("co_foreclosure_sources.json").read_text(encoding="utf-8"))
PARSERS = {"Arapahoe": parse_arapahoe, "Jefferson": parse_jefferson}
DISCOVER = {"Arapahoe": discover_arapahoe_reports, "Jefferson": discover_jefferson_reports}


def enabled():
    return os.getenv("FALCO_CO_PIPELINE_ENABLED", "0") == "1"


def choose_cases(records):
    """Same county/case survives republication, with conflicts retained as holds."""
    cases = {}
    for record in records:
        key = record["case_key"]
        existing = cases.get(key)
        if existing is None:
            cases[key] = record
            continue
        if (record.get("report_date") or "") > (existing.get("report_date") or ""):
            cases[key] = record
            existing, record = record, existing
        if existing.get("address") != record.get("address"):
            existing = dict(existing)
            existing["parse_warnings"] = sorted(set(existing.get("parse_warnings", [])) | {"republished_case_address_conflict"})
            existing["research_hold"] = True
            cases[key] = existing
    return list(cases.values())


class ColoradoNEDBot(BotBase):
    throttle_seconds = 2.0
    frozen_after_runs = 18  # Weekly reports do not change every daily run.

    def __init__(self, spec, *, today=None, lookback_days=31):
        self.spec, self.name = spec, spec["bot_source"]
        self.today = today or date.today()
        self.lookback_days = min(90, max(1, lookback_days))
        self.exclusions = []
        super().__init__()

    def collect(self, *, enrich=True):
        """Explicit local preview. No database, health write or paid service."""
        from ._co_assessor import enrich_case
        reader = ColoradoReportReader(self, self.spec)
        reader.check_terms(self.today)
        html = reader.get(self.spec["index_url"]).decode("utf-8", errors="replace")
        reports = DISCOVER[self.spec["county"]](html, base_url=self.spec["index_url"], today=self.today)
        cutoff = (self.today - timedelta(days=self.lookback_days)).isoformat()
        reports = [r for r in reports if cutoff <= r["report_date"] <= self.today.isoformat()]
        if len(reports) > 14:
            raise RuntimeError("Colorado report bound exceeded")
        records = []
        for report in reports:
            blob = reader.get(report["source_url"])
            rows = PARSERS[self.spec["county"]](blob, source_url=report["source_url"], observed_on=self.today)
            for row in rows:
                row["report_date"] = report["report_date"]
                if not all(row.get(k) for k in ("case_key", "foreclosure_number")):
                    self.exclusions.append({"source_url": report["source_url"], "source_pages": row.get("source_pages"),
                                            "parse_warnings": row.get("parse_warnings"), "reason": "missing_case_identity"})
                    continue
                if row.get("ned_date") and cutoff <= row["ned_date"] <= self.today.isoformat():
                    records.append(row)
            if len(records) > 1000:
                raise RuntimeError("Colorado case bound exceeded")
        leads = []
        for record in choose_cases(records):
            assessor = enrich_case(record, session=self.session) if enrich else {"status": "not_checked"}
            leads.append(make_lead(self.spec, record, self.today, assessor))
        return leads

    def scrape(self):
        return self.collect() if enabled() else []

    def run(self):
        if not enabled():
            return {"bot": self.name, "status": "skipped_disabled", "staged": 0}
        return super().run()

    def _write_staging(self, leads):
        # Historical PDF sightings must not refresh an active-sale clock. The
        # shared base writer touches live last_seen; use bounded insert-only
        # identity checks here, preserving every existing review and hold.
        from ._base import _supabase
        client = _supabase()
        if client is None:
            return 0, 0
        staged = dupes = 0
        unique = {lead.pipeline_lead_key: lead for lead in leads}
        dupes += len(leads) - len(unique)
        items = list(unique.values())
        for start in range(0, len(items), 200):
            batch = items[start:start + 200]
            keys = [lead.pipeline_lead_key for lead in batch]
            rows = (client.table("homeowner_requests_staging").select("id,pipeline_lead_key")
                    .eq("bot_source", self.name).in_("pipeline_lead_key", keys).limit(5000).execute().data or [])
            live = (client.table("homeowner_requests").select("id,pipeline_lead_key")
                    .eq("source", "bot").in_("pipeline_lead_key", keys).limit(5000).execute().data or [])
            if len(rows) >= 5000 or len(live) >= 5000:
                raise RuntimeError("Colorado identity lookup reached safety cap")
            seen = {row["pipeline_lead_key"] for row in rows + live}
            pending = [lead.as_db_row(self.run_id) for lead in batch if lead.pipeline_lead_key not in seen]
            dupes += len(batch) - len(pending)
            if pending:
                inserted = client.table("homeowner_requests_staging").insert(pending).execute().data or []
                staged += len(inserted)
        return staged, dupes


def registrations():
    return [(spec["bot_source"], lambda spec=spec: ColoradoNEDBot(spec).run()) for spec in SPECS]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--preview", type=Path, required=True, help="Write local JSON only; never stages or enables collectors")
    parser.add_argument("--as-of", type=date.fromisoformat, default=date.today())
    parser.add_argument("--no-assessor", action="store_true")
    args = parser.parse_args()
    leads, exclusions = [], []
    for spec in SPECS:
        bot = ColoradoNEDBot(spec, today=args.as_of)
        leads.extend(asdict(lead) for lead in bot.collect(enrich=not args.no_assessor))
        exclusions.extend(bot.exclusions)
    args.preview.parent.mkdir(parents=True, exist_ok=True)
    args.preview.write_text(json.dumps({"prepared_on": args.as_of.isoformat(), "mode": "local_preview", "leads": leads, "excluded_rows": exclusions}, indent=2), encoding="utf-8")
    print(json.dumps({"mode": "local_preview", "total": len(leads), "by_county": {s["county"]: sum(x["county"] == s["county"] for x in leads) for s in SPECS}}))


if __name__ == "__main__":
    main()
