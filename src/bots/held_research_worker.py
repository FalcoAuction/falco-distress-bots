"""Durable, bounded free-source research. Preview by default; --write claims tasks.

No whole-pipeline runner, paid enrichment, outreach, or promotion is invoked.
Hamilton CRE/land use existing qualification rules. Other lanes retain their
cards and get an explicit document/human research task, never guessed clearance.
"""
from __future__ import annotations

import argparse
import copy
import hashlib
import json
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit
from dateutil.tz import gettz

from ._public_job import public_job
from ._base import _supabase
from ._held_research import eligible, fingerprint, next_question, task, digest, card_for, stable
from ._held_research_sources import FreeCountySources, SourceUnavailable
from ._held_research_followups import followups
from ._held_research_parcels import CachedParcels
from ._held_research_readers import GapReaders
from . import _signer_lookup, _entity_signer
from ._cre_review import HAMILTON_TRUSTEE_URL, HAMILTON_ASSESSOR_URL
from ._pilot_review import merge_review
from .cre_review_bot import CreReviewBot, plan_rows
from .land_review_bot import LandReviewBot, HAMILTON_ZIP_URL
from ._land_review import tract, review, build_card
from ._source_access import STOPPED
from .pretrace_check_bot import fetch_cards, collect, write_results

TABLE = "homeowner_requests_staging"
FIELDS = ("id,bot_source,county,distress_type,staging_status,rejection_reason,pipeline_lead_key,staged_at,"
          "pretrace_generation,full_name,owner_name_records,property_address,phone,email,source_url,"
          "trustee_sale_date,property_value,property_value_source,property_value_as_of,raw_payload,phone_metadata")


def load_rows(client, ids):
    rows = []
    for offset in range(0, len(ids), 40):
        rows.extend(client.table(TABLE).select(FIELDS).in_("id", ids[offset:offset + 40]).execute().data or [])
    return rows


def discover(client):
    cards = fetch_cards(client)
    ids = [r["id"] for r in cards if (r.get("pilot_review") or {}).get("route")
           in {"research_hold", "first_trace_review"} and not (r.get("pilot_review") or {}).get("manual")]
    # Existing partial index covers tagged assets, including those with no
    # real-estate pilot card. Do not scan all 50k staging payloads.
    after = "00000000-0000-0000-0000-000000000000"
    while True:
        page = (client.table(TABLE).select("id,pp:raw_payload->personal_property")
                .not_.is_("raw_payload->personal_property", "null").gt("id", after)
                .order("id").limit(200).execute().data) or []
        ids.extend(r["id"] for r in page if (r.get("pp") or {}).get("region") == "TN"
                   and not (r.get("pp") or {}).get("routable") and not (r.get("pp") or {}).get("duplicate_of"))
        if len(page) < 200:
            break
        after = page[-1]["id"]
    return [r for r in load_rows(client, sorted(set(ids))) if eligible(r)]


class Researcher:
    def __init__(self, client, today, sources=None, rows=()):
        self.client, self.today = client, today
        self.sources = sources or FreeCountySources(today)
        self.versions = {}
        self.cre_evidence = {}
        self.land_evidence = None
        self.land_loaded = False
        self.parcels = {str((r.get("raw_payload") or {}).get("parcel")) for r in rows
                        if r.get("bot_source") == "hamilton_tax_delinquent" and (r.get("raw_payload") or {}).get("parcel")}
        self.cre_loaded = False
        self.cre_all = None
        self.land_identities = {tuple(t["identity"]) for r in rows if card_for(r).get("lane") == "land"
                                for t in [tract(r)] if t}
        self.land_events = None
        self.signer_cache = {}
        self.parcel_cache = CachedParcels(today)
        self.gap_readers = GapReaders(today)

    def wake_version(self, row):
        """Only implemented readers get periodic rechecks; unsupported gaps park.

        Each reader also has a durable per-result cooldown, so unrelated record
        changes cannot repeat a refused access path or an unchanged lookup.
        """
        names = self.gap_readers.applicable(row)
        if not names:
            return ''
        states = (row.get('raw_payload') or {}).get('free_research') or {}
        return digest([(name, ('due', self.today.isoformat()) if states.get(name, {}).get('next_check', '') <= self.today.isoformat()
                        else ('waiting', states[name]['next_check'])) for name in names])

    def company_lookup(self, row):
        """Read one permitted county business source; never call a contact API.

        Durable previous answers (including no matches) are reused for 180 days.
        A license gives a person worth asking, never current authority to sell.
        """
        if str(row.get("county") or "").strip().lower() != "hamilton":
            return None
        entity = row.get("owner_name_records") or row.get("full_name")
        if not _entity_signer.is_company_name(entity):
            return None
        key = _entity_signer.entity_key(entity)
        if key in self.signer_cache:
            return self.signer_cache[key]
        raw = row.get("raw_payload") or {}
        stored = (raw.get("signer_lookup") or {}).get(_signer_lookup.CLERK_KEY)
        if not _signer_lookup.is_fresh(stored, entity, self.today):
            previous = (self.client.table("held_research_attempts").select("result")
                        .eq("lead_id", row["id"]).order("id", desc=True).limit(5).execute().data or [])
            for attempt in previous:
                for check in (attempt.get("result") or {}).get("free_source_checks", []):
                    candidate = check.get("record")
                    if check.get("source") == _signer_lookup.CLERK_KEY and _signer_lookup.is_fresh(candidate, entity, self.today):
                        stored = candidate
                        break
                if _signer_lookup.is_fresh(stored, entity, self.today):
                    break
        reused = _signer_lookup.is_fresh(stored, entity, self.today)
        if not reused:
            html = self.sources.clerk(entity)
            stored = _signer_lookup.clerk_result(entity, _signer_lookup.clerk_query(entity), html, self.today)
            if stored is None:
                raise SourceUnavailable("clerk_result_unreadable")
        result = {"source": _signer_lookup.CLERK_KEY, "facts": ["signing_authority", "public_contact"],
                  "status": "cached" if reused else "read", "record": stored,
                  "limitation": "Named business contacts only; no signing authority or owner phone inferred."}
        self.signer_cache[key] = result
        return result

    def events_for(self, row):
        land = tract(row)
        if not land:
            return []
        identity = tuple(land["identity"])
        if self.land_events is None or identity not in self.land_identities:
            self.land_identities.add(identity)
            self.land_events = LandReviewBot().load_events(self.client, self.land_identities, self.today)
        return list(self.land_events.get(identity, []))

    def source_version(self, row):
        # A changed county file reopens parked tasks; an unchanged file does not.
        if row.get("bot_source") != "hamilton_tax_delinquent" or card_for(row).get("lane") not in {"cre", "land"}:
            return self.parcel_cache.version(row) + self.wake_version(row)
        if "hamilton" not in self.versions:
            hashes = []
            for url in sorted(self.sources.allowed):
                try:
                    response = self.sources.fetch(url)
                    hashes.append((url, response.status_code, hashlib.sha256(response.content).hexdigest(),
                                   response.headers.get("Last-Modified")))
                except SourceUnavailable:
                    # Outage is not new evidence. Defer claims until the source
                    # bundle is complete; do not consume a row's retry budget.
                    self.versions["hamilton"] = None
                    return None
            self.versions["hamilton"] = digest(hashes)
        version = self.versions["hamilton"]
        if version is not None and card_for(row).get("lane") == "land":
            # A new independent staged event can resolve a land hold even if
            # the county documents and the held row have not changed.
            version = digest([version, sorted(digest(stable(e)) for e in self.events_for(row))])
        return digest([version, self.wake_version(row)]) if version is not None else None

    def research(self, row):
        original = row
        row = copy.deepcopy(row)
        checks, errors = [], []
        evidence_patch = {}
        if eligible(row):
            parcel = self.parcel_cache.lookup(row)
            checks.append({"source": "comptroller_county_cache", "facts": ["parcel_owner", "value"], **parcel})
            if parcel.get('status') == 'matched':
                # Exact parcel/county/unit already checked. Retain the dated
                # county record for existing daily value/owner enrichers.
                previous = (row.get('raw_payload') or {}).get('comptroller_parcel')
                if previous != parcel['record']:
                    evidence_patch['comptroller_parcel'] = parcel['record']
                    row.setdefault('raw_payload', {})['comptroller_parcel'] = parcel['record']
            new_checks, new_patch = self.gap_readers.run(row)
            checks.extend(new_checks)
            evidence_patch.update(new_patch)
            row.setdefault('raw_payload', {}).update(new_patch)
            try:
                found = self.company_lookup(row)
                if found:
                    checks.append(found)
                    row.setdefault("raw_payload", {}).setdefault("signer_lookup", {})[_signer_lookup.CLERK_KEY] = found["record"]
                    if row['raw_payload']['signer_lookup'] != (original.get('raw_payload') or {}).get('signer_lookup'):
                        evidence_patch['signer_lookup'] = row['raw_payload']['signer_lookup']
            except SourceUnavailable:
                errors.append("company_source_unavailable")
        result = self._research(row)
        result.setdefault('patch', {}).update(evidence_patch)
        result["before"] = card_for(original)
        if result.get("facts") and original.get("bot_source") == "hamilton_tax_delinquent":
            checks.append({"source": "hamilton_county_files", "status": "read",
                           "facts": ["parcel_owner", "tax_balance", "event_outcome", "value"],
                           "record": result["facts"], "receipts": result.get("evidence", [])})
        # Existing free pipeline collectors retain instruments, tax details and
        # public contacts. Expose their coverage instead of treating a column
        # (especially mortgage_balance) as current debt or a verified contact.
        raw = original.get("raw_payload") or {}
        for key, facts in (("shelby_chain", ["recorded_debt", "event_outcome"]),
                           ("public_contact_candidates", ["public_contact"]),
                           ("trustee_detail", ["tax_balance"])):
            if raw.get(key):
                checks.append({"source": key, "status": "stored_only", "facts": facts,
                               "record": raw[key], "limitation": "Not refreshed by this attempt; exact asset and date still require verification."})
        if any(c.get('status') in {'matched_publication', 'matched_court_tax_record', 'entries_found', 'publication_found', 'retrieved_partial_history'} for c in checks):
            result['reason'] = 'free_evidence_saved_remaining_hold_requires_verification'
            result['evidence'] = result.get('evidence', []) + [
                {'source': c['source'], 'status': c['status'], 'source_url': c.get('source_url'),
                 'checked_on': c.get('checked_on'), 'limitation': c.get('limitation')}
                for c in checks if c.get('source') in self.gap_readers.applicable(row)]
        if result.get('reason') == 'no_permitted_automatic_adapter' and any(
                c.get('status') in {'matched', 'no_unique_match', 'no_recent_entry', 'no_current_publication'} for c in checks):
            result['reason'] = 'free_sources_checked_remaining_fact_unresolved'
        result["free_source_checks"] = checks
        result["followups"] = followups(original, self.today, after=result.get("after"), checks=checks)
        if errors:
            result["source_gaps"] = errors
            # Retain independently obtained county evidence, but retry the failed
            # company check instead of parking a transient refusal as a no-match.
            result["status"] = "retry"
        return result

    def _research(self, row):
        card = card_for(row)
        result = {"lead_id": row["id"], "lane": card.get("lane"), "before": card,
                  "next_question": next_question(row), "evidence": [], "patch": {},
                  "checked_at": datetime.now(timezone.utc).isoformat()}
        if not eligible(row):
            return {**result, "status": "done", "reason": "manual_or_ineligible_preserved"}
        if card.get("lane") == "personal_property":
            from ._personal_property import classify
            result["qualification"] = classify(row)
            return {**result, "status": "human_required", "reason": "asset_inventory_authority_or_availability_needs_document",
                    "evidence": [{"kind": "stored_evidence_only", "source_url": row.get("source_url"),
                                  "note": "Requalified stored asset evidence. No new inventory, authority or seller availability proof obtained."}]}
        if row.get("bot_source") != "hamilton_tax_delinquent" or card.get("lane") not in {"cre", "land"}:
            if card.get("lane") == "cre" and row.get("bot_source") in {"nashville_ledger", "memphis_daily_news", "mackie_wolf_trustee", "brock_scott_trustee"}:
                # Pure reviewer only. Stopped publications remain historical;
                # this does not fetch them or turn a passed date into a sale.
                plans = plan_rows([row], lambda _: None, self.today)
                found = next((p for p in plans if p["id"] == row["id"]), None)
                if found:
                    final = found["patch"].get("pilot_review", card)
                    return {**result, "patch": found["patch"], "after": final, "facts": found["facts"],
                            "status": "blocked", "reason": "stored_evidence_requalified_current_source_still_required",
                            "evidence": [{"source_url": row.get("source_url"), "kind": "stored_evidence_only",
                                          "note": "Stored evidence requalified; no new publication or sale outcome obtained."}]}
            return {**result, "status": "human_required", "reason": "no_permitted_automatic_adapter",
                    "evidence": [{"source_url": row.get("source_url"), "kind": "stored_evidence_only",
                                  "note": "No new source read. Existing hold retained; document or human verification required."}]}
        try:
            if card["lane"] == "cre":
                bot = CreReviewBot(write=False, today=self.today)
                bot.fetch = self.sources.fetch
                parcel = str((row.get("raw_payload") or {}).get("parcel") or "")
                if not parcel or parcel.startswith("PER-"):
                    return {**result, "status": "human_required", "reason": "real_property_parcel_required"}
                if not self.cre_loaded or parcel not in self.parcels:
                    self.parcels.add(parcel)
                    self.cre_all = bot.hamilton_evidence(self.parcels)
                    self.cre_loaded = True
                ev = self.cre_all
                if ev is None:
                    raise SourceUnavailable("county_evidence_unavailable")
                # Include earlier copies in the same filing, so a scoped review
                # cannot accidentally resurrect a duplicate.
                peers = [row]
                if row.get("pipeline_lead_key"):
                    peers = self.client.table(TABLE).select(FIELDS).eq("bot_source", row["bot_source"]).eq(
                        "pipeline_lead_key", row["pipeline_lead_key"]).neq("staging_status", "rejected").execute().data or [row]
                    peers = [row if p["id"] == row["id"] else p for p in peers]
                plans = plan_rows(copy.deepcopy(peers), bot.evidence_lookup(ev), self.today)
                found = next((p for p in plans if p["id"] == row["id"]), None)
                if not found:
                    return {**result, "status": "human_required", "reason": "reviewer_has_no_card"}
                patch = found["patch"]
                result["facts"] = found["facts"]
            else:
                bot = LandReviewBot()
                def fetch(url, *args, **kwargs):
                    response = self.sources.fetch(url)
                    if url == HAMILTON_ZIP_URL:
                        bot._last_trustee_response = response
                    return response
                bot.fetch = fetch
                land = tract(row)
                if not land:
                    return {**result, "status": "human_required", "reason": "exact_tract_not_established"}
                if not self.land_loaded:
                    self.land_evidence = bot.hamilton_sources(self.today)
                    self.land_loaded = True
                ev = self.land_evidence
                if ev is None:
                    raise SourceUnavailable("county_evidence_unavailable")
                identity = tuple(land["identity"])
                events = self.events_for(row)
                stopped_hosts = {v["host"].removeprefix("www.") for k, v in STOPPED.items()
                                 if k != "memphis_daily_news:detail"}
                # Historical notices stay in the evidence, but a stopped source
                # or undated record cannot establish a current second event.
                events = [{**e, "status": "unknown", "detail": "source_stopped_or_undated"}
                          if (urlsplit(e.get("source_url") or "").netloc.removeprefix("www.") in stopped_hosts
                              or not e.get("date")) else e for e in events]
                events += [e for e in ev["events"] if tuple(e["identity"]) == identity]
                outcome = review(row, land, events)
                candidate = build_card(row, land, outcome, self.today, ev["roll"])
                patch = {"pilot_review": merge_review(card, candidate)}
                result["facts"] = {"matched": outcome["matched"], "rejected": outcome["rejected"],
                                   "roll_date": ev["roll"].get("file_date"), "sale_list": ev["sale_list"]}
            final = patch.get("pilot_review", card)
            result.update(patch=patch, after=final, evidence=list(self.sources.receipts),
                          next_question=final.get("verify_next") or final.get("route_reason"))
            result["status"] = "done" if final.get("route") in {"removed", "first_trace_review"} else "blocked"
            result["reason"] = final.get("route_reason", "qualification_rechecked")
        except SourceUnavailable:
            result.update(status="retry", reason="source_unavailable_not_withdrawn", evidence=list(self.sources.receipts))
        return result


def run(client, *, write=False, limit=10, budget_seconds=600, today=None, research_preview=False, ids=None):
    local_zone = gettz("America/Chicago")
    if local_zone is None and today is None:
        raise RuntimeError("America/Chicago timezone unavailable")
    today = today or datetime.now(local_zone).date()
    started = time.monotonic()
    rows = load_rows(client, ids) if ids is not None else discover(client)
    if write:
        rows = [r for r in rows if eligible(r)]
    researcher = Researcher(client, today, rows=rows)
    # Discovery never downloads public documents. Work claims do that once per
    # batch. Row changes wake tasks; source-version rechecks are explicit below.
    tasks = sorted((task(r, today) for r in rows), key=lambda t: (t["priority"], t["lead_id"]))
    report = {"discovered": len(tasks), "write": write, "priority_preview": tasks[:limit], "results": [],
              "by_lane": dict(Counter(t["lane"] for t in tasks))}
    if not write:
        report["tasks"] = tasks
        if research_preview:
            by_id = {r["id"]: r for r in rows}
            for item in tasks[:min(max(limit, 1), 50)]:
                if time.monotonic() - started >= budget_seconds:
                    break
                report["results"].append(researcher.research(by_id[item["lead_id"]]))
        return report
    # A document change, not the clock, wakes a previously exhausted search.
    # The claim RPC cannot filter by source. If the source bundle is incomplete,
    # defer the batch before taking any leases: repeated outages must not exhaust
    # unchanged rows or attribute partial new evidence to an old source version.
    versions = {r["id"]: researcher.source_version(r) for r in rows}
    failed_ids = [rid for rid, version in versions.items() if version is None]
    report["source_unavailable"] = failed_ids
    healthy = [r for r in rows if r['id'] not in failed_ids]
    if healthy:
        tasks = [task(row, today, versions[row["id"]]) for row in healthy]
        client.rpc("enqueue_held_research", {"p_tasks": tasks}).execute()
    for _ in range(0 if not healthy else min(max(limit, 1), 50)):
        if time.monotonic() - started >= budget_seconds:
            break
        claimed = client.rpc("claim_held_research_scoped", {"p_limit": 1, "p_ids": [r['id'] for r in healthy]}).execute().data or []
        if not claimed:
            break
        claim = claimed[0]
        current = load_rows(client, [claim["lead_id"]])
        if not current:
            report["results"].append({"lead_id": claim["lead_id"], "status": "retry",
                                      "reason": "claimed_row_unread", "finish": None})
            continue  # Never manufacture evidence for an unreadable row; the lease expires.
        row = current[0]
        version = researcher.source_version(row) if eligible(row) else ""
        if not eligible(row):
            result = researcher.research(row)
        elif version is None:
            result = {"status": "retry", "reason": "source_unavailable_not_withdrawn", "patch": {}}
        elif fingerprint(row, version) != claim["fingerprint"]:
            result = {"status": "retry", "reason": "material_facts_changed", "patch": {}}
        else:
            try:
                result = researcher.research(row)
            except Exception as exc:
                # Never log response bodies/credentials; evidence still survives.
                result = {"status": "retry", "reason": type(exc).__name__, "patch": {},
                          "evidence": list(researcher.sources.receipts)}
        patch = result.pop("patch", {})
        finished = client.rpc("finish_held_research", {"p_lead_id": row["id"], "p_token": claim["lease_token"],
            "p_fingerprint": claim["fingerprint"], "p_result": result, "p_status": result["status"],
            "p_expected_generation": row.get("pretrace_generation"), "p_patch": patch}).execute().data
        actual_status = finished.get("status", "retry") if isinstance(finished, dict) else "retry"
        report["results"].append({"lead_id": row["id"], "status": actual_status, "reason": result["reason"],
                                  "finish": finished, "research": result})
    # Existing CAS check includes all sibling cards and CRM holds. Saving a
    # first-trace card here does not authorize outreach or spend.
    checked = collect(client, [], today=today, refresh_cards=True)
    report["qualification"] = write_results(client, checked["rows"], checked["results"])
    report["unread"] = checked["unread"]
    report["needs_attention"] = bool(failed_ids or checked["unread"] or report["qualification"].get("failed")
        or report["qualification"].get("conflict") or any(not (isinstance(r.get("finish"), dict)
            and r["finish"].get("ok")) for r in report["results"]))
    return report


def public_result(result):
    """The run without lead contents: ids, statuses and counts only. An allowlist,
    so a field added later stays out until it is named here."""
    out = {k: result.get(k) for k in ("discovered", "write", "by_lane", "source_unavailable", "unread", "needs_attention")}
    out["qualification"] = {k: len(v) if isinstance(v, (list, dict)) else v
                            for k, v in (result.get("qualification") or {}).items() if not isinstance(v, str)}
    out["results"] = []
    for r in result.get("results") or []:
        finish = r.get("finish") if isinstance(r.get("finish"), dict) else {}
        checks = (r.get("research") or {}).get("free_source_checks") if isinstance(r.get("research"), dict) else None
        out["results"].append({"lead_id": r.get("lead_id"), "status": r.get("status"), "reason": r.get("reason"),
                               "finish_ok": finish.get("ok"), "patched": finish.get("patched"),
                               "source_checks": len(checks or [])})
    return out


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--write", action="store_true")
    mode.add_argument("--research-preview", action="store_true", help="read free sources and preview qualification; no DB writes")
    parser.add_argument("--limit", type=int, default=10)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--env-file", type=Path)
    parser.add_argument("--ids-file", type=Path, help="JSON list of staging IDs; scope both previews and guarded claims")
    args = parser.parse_args()
    if args.env_file:
        from dotenv import load_dotenv
        load_dotenv(args.env_file, override=False)
    client = _supabase()
    if client is None:
        raise SystemExit("Database configuration unavailable")
    ids = json.loads(args.ids_file.read_text(encoding="utf-8")) if args.ids_file else None
    if ids is not None and (not isinstance(ids, list) or not 1 <= len(ids) <= 50
                            or any(not isinstance(i, str) for i in ids) or len(set(ids)) != len(ids)):
        raise SystemExit("IDs must be a unique list of 1 to 50 staging IDs")
    result = run(client, write=args.write, limit=args.limit, research_preview=args.research_preview, ids=ids)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(public_result(result) if public_job() else result, indent=2, default=str), encoding="utf-8")
    print(json.dumps({"discovered": result["discovered"], "processed": len(result["results"]), "write": args.write}))
    if result.get("needs_attention"):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
