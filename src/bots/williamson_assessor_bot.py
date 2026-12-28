"""
Williamson County property values from open city parcel layers.

The county's own search (inigo.williamson-tn.org) refused scripted clients
on 2026-12-15 and is no longer read. Williamson is outside TPAD and the
Comptroller roll, so the value comes from two open ArcGIS layers that
republish the county assessor's parcel table. Neither host has a robots.txt
or licence text; both are plain public map services. Verified 2026-12-15.

  1. City of Franklin, Maps/IDT layer 4 ("Update Frequency: Monthly"):
     the Franklin growth boundary and Grassland. Current total market value,
     owner and parcel. This is the only free source of a current value.
  2. City of Brentwood, Hosted/CountyParcels: every parcel in the county,
     loaded 2025-04-07, before the 2025 reappraisal. Used for owner and
     parcel only; its value is kept as "prior_appraised" and never becomes
     property_value.

A lead outside the Franklin layer therefore gets an owner and parcel but no
value. One query per lead per layer, by street number and street name.

Distress type: N/A (enricher only)
"""

from __future__ import annotations

import re
import sys
import traceback as tb
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

from ._base import BotBase, _supabase
from ._value_guard import require_value_evidence, today_iso


FRANKLIN = "https://publicmaps.franklintn.gov/arcgis/rest/services/Maps/IDT/MapServer/4/query"
BRENTWOOD = "https://maps.brentwoodtn.gov/arcgis/rest/services/Hosted/CountyParcels/FeatureServer/0/query"
FRANKLIN_BASIS = "Williamson County assessor total market value, as published in the City of Franklin parcel layer"
# layer -> (url, address field, output fields by our name)
LAYERS = (
    ("franklin", FRANKLIN, "PROP_STREE", {
        "parcel_id": "PARCEL_ID", "lrsn": "LRSN", "owner": "OWNER1", "owner2": "OWNER2",
        "property_address": "PROP_STREE", "appraised": "total_market", "land_market": "land_market",
        "improvement": "imp_value", "last_price": "Consideration", "property_class": "PROPCLASS",
        "own_street": "OWN_STREET", "own_city": "OWN_CITY", "own_state": "OWN_STATE", "own_zip": "OWN_ZIP"}),
    ("brentwood", BRENTWOOD, "prop_stree", {
        "parcel_id": "parcel_id", "lrsn": "lrsn", "owner": "owner1", "owner2": "owner2",
        "property_address": "prop_stree", "prior_appraised": "total_valu", "last_price": "considerat",
        "own_street": "own_street", "own_city": "own_city", "own_state": "own_state", "own_zip": "own_zip"}),
)


def _text(value: Any) -> Optional[str]:
    text = " ".join(str(value).split()) if value is not None else ""
    return text or None


def layer_row(layer: str, fields: Dict[str, str], a: Dict[str, Any]) -> Dict[str, Any]:
    """One parcel from a layer, in the shape the bot stores."""
    out: Dict[str, Any] = {"source_layer": layer}
    for ours, theirs in fields.items():
        value = a.get(theirs)
        if ours in ("appraised", "prior_appraised", "land_market", "improvement", "last_price"):
            out[ours] = float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) and value > 0 else None
        elif ours == "lrsn":
            out[ours] = value if isinstance(value, int) and value > 0 else None
        elif ours == "property_class":
            out[ours] = str(value) if value else None
        else:
            out[ours] = _text(value)
    owner = " & ".join(x for x in (out.pop("owner", None), out.pop("owner2", None)) if x)
    out["owner"] = owner or None
    mailing = [out.pop(k, None) for k in ("own_street", "own_city", "own_state", "own_zip")]
    out["owner_address"] = ", ".join(x for x in mailing if x) or None
    return out


def _split_address(address: str) -> Optional[Tuple[str, str]]:
    """Extract street number + first significant street keyword.
    Returns (number, search_keyword) or None.
    """
    if not address:
        return None
    head = address.split(",")[0].strip()
    m = re.match(r"(\d+)\s+(.+)$", head)
    if not m:
        return None
    number = m.group(1)
    rest = m.group(2)
    tokens = [t for t in rest.split() if t.upper() not in {"N", "S", "E", "W", "NE", "NW", "SE", "SW"}]
    if not tokens:
        return None
    return (number, tokens[0])


class WilliamsonAssessorBot(BotBase):
    name = "williamson_assessor"
    description = "Williamson County value, owner and parcel from the open Franklin and Brentwood parcel layers"
    throttle_seconds = 1.5
    expected_min_yield = 1

    max_leads_per_run = 200

    def scrape(self) -> List[Any]:
        return []

    def run(self) -> Dict[str, Any]:
        started = datetime.now(timezone.utc)
        self._report_health(
            status="running", started_at=started, finished_at=None,
            fetched_count=0, parsed_count=0, staged_count=0, duplicate_count=0,
        )

        client = _supabase()
        if client is None:
            self._report_health(
                status="failed", started_at=started, finished_at=datetime.now(timezone.utc),
                fetched_count=0, parsed_count=0, staged_count=0, duplicate_count=0,
                error_message="no_supabase_client",
            )
            return {"name": self.name, "status": "no_supabase",
                    "enriched": 0, "skipped": 0, "staged": 0, "duplicates": 0, "fetched": 0}

        if not self._init_session():
            self._report_health(
                status="failed", started_at=started, finished_at=datetime.now(timezone.utc),
                fetched_count=0, parsed_count=0, staged_count=0, duplicate_count=0,
                error_message="failed_to_init_inigo_session",
            )
            return {"name": self.name, "status": "session_init_failed",
                    "enriched": 0, "skipped": 0, "staged": 0, "duplicates": 0, "fetched": 0}

        enriched = 0
        skipped = 0
        not_found = 0
        error_message: Optional[str] = None

        try:
            candidates = self._candidates(client)
            self.logger.info(f"{len(candidates)} Williamson candidates lacking property_value")

            for row in candidates[:self.max_leads_per_run]:
                addr = row.get("property_address") or ""
                hit = self._lookup(addr)
                if hit is None:
                    not_found += 1
                    continue

                update: Dict[str, Any] = {}
                # Authoritative — override any prior HMDA-anchored phantom.
                if hit.get("appraised"):
                    update["property_value"] = int(round(float(hit["appraised"])))
                    update["property_value_source"] = "williamson_assessor"
                    require_value_evidence(update, row, parcel=hit.get("parcel_id"), county="williamson",
                                           observed_on=today_iso(), basis=FRANKLIN_BASIS,
                                           record_address=hit.get("property_address"))
                if hit.get("owner") and not row.get("owner_name_records"):
                    update["owner_name_records"] = hit["owner"]
                existing_raw = row.get("raw_payload") or {}
                if not isinstance(existing_raw, dict):
                    existing_raw = {}
                # Key kept from the old search so the value guard and readers still find it.
                existing_raw["williamson_inigo"] = {**hit, "checked_at": today_iso()}
                update["raw_payload"] = existing_raw

                if not update:
                    skipped += 1
                    continue

                table = row["__table__"]
                try:
                    client.table(table).update(update).eq("id", row["id"]).execute()
                    enriched += 1
                except Exception as e:
                    self.logger.warning(f"  update failed id={row['id']}: {e}")

        except Exception as e:
            error_message = f"{type(e).__name__}: {e}\n{tb.format_exc()}"
            self.logger.error(f"FAILED: {e}")

        finished = datetime.now(timezone.utc)
        if error_message:
            status = "failed"
        elif enriched == 0 and not_found == 0:
            status = "zero_yield"
        elif enriched == 0:
            status = "all_dupes"
        else:
            status = "ok"

        self._report_health(
            status=status, started_at=started, finished_at=finished,
            fetched_count=enriched + skipped + not_found,
            parsed_count=enriched + skipped,
            staged_count=enriched, duplicate_count=skipped,
            error_message=error_message,
        )
        self.logger.info(f"enriched={enriched} skipped={skipped} not_found={not_found}")
        return {
            "name": self.name, "status": status,
            "enriched": enriched, "skipped": skipped, "not_found": not_found,
            "error": error_message,
            "staged": enriched, "duplicates": skipped,
            "fetched": enriched + skipped + not_found,
        }

    # ── Session bootstrap ──────────────────────────────────────────────────

    def _init_session(self) -> bool:
        return True     # open map layers: no session or token

    # ── Candidate query ─────────────────────────────────────────────────────

    def _candidates(self, client) -> List[Dict[str, Any]]:
        from ._slim_read import bounded_candidates, full_rows, in_play, live_only
        from datetime import datetime, timedelta, timezone
        cutoff = (datetime.now(timezone.utc) - timedelta(days=getattr(self, "not_found_retry_days", 30))).isoformat()
        out = []
        for table in ("homeowner_requests_staging", "homeowner_requests"):
            columns = "id,county,property_address,property_value,trustee_sale_date"
            if table.endswith("_staging"):
                columns += ",staging_status"
            def eligible(r):
                county = str(r.get("county") or "").lower().removesuffix(" county")
                address = str(r.get("property_address") or "").lower()
                return (r.get("property_value") is None and bool(address)
                        and (county == "williamson" or (not county and any(city in address for city in ['franklin', 'brentwood', 'nolensville', 'spring hill', 'fairview'])))
                        and (not r.get("last_miss") or r["last_miss"] < cutoff))
            # Rejected rows are dropped by the reader anyway; not sending them
            # fills each page with rows in play. max_rows still caps the lookups.
            candidates = bounded_candidates(client, table, columns, eligible, name=self.name, max_rows=200//2, priority_dates=True,
                                            refine=live_only if table.endswith("_staging") else None)
            fields = "id,property_address,county,owner_name_records,property_value,raw_payload" + (",staging_status" if table.endswith("_staging") else "")
            for r in full_rows(client, table, fields, [r["id"] for r in candidates]).values():
                if in_play(r) and r.get("property_value") is None:
                    r["__table__"] = table
                    out.append(r)
        return out

    def _lookup(self, address: str) -> Optional[Dict[str, Any]]:
        parts = _split_address(address)
        if not parts:
            return None
        number, street = parts
        street = re.sub(r"[^A-Za-z0-9]", "", street).upper()
        if not street:
            return None
        for layer, url, field, fields in LAYERS:
            # Directionals sit between the number and the street ("1284 W MAIN ST"),
            # so match the number, then the street name anywhere after it.
            res = self.fetch(url, params={
                "where": f"{field} LIKE '{number} %{street}%'",
                "outFields": ",".join(sorted(set(fields.values()))),
                "returnGeometry": "false", "resultRecordCount": 5, "f": "json"})
            if res is None or res.status_code != 200:
                continue
            try:
                features = res.json().get("features") or []
            except Exception:
                continue
            rows = [layer_row(layer, fields, f.get("attributes") or {}) for f in features if isinstance(f, dict)]
            rows = [r for r in rows if r.get("parcel_id") and (r.get("property_address") or "").startswith(number + " ")]
            if len(rows) == 1:
                return rows[0]
            if len(rows) > 1:
                return None     # several parcels share the number and street: do not guess
        return None


def run() -> dict:
    bot = WilliamsonAssessorBot()
    return bot.run()


if __name__ == "__main__":
    if len(sys.argv) > 1:
        bot = WilliamsonAssessorBot()
        for addr in sys.argv[1:]:
            print(f"{addr}: {bot._lookup(addr)}")
    else:
        print(run())
