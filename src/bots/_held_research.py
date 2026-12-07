"""Deterministic research policy. No network, outreach, or paid enrichment."""
from __future__ import annotations

import hashlib
import json
from datetime import date

VERSION = 3
VOLATILE = {"reviewed_at", "checked_at", "fetched_at", "updated_at", "last_seen_at", "run_at",
            "last_seen", "last_seen_on", "last_seen_date", "last_attempt_at"}


def stable(value):
    if isinstance(value, dict):
        return {k: stable(v) for k, v in value.items() if k not in VOLATILE}
    if isinstance(value, list):
        return [stable(v) for v in value]
    return value


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, default=str).encode()).hexdigest()


def card_for(row):
    raw = row.get("raw_payload") or {}
    if raw.get("pilot_review"):
        return raw["pilot_review"]
    asset = raw.get("personal_property") or {}
    if asset and asset.get("region") == "TN" and not asset.get("routable") and not asset.get("duplicate_of"):
        return {"lane": "personal_property", "route": "research_hold", "deadline": asset.get("deadline"),
                "verify_next": asset.get("next_action"), "route_reason": asset.get("not_routable_reason")}
    return {}


def fingerprint(row, source_version=""):
    # Do not let our own reviewer output or bookkeeping reopen a dead end.
    raw = row.get("raw_payload") or {}
    inputs = {k: v for k, v in raw.items()
              if k not in {"pilot_review", "cre_review", "pretrace_check", "held_research", "free_research"}}
    card = raw.get("pilot_review") or {}
    return digest(stable({"version": VERSION,
                         "row": {k: v for k, v in row.items() if k not in
                                 {"raw_payload", "pretrace_generation", "staged_at"}},
                         "inputs": inputs, "lane": card_for(row).get("lane"),
                         "manual": card if card.get("manual") else False})) + ":" + source_version


def eligible(row):
    card = card_for(row)
    raw = row.get("raw_payload") or {}
    in_tn = (not str(row.get("bot_source") or "").startswith(("fl_", "co_"))
             and str(raw.get("state") or raw.get("region") or "TN").upper() in {"TN", "TENNESSEE"})
    return (in_tn and row.get("staging_status") != "rejected" and not card.get("manual")
            and card.get("route") in {"research_hold", "first_trace_review"})


def priority(row, today):
    card = card_for(row)
    deadline = (card.get("economics") or {}).get("deadline") or card.get("deadline") or row.get("trustee_sale_date")
    if isinstance(deadline, dict):
        deadline = deadline.get("date")
    try:
        days = (date.fromisoformat(str(deadline)[:10]) - today).days
    except ValueError:
        days = None
    # Expired deadlines need disposition checking, never an automatic sale claim.
    urgency = 0 if days is not None and 0 <= days <= 14 else 1 if days is not None and -14 <= days < 0 else 2
    contact = bool(row.get("phone") or row.get("email"))
    lane = card.get("lane", "unknown")
    lane_order = {"cre": 0, "land": 1, "personal_property": 2, "pre_foreclosure": 3, "tax": 4, "probate": 5}
    try:
        value = max(0, min(99, int(float(row.get("property_value") or 0) // 100000)))
    except (TypeError, ValueError, OverflowError):
        value = 0
    return urgency * 100000 + (0 if contact else 10000) + lane_order.get(lane, 6) * 1000 + 99 - value


def next_question(row):
    card = card_for(row)
    return card.get("verify_next") or card.get("route_reason") or "Verify the exact asset, active event and signing authority."


def task(row, today, source_version=""):
    card = card_for(row)
    return {"lead_id": row["id"], "lane": card.get("lane", "unknown"),
            "priority": priority(row, today), "fingerprint": fingerprint(row, source_version)}
