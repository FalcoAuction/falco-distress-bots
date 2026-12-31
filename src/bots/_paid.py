"""Bots that spend money per lookup, and the one switch that runs them.

With the switch off, both the runner and direct bot entrypoints park paid
lookups (status parked_paid_data). Funding or enabling data providers needs
explicit authorization and a separately verified candidate-eligibility path.
This switch never authorizes outreach; the legacy bulk dial probe stays off.
"""
from __future__ import annotations

import os
from functools import wraps

PAID_BOTS = frozenset({
    "tracerfy_skip_trace",      # Tracerfy instant trace with DNC/TCPA flags
    "middle_tn_skiptrace",      # BatchData skip trace
    "enformion_skip_trace",     # Enformion contact enrich
    "middle_tn_twilio_lookup",  # Twilio Lookup line type
    "batchdata_skip_trace",     # BatchData skip trace (legacy)
    "middle_tn_dial_probe",     # Twilio
    "boat_owner_skiptrace",     # Enformion, marina-lien boat owners
    "decision_engine",         # OpenAI lead grading
    "realestateapi_property",   # RealEstateAPI property record (recorded loans, value)
})


def paid_data_enabled() -> bool:
    return os.environ.get("FALCO_PAID_DATA_ENABLED", "").strip() == "1"


def released_bots() -> frozenset:
    """Paid bots the runner may start. Nothing with the switch off. With it
    on, FALCO_PAID_BOTS (comma-separated names) narrows the release to those
    bots, so one provider can be turned on without waking every skip trace
    and phone lookup behind the same switch. Unset or blank means all of
    them, as before. A name that is not a paid bot releases nothing."""
    if not paid_data_enabled():
        return frozenset()
    named = _named()
    return PAID_BOTS & named if named else PAID_BOTS


def _named() -> set:
    return {n.strip() for n in os.environ.get("FALCO_PAID_BOTS", "").split(",") if n.strip()}


def paid_use_released(*names: str) -> bool:
    """For paid calls made outside a paid bot (the promoter's Twilio phone
    check): on with the switch, unless FALCO_PAID_BOTS names a narrower
    release that includes none of these names."""
    if not paid_data_enabled():
        return False
    named = _named()
    return not named or bool(named & set(names))


class PaidLookupBlocked(RuntimeError):
    """A lookup was refused before any provider request or failure caching."""


def require_paid_data(client=None):
    """Check both spend switches for non-contact APIs; never grants trace clearance."""
    if not paid_data_enabled():
        raise PaidLookupBlocked("paid_data_disabled")
    try:
        if client is None:
            from ._base import _supabase
            client = _supabase()
        rows = (client.table("automation_controls").select("enabled")
                .eq("name", "paid_data").execute().data)
    except Exception:
        raise PaidLookupBlocked("paid_control_unavailable") from None
    if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict) or rows[0].get("enabled") is not True:
        raise PaidLookupBlocked("paid_data_disabled")
    if not paid_data_enabled():
        raise PaidLookupBlocked("paid_data_disabled")


def qualified_trace_input(client, row):
    """Read the DB's final spend decision immediately before each request.

    The service-only RPC owns pretrace/context/hold checks and the DB switch.
    Its generation binds the verdict to a fresh staging identity read. Candidate
    selectors and cached Python verdicts never authorize spending.
    """
    if not paid_data_enabled():
        raise PaidLookupBlocked("paid_data_disabled")
    if not isinstance(row, dict) or client is None:
        raise PaidLookupBlocked("qualification_context_missing")
    if row.get("__table__") not in {"homeowner_requests", "homeowner_requests_staging"} or not row.get("id"):
        raise PaidLookupBlocked("qualification_context_missing")
    slug = row.get("pipeline_lead_key")
    if not isinstance(slug, str) or not slug.strip():
        raise PaidLookupBlocked("staging_identity_missing")
    if row.get("phone") or row.get("email"):
        raise PaidLookupBlocked("existing_contact")
    try:
        rows = (client.table("homeowner_requests_staging")
                .select("id,pipeline_lead_key,pretrace_generation,owner_name_records,full_name,"
                        "property_address,phone,email,_marina_address:raw_payload->vessel->>marina_address")
                .eq("pipeline_lead_key", slug).in_("staging_status", ["pending", "verified", "promoted"])
                .limit(2).execute().data)
    except Exception:
        raise PaidLookupBlocked("qualification_unavailable") from None
    if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict):
        raise PaidLookupBlocked("staging_identity_missing_or_ambiguous")
    inputs = rows[0]
    staging_id, generation = inputs.get("id"), inputs.get("pretrace_generation")
    if (not isinstance(staging_id, str) or not staging_id or inputs.get("pipeline_lead_key") != slug
            or type(generation) is not int or generation < 0):
        raise PaidLookupBlocked("qualification_response_invalid")
    if row.get("__table__") == "homeowner_requests_staging" and row.get("id") != staging_id:
        raise PaidLookupBlocked("staging_identity_changed")
    if not any(isinstance(inputs.get(k), str) and inputs[k].strip() for k in ("owner_name_records", "full_name")):
        raise PaidLookupBlocked("qualified_owner_missing")
    # A changed identity needs a new candidate read, including its write target.
    # Do not spend against a fresh verdict and then write to an older identity.
    for key in ("owner_name_records", "full_name", "property_address"):
        if key not in inputs or key not in row or row[key] != inputs[key]:
            raise PaidLookupBlocked("provider_input_changed")
        if inputs[key] is not None and not isinstance(inputs[key], str):
            raise PaidLookupBlocked("qualification_response_invalid")
    if row.get("_marina_address") is not None and row["_marina_address"] != inputs.get("_marina_address"):
        raise PaidLookupBlocked("provider_input_changed")
    if inputs.get("phone") or inputs.get("email"):
        raise PaidLookupBlocked("existing_contact")
    # Last database operation before the provider request. A concurrent change
    # between the read and RPC must not authorize the older provider inputs.
    try:
        result = client.rpc("paid_trace_eligibility", {"p_slug": slug}).execute().data
    except Exception:
        raise PaidLookupBlocked("qualification_unavailable") from None
    if not isinstance(result, dict) or result.get("ok") is not True:
        raise PaidLookupBlocked("qualification_denied")
    if (result.get("staging_id") != staging_id or type(result.get("generation")) is not int
            or result["generation"] != generation):
        raise PaidLookupBlocked("staging_identity_changed")
    # The process switch can be revoked while the database request is in flight.
    if not paid_data_enabled():
        raise PaidLookupBlocked("paid_data_disabled")
    return inputs


def paid_run(run):
    """Enforce the spend switch even when a bot is invoked outside the runner."""
    @wraps(run)
    def guarded(self, *args, **kwargs):
        # Funding data lookups never authorizes the retired bulk dial probe.
        # Re-enabling calls requires a separate reviewed outreach implementation.
        if self.name == "middle_tn_dial_probe":
            return {"name": self.name, "status": "parked_outreach", "staged": 0,
                    "duplicates": 0, "fetched": 0}
        if not paid_data_enabled():
            return {"name": self.name, "status": "parked_paid_data", "staged": 0,
                    "duplicates": 0, "fetched": 0}
        return run(self, *args, **kwargs)
    return guarded
