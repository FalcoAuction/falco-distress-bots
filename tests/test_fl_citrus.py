"""Observed public export layout with synthetic names, no network or PII."""
import csv
import io
import os
import zipfile
from unittest.mock import patch

import pytest

from src.bots._fl_citrus import case_type, parse_cases, read_export
from src.bots._fl_expansion import review_case
from src.bots._base import LeadPayload
from src.bots.fl_citrus_clerk_bot import FlCitrusClerkBot, run
from src.bots.fl_roll_enricher_bot import FlRollEnricherBot


def record(kind="HOMESTEAD FC >250,000", status="OPEN", cn="092026CA123"):
    return {"UniformCaseNumber": cn, "CaseType": kind, "FileDate": " 2026-11-30 00:00:00", "CaseStatus": status}


def party(role="Defendant", cn="092026CA123"):
    return {"UniformCaseNumber": cn, "Description": role, "FirstName": "Ada", "MiddleName": "Q",
            "LastName": "Sample", "ActiveAddress": "100 MAIL ST, TAMPA FL 33602", "DOB": "private", "DLNo": "private"}


def archive(cases, parties):
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as z:
        for name, rows in (("export_Case.csv", cases), ("export_Party.csv", parties)):
            text = io.StringIO()
            writer = csv.DictWriter(text, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
            z.writestr(name, text.getvalue())
    return out.getvalue()


@pytest.mark.parametrize("kind,occupancy", [("COMML MTG FORECL >250,000", "commercial"),
    ("NON-HOMESTEAD FC >50 <249", "nonhomestead"), ("HOMESTEAD FC>50 <249", "homestead")])
def test_mortgage_classes(kind, occupancy):
    parsed = read_export(archive([record(kind)], [party()]))[0]
    assert parsed["occupancy"] == occupancy
    assert parsed["filed"] == "2026-11-30"
    assert "DOB" not in str(parsed) and "private" not in str(parsed)


@pytest.mark.parametrize("kind", ["FORMAL", "ANCILLARY", "SUMMARY 1,000.01 OR MORE"])
def test_probate_and_personal_rep(kind):
    parsed = parse_cases([record(kind)], [party("Decedent"), party("Personal Rep")])[0]
    assert parsed["kind"] == "probate"
    assert parsed["petitioner"] == "Ada Q Sample"


@pytest.mark.parametrize("kind", ["REAL PROPERTY <50000", "REAL PROPERTY >250000", "EVICTION RESIDENTIAL",
    "TRUSTS", "SUMMARY LESS THAN $1,000.00", "DISPOSITION W/O ADMINISTRATION", "CONTRACT AND INDEBTEDNESS"])
def test_unrelated_categories_excluded(kind):
    assert case_type(kind) is None
    assert parse_cases([record(kind)], [party()]) == []


def test_closed_missing_decedent_and_unrelated_parties_excluded():
    assert parse_cases([record(status="CLOSED")], [party()]) == []
    assert parse_cases([record("FORMAL")], [party("Petitioner")]) == []
    assert parse_cases([record()], [party(cn="other-case")]) == []


def test_duplicates_dates_and_schema():
    assert len(parse_cases([record(), record()], [party()])) == 1
    row = record(); row["FileDate"] = "not a date"
    with pytest.raises(ValueError):
        parse_cases([row], [party()])
    with pytest.raises(ValueError, match="schema"):
        read_export(archive([{"BadColumn": "changed"}], [party()]))
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w") as z:
        z.writestr("../export_Case.csv", "bad")
    with pytest.raises(ValueError, match="exactly"):
        read_export(output.getvalue())


def test_default_off_does_not_construct_client_or_fetch():
    with patch.dict(os.environ, {"FALCO_FL_EXPANSION_ENABLED": "0"}), patch.object(FlCitrusClerkBot, "__init__", side_effect=AssertionError):
        assert run()["status"] == "skipped_disabled"


def test_robot_denial_stops_before_export():
    from types import SimpleNamespace
    bot = FlCitrusClerkBot()
    with patch.dict(os.environ, {"FALCO_FL_EXPANSION_ENABLED": "1"}), patch.object(bot, "fetch", return_value=SimpleNamespace(status_code=200, text="User-agent: *\nDisallow: /")) as fetch:
        with pytest.raises(RuntimeError, match="disallows"):
            bot.scrape()
        assert fetch.call_count == 1


@pytest.mark.parametrize("rule", ["Disallow: /BulkDataExport/*", "Disallow: /BulkDataExport/$"])
def test_unsupported_robots_patterns_fail_closed(rule):
    from types import SimpleNamespace
    bot = FlCitrusClerkBot()
    with patch.dict(os.environ, {"FALCO_FL_EXPANSION_ENABLED": "1"}), patch.object(bot, "fetch", return_value=SimpleNamespace(status_code=200, text="User-agent: *\n" + rule)) as fetch:
        with pytest.raises(RuntimeError, match="manual access review"):
            bot.scrape()
        assert fetch.call_count == 1


def test_review_never_promotes_party_address_and_preserves_case_identity():
    case = parse_cases([record()], [party()])[0]
    case["citrus_case_type"] = "HOMESTEAD FC >250,000"
    bot = FlCitrusClerkBot()
    lead = bot._lead(case)
    assert lead.property_address is None and lead.property_value is None
    assert lead.raw_payload["pilot_review"]["route"] == "research_hold"
    from src.bots._pilot_review import rekey
    assert rekey(lead.raw_payload["pilot_review"])["owner_group_key"].startswith("fl|")
    assert lead.raw_payload["pilot_review"]["availability"]["verify_next"]
    assert lead.pipeline_lead_key == bot._lead(case).pipeline_lead_key
    assert FlRollEnricherBot()._enrich(None, {"_court_subject_unverified": True}) == {}


def test_existing_counties_use_review_only_when_enabled():
    from src.bots.fl_hillsborough_clerk_bot import FlHillsboroughClerkBot
    from src.bots.fl_pinellas_clerk_bot import FlPinellasClerkBot
    case = parse_cases([record()], [party()])[0]
    for cls in (FlHillsboroughClerkBot, FlPinellasClerkBot):
        with patch.dict(os.environ, {"FALCO_FL_EXPANSION_ENABLED": "0"}):
            before = cls()._lead(case, "https://example.org/filings.csv")
            assert before.property_address
        with patch.dict(os.environ, {"FALCO_FL_EXPANSION_ENABLED": "1"}), patch(cls.__module__ + ".cached_roll", return_value=None):
            after = cls()._lead(case, "https://example.org/filings.csv")
            assert after.pipeline_lead_key == before.pipeline_lead_key
            assert after.property_address is None
            assert after.raw_payload["pilot_review"]["route"] == "research_hold"


def test_staging_identity_cap_fails_closed_without_inserts():
    from unittest.mock import MagicMock
    from src.bots import _base
    table = MagicMock()
    query = table.select.return_value
    query.eq.return_value = query.in_.return_value = query.limit.return_value = query
    query.execute.return_value.data = [{"id": "duplicate"}] * 5000
    client = MagicMock(); client.table.return_value = table
    lead = LeadPayload(bot_source="fl_citrus_clerk", pipeline_lead_key="case-key")
    with patch.object(_base, "_supabase", return_value=client):
        assert FlCitrusClerkBot()._write_staging([lead]) == (0, 0)
    table.insert.assert_not_called()
    query.limit.assert_called_with(5000)
