import io
import json
import os
import sqlite3
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import tempfile
import unittest

from src.bots._fl_miami_tax import parse_column, parse_pdf
from src.bots._fl_roll import FlRoll, SCHEMA
from src.bots.fl_miami_tax_bot import BATCH_SIZE, FlMiamiTaxBot, run


def row(ad="000000001", owner="SAMPLE HOLDINGS LLC", year="", amount="6,402.81"):
    return f"{ad}{year} 01 01020301010 {owner} ..............${amount}"


class FlMiamiTaxTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.tmp_path = Path(directory.name)

    def test_current_and_back_years_with_leading_zero_folios(self):
        r = parse_column("CITY OF MIAMI\n" + row() + "\n" + row("000000002", year="2020"), page=2, column=1)
        self.assertEqual([x['tax_year'] for x in r], [2025, 2020])
        self.assertEqual(r[0]['parcel_id'], '0101020301010')
        self.assertEqual(r[0]['advertised_amount'], 6402.81)
        self.assertEqual(r[0]['listed_owner'], 'SAMPLE HOLDINGS LLC')


    def test_numeric_owner_and_comma_amount(self):
        r = parse_column(row(owner="2201 EXAMPLE FEE LLC", amount="1,234,567.89"), page=88, column=2)[0]
        self.assertEqual(r['listed_owner'], '2201 EXAMPLE FEE LLC')
        self.assertEqual(r['advertised_amount'], 1234567.89)


    def test_amount_wrap_and_owner_suffix_are_preserved(self):
        text = "000000001 01 01020301010 SAMPLE OWNER ............... T R S\n$9275.87"
        r = parse_column(text, page=20, column=2)[0]
        self.assertEqual(r['listed_owner'], 'SAMPLE OWNER T R S')
        self.assertEqual(r['advertised_amount'], 9275.87)


    def test_ownerless_tax_record_not_invented_and_split_folio_rejoined(self):
        r = parse_column("000000001 02 32260131520 $2162.28", page=22, column=1)[0]
        self.assertIsNone(r['listed_owner'])
        r = parse_column("0000000022024 22 203200400 61SAMPLE RAILWAY INC ...... $2080.79", page=87, column=2)[0]
        self.assertEqual(r['parcel_id'], '2220320040061')
        self.assertEqual(r['listed_owner'], 'SAMPLE RAILWAY INC')


    def test_improvement_lien_section_is_not_a_real_property_tax_row(self):
        r = parse_column("000000001 IL 0232320060445-R040S269 SAMPLE LLC .... $1077.79", page=87, column=2)[0]
        self.assertEqual(r['record_type'], 'improvement_lien')
        self.assertTrue("parcel_id" not in r)


    def test_schema_drift_rejected(self):
        for text in ["000000001 01 0102030101 TRUNCATED OWNER ...$12.00", row(year="2026"), row(amount="unknown")]:
            with self.subTest(text=text), self.assertRaises(ValueError):
                parse_column(text, page=3, column=2)


    def test_pdf_column_crops_do_not_merge_parallel_rows(self):
        from reportlab.pdfgen import canvas
        data = io.BytesIO()
        c = canvas.Canvas(data, pagesize=(900, 1584))
        c.drawString(36, 1500, "MAY 13, 20 & 27, 2026")
        c.drawString(36, 1480, "2025 Tax Certificate Sale")
        c.showPage()
        c.setFont("Helvetica", 6)
        for n, x in enumerate((36, 316, 596), 1):
            # Unique folios and owners on the same y-coordinate in three columns.
            text = row(f"{n:09}", owner=f"SYNTHETIC OWNER {n}").replace("01020301010", f"0102030101{n}")
            c.drawString(x, 1450, text)
        c.showPage(); c.save()
        records = parse_pdf(data.getvalue(), expected_last_ad=3)
        self.assertEqual(len(records), 3)
        self.assertEqual({r['column'] for r in records}, {1, 2, 3})
        self.assertEqual({r['listed_owner'] for r in records}, {'SYNTHETIC OWNER 1', 'SYNTHETIC OWNER 2', 'SYNTHETIC OWNER 3'})


    def test_default_off_never_constructs_bot(self):
        with patch.dict(os.environ, {"FALCO_FL_EXPANSION_ENABLED": "0"}), patch.object(FlMiamiTaxBot, "__init__", side_effect=AssertionError):
            self.assertEqual(run()['status'], 'skipped_disabled')


    def test_robots_denial_stops_before_pdf(self):
        bot = FlMiamiTaxBot()
        with patch.object(bot, "fetch", return_value=SimpleNamespace(status_code=200, text="User-agent: *\nDisallow: /")) as fetch:
            with self.assertRaisesRegex(RuntimeError, "disallows"):
                bot._rows()
            self.assertEqual(fetch.call_count, 1)


    def test_unparseable_robots_policy_requires_manual_review(self):
        for policy in ["User-agent: *\nDisallow: /resources/*", "<html>Access challenge</html>"]:
            with self.subTest(policy=policy):
                bot = FlMiamiTaxBot()
                with patch.object(bot, "fetch", return_value=SimpleNamespace(status_code=200, text=policy)) as fetch:
                    with self.assertRaisesRegex(RuntimeError, "review required"):
                        bot._rows()
                    self.assertEqual(fetch.call_count, 1)


    def test_historical_tax_is_held_even_with_exact_parcel_value(self):
        db = sqlite3.connect(":memory:"); db.executescript(SCHEMA)
        self.addCleanup(db.close)
        db.execute("INSERT INTO parcel(co_no,parcel_id,own_name,jv,situs,situs_city,situs_zip,dor_uc) VALUES (23, '0101020301010', 'CURRENT ROLL OWNER LLC', 300000, '10 EXAMPLE ST', 'MIAMI', '33101', '011')")
        db.execute("INSERT INTO source VALUES ('NAL', 23, 'Dade 23 Final NAL 2026.zip', '2026-10-01')")
        lead = FlMiamiTaxBot()._lead(parse_column(row(), page=2, column=1)[0], FlRoll(db))
        self.assertTrue(lead.property_value == 300000 and lead.property_address.startswith("10 EXAMPLE ST"))
        self.assertTrue(lead.mortgage_balance is None and lead.trustee_sale_date is None)
        self.assertEqual(lead.distress_type, 'NOTICE_RESEARCH')
        self.assertEqual(lead.raw_payload['pilot_review']['route'], 'research_hold')
        self.assertEqual(lead.raw_payload['pilot_review']['event']['status'], 'unknown')
        self.assertTrue(lead.raw_payload["pilot_review"]["owner_group_key"].startswith("fl|"))
        self.assertEqual(lead.raw_payload['listed_owner'], 'SAMPLE HOLDINGS LLC')
        self.assertEqual(lead.owner_name_records, 'CURRENT ROLL OWNER LLC')
        self.assertTrue(lead.raw_payload["historical_notice"] is True)


    def test_no_parcel_means_no_invented_situs_and_year_changes_key(self):
        bot = FlMiamiTaxBot()
        a = bot._lead(parse_column(row(), page=2, column=1)[0])
        b = bot._lead(parse_column(row(year="2024"), page=2, column=1)[0])
        self.assertTrue(a.property_address is None and a.property_value is None)
        self.assertNotEqual(a.pipeline_lead_key, b.pipeline_lead_key)


    def test_cursor_advances_only_after_successful_complete_batch(self):
        bot = FlMiamiTaxBot(); bot.cursor_path = self.tmp_path / "cursor.json"
        bot._pending_cursor = {"sha256": "digest", "offset": BATCH_SIZE}
        from src.bots._base import BotBase
        with patch.object(BotBase, "run", return_value={"fetched": BATCH_SIZE, "staged": 0, "duplicates": 0, "status": "ok"}):
            bot.run()
            self.assertTrue(not bot.cursor_path.exists())
        with patch.object(BotBase, "run", return_value={"fetched": BATCH_SIZE, "staged": 100, "duplicates": BATCH_SIZE - 100, "status": "ok"}):
            bot.run()
            self.assertEqual(json.loads(bot.cursor_path.read_text())['offset'], BATCH_SIZE)


    def test_rotating_batches_and_source_revision_reset(self):
        bot = FlMiamiTaxBot(); bot.cursor_path = self.tmp_path / "cursor.json"
        records = [{"row": i} for i in range(BATCH_SIZE + 2)]
        bot.cursor_path.write_text(json.dumps({"sha256": "digest", "offset": BATCH_SIZE}))
        with patch.dict(os.environ, {"FALCO_FL_EXPANSION_ENABLED": "1", "FALCO_FL_TAX_ENABLED": "1"}), patch.object(bot, "_rows", return_value=(records, "digest")), patch.object(bot, "_lead", side_effect=lambda r, _: r), patch("src.bots.fl_miami_tax_bot.cached_roll", return_value=None):
            self.assertEqual(len(bot.scrape()), 2)
            self.assertEqual(bot._pending_cursor['offset'], 0)
        with patch.dict(os.environ, {"FALCO_FL_EXPANSION_ENABLED": "1", "FALCO_FL_TAX_ENABLED": "1"}), patch.object(bot, "_rows", return_value=(records, "new-digest")), patch.object(bot, "_lead", side_effect=lambda r, _: r), patch("src.bots.fl_miami_tax_bot.cached_roll", return_value=None):
            self.assertEqual(len(bot.scrape()), BATCH_SIZE)
            self.assertEqual(bot._pending_cursor['offset'], BATCH_SIZE)


if __name__ == "__main__":
    unittest.main()
