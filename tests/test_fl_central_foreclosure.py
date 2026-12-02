"""Offline regression coverage using the clerk's Dec 2, 2026 report layouts."""
import json
import os
import unittest
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from PIL import Image
from src.bots import _fl_central_foreclosure as parser

FIXTURES = Path(__file__).parent / "fixtures" / "fl_central"
TODAY = date(2026, 12, 2)


class CentralForeclosureTests(unittest.TestCase):
    def pages(self, filename):
        return json.loads((FIXTURES / filename).read_text(encoding="utf8"))

    def filings(self, pages=None):
        with patch.object(parser, "_pdf_text_pages", return_value=pages or self.pages("hernando_filings_oct2026_ocr.json")):
            return parser.parse_hernando_filings(b"%PDF", TODAY, source_url="https://example.test/report.pdf")

    def test_actual_filings_reconcile_total_and_exclude_general_property_actions(self):
        rows = self.filings()
        self.assertEqual(len(rows), 54)
        self.assertEqual({r["report_case_count"] for r in rows}, {57})
        self.assertEqual({r["excluded_case_type_count"] for r in rows}, {3})
        self.assertEqual(sum(r["case_status"] == "CLOSED" for r in rows), 2)
        self.assertEqual(rows[0]["case_number"], "26001179CAAXMX")
        self.assertEqual(rows[0]["owners"], ["LEWIS SHAVER"])
        self.assertEqual(rows[0]["property_address"], "6663 SEAWAY DRIVE BROOKSVILLE FL 34604")
        self.assertEqual(rows[0]["status"], "unknown")
        self.assertEqual(rows[-1]["source_page"], 8)
        self.assertTrue(all(r["ocr_review_required"] for r in rows))
        self.assertTrue(all(r["source_url"] == "https://example.test/report.pdf" for r in rows))
        self.assertFalse(any(r["lis_pendens_instrument_verified"] for r in rows))
        self.assertFalse(any(r["subject_property_verified"] for r in rows))

    def test_whitespace_only_identifier_normalization(self):
        rows = self.filings()
        row = next(r for r in rows if r["case_number"] == "26001281CAAXMX")
        self.assertEqual(row["owners"], ["Laurie Horne"])
        self.assertEqual(row["filed"], "2026-10-27")

    def test_missing_case_never_inherits_orphan_property(self):
        pages = self.pages("hernando_filings_oct2026_ocr.json")
        pages[2][0] = pages[2][0].replace("26001230CAAXMX", "26OO1230CAAXMX")
        with self.assertRaisesRegex(parser.SourceLayoutError, "Orphan"):
            self.filings(pages)

    def test_month_and_printed_total_are_enforced(self):
        pages = self.pages("hernando_filings_oct2026_ocr.json")
        pages[0][0] = pages[0][0].replace("10/01/2026 NON-HOMESTEAD", "09/01/2026 NON-HOMESTEAD", 1)
        with self.assertRaisesRegex(parser.SourceLayoutError, "outside report month"):
            self.filings(pages)
        pages = self.pages("hernando_filings_oct2026_ocr.json")
        pages[-1][0] = pages[-1][0].replace("Total Cases Filed: 57", "Total Cases Filed: 58")
        with self.assertRaisesRegex(parser.SourceLayoutError, "printed total"):
            self.filings(pages)

    def test_actual_sale_pages_preserve_historical_records_and_caption(self):
        with patch.object(parser, "_pdf_text_pages", return_value=self.pages("hernando_sales_dec03_2026_ocr.json")):
            rows = parser.parse_hernando_sales(b"%PDF", date(2027, 1, 1))
        self.assertEqual(len(rows), 12)
        self.assertEqual(rows[0]["judgment_amount"], 320168.02)
        self.assertEqual(rows[-1]["owners"], ["TONYA WALSTON"])
        self.assertEqual(rows[-1]["source_page"], 2)
        self.assertEqual(rows[-1]["sale_date"], "2026-12-03")
        self.assertEqual(rows[0]["kind"], "foreclosure_sale")

    def test_sumter_real_cards_and_cancellations(self):
        rows = parser.parse_sumter((FIXTURES / "sumter_sales.html").read_bytes(), TODAY)
        self.assertEqual(len(rows), 43)
        self.assertEqual(len({r["case_number"] for r in rows}), 38)
        self.assertEqual(sum(r["status"] == "cancelled" for r in rows), 7)
        self.assertEqual(sum(r["status"] == "scheduled" and r["sale_date"] >= TODAY.isoformat() for r in rows), 8)
        self.assertEqual(rows[0]["judgment_amount"], 92889.11)
        self.assertEqual(rows[0]["property_address"], "42 ROBIN RD, WILDWOOD, FL 34785")
        self.assertTrue(any(r["plaintiff"].startswith("VILLAGE CAPITAL") for r in rows))

    def test_sumter_layout_drift_fails_closed(self):
        html = (FIXTURES / "sumter_sales.html").read_text(encoding="utf8")
        with self.assertRaises(parser.SourceLayoutError):
            parser.parse_sumter(html.replace("Judgement Amount", "Loan amount"), TODAY)
        with self.assertRaises(parser.SourceLayoutError):
            parser.parse_sumter("<main>Access denied</main>", TODAY)

    def test_osceola_real_tables_no_address_inference(self):
        rows = parser.parse_osceola((FIXTURES / "osceola_sales.pdf").read_bytes(), TODAY)
        self.assertEqual(len(rows), 156)
        self.assertEqual(rows[0]["case_number"], "2025 CA 002982 MF")
        self.assertEqual(rows[0]["owners"], ["BENABE, ALEXIS JAIME TORRENS"])
        self.assertTrue(any(r["plaintiff"].startswith("VACATION VILLAS") for r in rows))
        self.assertTrue(any(" CC " in r["case_number"] for r in rows))
        self.assertTrue(all(r["property_address"] is None and r["parcel_id"] is None for r in rows))
        self.assertTrue(all(r["judgment_amount"] is None for r in rows))
        with self.assertRaises(parser.SourceLayoutError):
            parser.parse_osceola(b"<html>Denied</html>", TODAY)

    def test_discovery_exact_links_date_window_and_host_allowlist(self):
        html = (FIXTURES / "hernando_reports.html").read_bytes()
        filings = parser.discover_hernando_reports(html, TODAY)
        sales = parser.discover_hernando_reports(html, TODAY, "sales")
        self.assertEqual(len(filings), 2)
        self.assertIn("October", filings[0])
        self.assertIn("September", filings[1])
        self.assertEqual(len(sales), 9)
        self.assertIn("December%2003", sales[0])
        self.assertTrue(all(url.encode() in html for url in filings + sales))
        with self.assertRaises(parser.SourceLayoutError):
            parser.discover_hernando_reports('<a href="https://evil.test/Foreclosures%20Filed%20By%20Month/2026/October%202026.pdf">report</a>', TODAY)

    def test_ocr_is_local_bounded_and_missing_runtime_is_explicit(self):
        page = Mock()
        page.to_image.return_value.original = Image.new("RGB", (10, 10), "white")
        with patch.dict(os.environ, {"FALCO_TESSERACT_CMD": "local-tesseract"}), patch.object(parser.subprocess, "run", return_value=SimpleNamespace(returncode=0, stdout=b"Foreclosure case report " * 5, stderr=b"")) as run:
            parser._ocr_page(page, psm=3)
        args, kwargs = run.call_args
        self.assertEqual(args[0], ["local-tesseract", "stdin", "stdout", "-l", "eng", "--psm", "3"])
        self.assertEqual(kwargs["timeout"], 55)
        self.assertTrue(kwargs["input"].startswith(b"\x89PNG"))
        page.to_image.assert_called_once_with(resolution=300)
        with patch.dict(os.environ, {}, clear=True), patch.object(parser.shutil, "which", return_value=None), patch.object(parser.Path, "is_file", return_value=False):
            with self.assertRaisesRegex(RuntimeError, "local tesseract"):
                parser._ocr_page(page)

    def test_unknown_defendants_are_not_named_owners(self):
        self.assertEqual(parser._parties("BANK vs. THE UNKNOWN HEIRS OF JANE DOE")[1], [])
        self.assertEqual(parser._parties("VILLA SOL ASSOCIATION vs. SMITH, JOHN; et al")[1], ["SMITH, JOHN"])

    def test_sale_cancellation_and_unexpected_heading(self):
        text = self.pages("hernando_sales_dec03_2026_ocr.json")[1][0]
        text = text.replace("LOT 16, BLOCK 519", "CANCELLED LOT 16, BLOCK 519")
        rows = parser.parse_hernando_sales_text(text, TODAY)
        self.assertEqual(rows[0]["status"], "cancelled")
        self.assertEqual(rows[0]["owners"], ["Hope Shepard"])
        with self.assertRaises(parser.SourceLayoutError):
            parser.parse_hernando_sales_text("Access denied", TODAY)
        with self.assertRaises(parser.SourceLayoutError):
            parser.parse_hernando_filings_text("Access denied", TODAY)

    def test_published_zero_sale_templates(self):
        # Dec 8, 10, 24 and 31 reports print this empty table and zero total.
        for day in (8, 10, 24, 31):
            text = (f"CIRCUIT CIVIL FORECLOSURE SALE LISTING\nSALE DATE: 12/{day:02}/2026\n"
                    "Case Number Amt of Final Address\nJudgment\nTotal Cases: 0\nPage 1 of 1\n")
            with self.subTest(day=day), patch.object(parser, "_pdf_text_pages", return_value=[(text, 1, 'ocr')]):
                self.assertEqual(parser.parse_hernando_sales(b'%PDF', TODAY), [])
            for broken in (text.replace('Judgment\n', 'Judgment\n26OO0001CA missing row\n'),
                           text.replace('Cases: 0', 'Cases: 1'),
                           text.replace('Page 1 of 1', 'Page 1 of 2'),
                           text.replace('12/', '13/')):
                with self.subTest(broken=broken), self.assertRaises(parser.SourceLayoutError):
                    parser.parse_hernando_sales_text(broken, TODAY)

    def test_sale_orphan_identifier_cannot_inherit_property(self):
        text = self.pages('hernando_sales_dec03_2026_ocr.json')[1][0]
        with self.assertRaisesRegex(parser.SourceLayoutError, 'Orphan sale'):
            parser.parse_hernando_sales_text(text.replace('26000709CA', '26OO0709CA'), TODAY)

    def test_sale_printed_total_required(self):
        pages = self.pages('hernando_sales_dec03_2026_ocr.json')
        pages[-1][0] = pages[-1][0].replace('Total Cases: 12', '')
        with patch.object(parser, '_pdf_text_pages', return_value=pages), self.assertRaisesRegex(parser.SourceLayoutError, 'Missing printed'):
            parser.parse_hernando_sales(b'%PDF', TODAY)

    def test_latest_month_only_is_explicit(self):
        html = (FIXTURES / 'hernando_reports.html').read_bytes()
        urls = parser.discover_hernando_reports(html, TODAY, filings_limit=1)
        self.assertEqual(len(urls), 1)
        self.assertIn('October', urls[0])
        for bad in (0, 3, True, '1'):
            with self.subTest(limit=bad), self.assertRaises(ValueError):
                parser.discover_hernando_reports(html, TODAY, filings_limit=bad)


if __name__ == "__main__":
    unittest.main()
