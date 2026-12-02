"""Synthetic PDF fixtures exercise Bay's paired-page table join."""
import io
import unittest
from datetime import date

from reportlab.pdfgen import canvas

from src.bots._fl_bay_sales import _parse_pairs, parse_bay

TODAY = date(2026, 12, 2)
STAMP = "2026-12-02T02:00:04"
HEADERS = ["Case Number", "Sale Date", "Jgmt Amt"]


def snapshots(case="25000902CA", sale="12-04-2026", defendant="EXAMPLE, ALICE"):
    return [
        {"rows": [HEADERS, [case, sale, "$219,688.01"]],
         "bounds": [(72, 280, 485, 365), (72, 365, 485, 450)],
         "timestamp": STAMP, "text": case},
        {"rows": [["Case Style"], ["EXAMPLE BANK\n-\nvs -\n" + defendant]],
         "bounds": [(72, 280, 217, 365), (72, 365, 217, 450)],
         "timestamp": STAMP, "text": defendant},
    ]


def fixture_pdf():
    out = io.BytesIO()
    pdf = canvas.Canvas(out, pagesize=(612, 792))
    for style_page in (False, True):
        pdf.setFont("Helvetica", 10)
        pdf.drawString(72, 750, "CIRCUIT CIVIL FORECLOSURE SALES")
        pdf.drawString(72, 730, "BAY COUNTY CLERK OF CIRCUIT COURTS")
        pdf.drawString(72, 710, "COURTHOUSE (300 E 4TH STREET, PANAMA CITY, FLORIDA)")
        pdf.drawString(72, 690, "SALES MAY BE CANCELED UP TO THE MINUTE OF THE SALE.")
        columns = [72, 230] if style_page else [72, 300, 400, 500]
        for x in columns:
            pdf.line(x, 342, x, 512)
        for y in (342, 427, 512):
            pdf.line(columns[0], y, columns[-1], y)
        if style_page:
            pdf.drawString(76, 490, "Case Style")
            pdf.drawString(76, 402, "EXAMPLE BANK")
            pdf.drawString(76, 385, "- vs -")
            pdf.drawString(76, 368, "EXAMPLE, ALICE")
        else:
            for x, text in zip(columns, HEADERS):
                pdf.drawString(x + 4, 490, text)
            for x, text in zip(columns, ["25000902CA", "12-04-2026", "$219,688.01"]):
                pdf.drawString(x + 4, 402, text)
        pdf.drawString(72, 40, "12/2/2026 2:00:04 AM")
        pdf.showPage()
    pdf.save()
    return out.getvalue()


class BaySaleTests(unittest.TestCase):
    def test_real_pdf_extraction_excludes_courthouse_and_header_warning(self):
        content = fixture_pdf()
        row = parse_bay(content, TODAY)[0]
        self.assertEqual(row['case_number'], '25000902CA')
        self.assertEqual(row['owners'], ['EXAMPLE, ALICE'])
        self.assertEqual(row['plaintiff'], 'EXAMPLE BANK')
        self.assertEqual(row['status'], 'scheduled')
        self.assertEqual(row['judgment_amount'], 219688.01)
        self.assertIsNone(row['property_address'])
        self.assertIsNone(row['parcel_id'])
        self.assertEqual(row['source_report_date'], '2026-12-02')
        self.assertEqual(row['source_pages'], [1, 2])
        self.assertEqual(row['source_bytes'], len(content))
        self.assertEqual(len(row['source_sha256']), 64)
        self.assertFalse(row['subject_property_verified'])

    def test_unknown_heirs_are_not_known_owners(self):
        row = _parse_pairs(snapshots(defendant='UNKNOWN HEIRS OF EXAMPLE, ALICE'))[0]
        self.assertEqual(row['owners'], [])
        self.assertIn('UNKNOWN HEIRS', row['parties_raw'])

    def test_past_and_cancelled_preserved(self):
        rows = _parse_pairs(snapshots(case='25000902CA\nSALE CANCELLED', sale='01-04-2026'))
        self.assertEqual(rows[0]['sale_date'], '2026-01-04')
        self.assertEqual(rows[0]['status'], 'cancelled')
        rows = _parse_pairs(snapshots(sale='12-04-2026 CANCELED'))
        self.assertEqual(rows[0]['status'], 'cancelled')

    def test_only_labelled_row_collateral_extracted(self):
        row = _parse_pairs(snapshots(case='25000902CA\nAddress: 1 EXAMPLE ST\nParcel ID: 1234'))[0]
        self.assertEqual(row['property_address'], '1 EXAMPLE ST')
        self.assertEqual(row['parcel_id'], '1234')

    def test_duplicate_cancellation_wins(self):
        rows = _parse_pairs(snapshots() + snapshots(case='25000902CA\nCANCELLED'))
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['status'], 'cancelled')

    def test_row_count_or_coordinate_mismatch_rejected(self):
        for kind in ('count', 'top', 'bottom'):
            pages = snapshots()
            if kind == 'count':
                pages[1]['rows'].pop()
            else:
                box = list(pages[1]['bounds'][1])
                box[1 if kind == 'top' else 3] += 10
                pages[1]['bounds'][1] = tuple(box)
            with self.subTest(kind=kind), self.assertRaises(ValueError):
                _parse_pairs(pages)

    def test_unpaired_pages_and_different_timestamps_rejected(self):
        with self.assertRaises(ValueError):
            _parse_pairs(snapshots()[:1])
        pages = snapshots()
        pages[1]['timestamp'] = '2026-12-01T02:00:04'
        with self.assertRaises(ValueError):
            _parse_pairs(pages)

    def test_unmatched_case_outside_table_rejected(self):
        pages = snapshots()
        pages[0]['text'] += ' 26000001CA'
        with self.assertRaises(ValueError):
            _parse_pairs(pages)

    def test_malformed_fields_and_annotations_rejected(self):
        for field, value in ((0, 'invalid'), (0, '25000902CA\nNEW UNKNOWN NOTE'),
                             (1, '02-30-2026'), (2, '$1,2.00')):
            pages = snapshots()
            pages[0]['rows'][1][field] = value
            with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                _parse_pairs(pages)

    def test_missing_or_ambiguous_style_rejected(self):
        for style in ('', 'EXAMPLE WITHOUT SEPARATOR', 'A - vs - B - vs - C'):
            pages = snapshots()
            pages[1]['rows'][1] = [style]
            with self.subTest(style=style), self.assertRaises(ValueError):
                _parse_pairs(pages)

    def test_continuation_pair_without_headers(self):
        pages = snapshots()
        for page in pages:
            page['rows'].pop(0)
            page['bounds'].pop(0)
        self.assertEqual(len(_parse_pairs(pages)), 1)

    def test_missing_timestamp_remains_unknown(self):
        pages = snapshots()
        for page in pages:
            page['timestamp'] = None
        self.assertIsNone(_parse_pairs(pages)[0]['source_report_date'])

    def test_invalid_pdf_rejected(self):
        with self.assertRaises(ValueError):
            parse_bay(b'<html>Access denied</html>', TODAY)


if __name__ == '__main__':
    unittest.main()
