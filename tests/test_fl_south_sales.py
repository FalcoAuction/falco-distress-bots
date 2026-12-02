"""Synthetic county-layout fixtures; no network or private data."""
import io
import unittest
from datetime import date

from reportlab.lib import colors
from reportlab.platypus import SimpleDocTemplate, Table, TableStyle, PageBreak

from src.bots._fl_south_sales import (
    parse_hardee, parse_desoto, parse_calhoun, parse_okeechobee, parse_highlands,
)


TODAY = date(2026, 12, 2)


def card(county="Hardee", case="26000127CAAXMX", sale="12/02/2026", status=None,
         amount="$123,456.78", print_copy=False):
    fields = [("Case Number", case), ("Sale Date", sale), ("Judgement Amount", amount)]
    if status is not None:
        fields.insert(0, ("Status", status))
    if county != "Calhoun":
        fields.append(("Parties", "Sample Village Bank vs, Alex Example & Pat Example Et AL"))
    fields.append(("Address", "100 Example Road, Sample, Florida 33000"))
    if county == "Calhoun":
        fields.append(("Parcel ID", "29-1N-08-0000-0000-0000"))
    if print_copy:
        return '<dl class="print-record">' + "".join(
            f"<div><dt>{k}:</dt><dd>{v}</dd></div>" for k, v in fields) + "</dl>"
    return '<div class="record">' + "".join(
        f"<div><label>{k}</label><strong>{v}</strong></div>" for k, v in fields) + "</div>"


def html(*cards):
    return "<h1>Foreclosure Sales</h1>" + "".join(cards)


def okee(sale="March 17, 2026", extra=""):
    return ('<h1>Foreclosures</h1><article class="summaryDisplay"><h2><a>2026-CA-138</a></h2>'
            '<div class="body"><div class="jodit-content">'
            f'<p>Date: {sale}</p><p>Plaintiff: Sample Bank</p>'
            f'<p>Defendant: Alex Example, et al.</p>{extra}</div></div></article>')


def highlands_pdf(bad_header=False, missing_date=False, extra_column=False):
    stream = io.BytesIO()
    title = ["Clerk Sale Calendar Highlands County", "", "", "", "", "12/01/2026", "", ""]
    header = ["Date", "Case Number", "Plaintiff", "Defendant", "", "", "Judgment Amount", "Legal Description"]
    if bad_header:
        header[2] = "Creditor NEW"
    first = ["" if missing_date else "December 02, 2026", "26000001GCAXMX", "Sample Bank", "Alex Example", "", "", "$1,234.56", "LOT 1, SAMPLE SUBDIVISION"]
    second = ["", "26000002GCAXMX", "Example City", "Pat Example", "", "", "$8,000.00", "100 Example St"]
    table = Table([title, header, first, second], colWidths=[95, 105, 90, 90, 5, 5, 90, 150])
    table.setStyle(TableStyle([("GRID", (0, 0), (-1, -1), .5, colors.black),
                               ("SPAN", (0, 0), (3, 0)), ("SPAN", (5, 0), (7, 0)),
                               ("SPAN", (3, 1), (5, 1)), ("SPAN", (3, 2), (5, 2)),
                               ("SPAN", (3, 3), (5, 3)), ("SPAN", (0, 2), (0, 3)),
                               ("FONTSIZE", (0, 0), (-1, -1), 7)]))
    continuation = ["December 09, 2026", "26000003CCAXMX", "Other Bank", "Sam Example", "$9,000.00", "LOT 4, SAMPLE"]
    if extra_column:
        continuation.append("Unexpected")
    other = Table([continuation], colWidths=[90] * len(continuation))
    other.setStyle(TableStyle([("GRID", (0, 0), (-1, -1), .5, colors.black), ("FONTSIZE", (0, 0), (-1, -1), 7)]))
    SimpleDocTemplate(stream, pagesize=(900, 600)).build([table, PageBreak(), other])
    return stream.getvalue()


class SouthSaleTests(unittest.TestCase):
    def test_hardee_explicit_fields_and_unverified_parties(self):
        row = parse_hardee(html(card()), TODAY)[0]
        self.assertEqual(row["sale_date"], "2026-12-02")
        self.assertEqual(row["judgment_amount"], 123456.78)
        self.assertEqual(row["plaintiff"], "Sample Village Bank")
        self.assertEqual(row["owners"], ["Alex Example & Pat Example Et AL"])
        self.assertEqual(row["defendants"], row["owners"])
        self.assertEqual(row["owner_evidence"], "defendant_only_not_owner_verified")
        self.assertFalse(row["party_roles_verified"])
        self.assertEqual(row["occupancy"], "unknown")
        self.assertNotIn("parcel_id", row)

    def test_hardee_parties_in_second_grid_row(self):
        content = card().replace('<div><label>Parties', '</section><section><div><label>Parties')
        content = content.replace('<div class="record">', '<div class="record"><section>')
        content = content[:-6] + '</section></div>'
        row = parse_hardee(html(content), TODAY)[0]
        self.assertEqual(row["plaintiff"], "Sample Village Bank")
        self.assertIn("Example Road", row["property_address"])

    def test_desoto_responsive_duplicates_and_surplus_text(self):
        content = html(card("DeSoto", case="26CA131", sale="Dec 15, 2026", status="scheduled"),
                       card("DeSoto", case="26CA131", sale="Dec 15, 2026", status="SCHEDULED", print_copy=True))
        content += "<h2>Surplus List</h2><p>There are no foreclosure sales available</p>"
        self.assertEqual(len(parse_desoto(content, TODAY)), 1)

    def test_calhoun_has_parcel_without_parties(self):
        row = parse_calhoun(html(card("Calhoun", case="25-52CA", status="scheduled")), TODAY)[0]
        self.assertEqual(row["owners"], [])
        self.assertEqual(row["plaintiff"], "")
        self.assertEqual(row["parcel_id"], "29-1N-08-0000-0000-0000")

    def test_past_and_cancelled_preserved(self):
        for status in ("cancelled", "CANCELED", "scheduled"):
            with self.subTest(status=status):
                row = parse_desoto(html(card("DeSoto", sale="Nov 1, 2026", status=status)), TODAY)[0]
                self.assertEqual(row["sale_date"], "2026-11-01")
                self.assertEqual(row["status"], "scheduled" if status == "scheduled" else "cancelled")

    def test_missing_changed_and_conflicting_html_fail_closed(self):
        cases = ["<h1>Access denied</h1>", html(), html(card()).replace("Sale Date", "New Date"),
                 html(card()).replace("Parties", "Unknown field"),
                 html(card()).replace("$123,456.78", "$broken"),
                 html(card(status="sold")), html(card(sale="02/30/2026")),
                 html(card(), card(amount="$12.00")),
                 html(card()).replace(" vs, ", " versus ")]
        for content in cases:
            with self.subTest(content=content[:80]):
                with self.assertRaises(ValueError):
                    parse_hardee(content, TODAY)

    def test_null_amount_and_no_automatic_address_lookup(self):
        row = parse_hardee(html(card(amount="N/A")).replace("<div><label>Address</label><strong>100 Example Road, Sample, Florida 33000</strong></div>", ""), TODAY)[0]
        self.assertIsNone(row["judgment_amount"])
        self.assertNotIn("property_address", row)

    def test_okee_date_anomaly_not_repaired(self):
        row = parse_okeechobee(okee(), TODAY)[0]
        self.assertEqual(row["sale_date"], "2026-03-17")
        self.assertIsNone(row["judgment_amount"])
        self.assertNotIn("property_address", row)

    def test_okee_unknown_fields_missing_dates_and_status(self):
        for content in (okee(extra="<p>Status: postponed</p>"), okee(extra="<p>New field: X</p>"),
                        okee(sale=""), okee().replace("Defendant:", "Owner:"), "<h1>Foreclosures</h1>"):
            with self.subTest(content=content):
                with self.assertRaises(ValueError):
                    parse_okeechobee(content, TODAY)
        self.assertEqual(parse_okeechobee(okee(extra="<p>Status: cancelled</p>"), TODAY)[0]["status"], "cancelled")

    def test_highlands_pdf_spans_continuation_and_no_address_guess(self):
        rows = parse_highlands(highlands_pdf(), TODAY)
        self.assertEqual(len(rows), 3)
        self.assertEqual([r["sale_date"] for r in rows], ["2026-12-02", "2026-12-02", "2026-12-09"])
        self.assertEqual(rows[0]["judgment_amount"], 1234.56)
        self.assertEqual(rows[1]["legal_description"], "100 Example St")
        self.assertNotIn("property_address", rows[1])
        self.assertEqual(rows[1]["occupancy"], "unknown")

    def test_highlands_changed_layout_fails_closed(self):
        for data in (b"<html>error</html>", highlands_pdf(bad_header=True),
                     highlands_pdf(missing_date=True), highlands_pdf(extra_column=True)):
            with self.subTest(length=len(data)):
                with self.assertRaises(ValueError):
                    parse_highlands(data, TODAY)


if __name__ == "__main__":
    unittest.main()
