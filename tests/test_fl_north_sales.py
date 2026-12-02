"""Offline fixtures mirror the public labelled grids and Word table."""
import io
import unittest
import zipfile
from datetime import date
from html import escape

from src.bots._fl_north_sales import (
    URLS, discover_suwannee_docx, parse_dixie, parse_madison,
    parse_suwannee, parse_taylor,
)

TODAY = date(2026, 12, 2)


def card(case="26-046 CA", status="scheduled", sale="12/10/2026", **changes):
    values = {
        "Status": status, "Sale Date": sale, "Case Number": case,
        "Judgement Amount": "$155,563.26",
        "Parties": "Alice Example; Bob Example; Unknown Tenant Occupant #1",
        "Address": "301 Example St, Perry, FL 32348",
    }
    values.update(changes)
    return '<div class="grid">' + ''.join(
        '<div><label>' + escape(k) + '</label><' + ('a' if k == 'Address' else 'strong')
        + '>' + escape(v) + '</' + ('a' if k == 'Address' else 'strong') + '></div>'
        for k, v in values.items()) + '</div>'


def page(*cards):
    return '<html><main><h1>Foreclosure Sales</h1>' + ''.join(cards) + '</main></html>'


def docx(rows, header=None, title="SUWANNEE COUNTY FORECLOSURE SALE LIST", extra=""):
    header = header or ["Case Number", "Sale Date", "Defendant(s) Name"]
    body = '<w:p><w:r><w:t>' + escape(title) + '</w:t></w:r></w:p><w:tbl>'
    for row in [header] + rows:
        body += '<w:tr>' + ''.join('<w:tc><w:p><w:r><w:t>' + escape(x)
                                  + '</w:t></w:r></w:p></w:tc>' for x in row) + '</w:tr>'
    body += '</w:tbl>' + extra
    xml = ('<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">'
           '<w:body>' + body + '</w:body></w:document>')
    out = io.BytesIO()
    with zipfile.ZipFile(out, 'w') as archive:
        archive.writestr('word/document.xml', xml)
    return out.getvalue()


class NorthernSaleTests(unittest.TestCase):
    def test_taylor_candidates_and_explicit_address(self):
        row = parse_taylor(page(card()), TODAY)[0]
        self.assertEqual(row['owners'], ['Alice Example', 'Bob Example'])
        self.assertIsNone(row['plaintiff'])
        self.assertFalse(row['party_roles_verified'])
        self.assertTrue(row['owner_candidates_only'])
        self.assertEqual(row['sale_date'], '2026-12-10')
        self.assertEqual(row['judgment_amount'], 155563.26)
        self.assertEqual(row['property_address'], '301 Example St, Perry, FL 32348')
        self.assertEqual(row['distress_type'], 'FORECLOSURE')
        self.assertFalse(row['subject_property_verified'])

    def test_dixie_separates_plaintiff_and_lien_parties(self):
        row = parse_dixie(page(card('15-2026-CA-47', **{
            'Parties': 'EXAMPLE MORTGAGE VS ALICE EXAMPLE; BOB EXAMPLE; FLORIDA CREDIT UNION; AND UNKNOWN TENANT',
            'Parcel ID': '09-10-12-2144-0009-0030',
        })), TODAY)[0]
        self.assertEqual(row['plaintiff'], 'EXAMPLE MORTGAGE')
        self.assertEqual(row['owners'], ['ALICE EXAMPLE', 'BOB EXAMPLE'])
        self.assertEqual(row['parcel_id'], '09-10-12-2144-0009-0030')
        self.assertEqual(row['source_county'], 'Dixie')
        self.assertTrue(row['party_roles_verified'])

    def test_madison_time_cancelled_and_company_preserved(self):
        row = parse_madison(page(card('2026-81-CA', 'cancelled', '12/08/2026 11:00 am', **{
            'Parties': 'Example Investments & Holdings LLC',
        })), TODAY)[0]
        self.assertEqual(row['status'], 'cancelled')
        self.assertEqual(row['owners'], ['Example Investments & Holdings LLC'])
        self.assertEqual(row['sale_date'], '2026-12-08')

    def test_all_html_parsers_keep_past_and_cancelled(self):
        for parser in (parse_taylor, parse_dixie, parse_madison):
            with self.subTest(parser=parser.__name__):
                rows = parser(page(card(sale='01/01/2026'), card(case='26-047 CA', status='canceled')), TODAY)
                self.assertEqual(len(rows), 2)
                self.assertEqual(rows[0]['sale_date'], '2026-01-01')
                self.assertEqual(rows[1]['status'], 'cancelled')

    def test_duplicate_cards_cancellation_wins_in_both_orders(self):
        for parser in (parse_taylor, parse_dixie, parse_madison):
            for cards in ((card(), card(status='cancelled')), (card(status='cancelled'), card())):
                with self.subTest(parser=parser.__name__, first=cards[0]):
                    result = parser(page(*cards, cards[0]), TODAY)
                    self.assertEqual(len(result), 1)
                    self.assertEqual(result[0]['status'], 'cancelled')

    def test_rescheduled_dates_remain_separate(self):
        rows = parse_taylor(page(card(sale='12/03/2026', status='cancelled'), card(sale='12/17/2026')), TODAY)
        self.assertEqual(len(rows), 2)

    def test_duplicate_conflicting_collateral_fails_closed(self):
        with self.assertRaises(ValueError):
            parse_taylor(page(card(), card(Address='999 Other Street')), TODAY)
        with self.assertRaises(ValueError):
            parse_taylor(page(card(), card(**{'Judgement Amount': '$0.00'})), TODAY)

    def test_legal_description_is_not_address_and_zero_is_not_missing(self):
        row = parse_taylor(page(card(Address='See Legal Description', **{'Judgement Amount': '$0.00'})), TODAY)[0]
        self.assertIsNone(row['property_address'])
        self.assertIsNone(row['parcel_id'])
        self.assertEqual(row['judgment_amount'], 0)

    def test_missing_unknown_judgment_is_not_zero(self):
        for value in ('', 'N/A', 'Unknown'):
            with self.subTest(value=value):
                row = parse_taylor(page(card(**{'Judgement Amount': value})), TODAY)[0]
                self.assertIsNone(row['judgment_amount'])

    def test_layout_and_unexpected_values_fail_closed(self):
        fixtures = [
            '<html>Just a moment, enable JavaScript</html>', page(),
            page(card()).replace('<label>Case Number</label>', '<b>Case Number</b>'),
            page(card()).replace('<strong>scheduled</strong>', ''),
            page(card(status='sold')), page(card(case='not-a-case')),
            page(card(sale='02/30/2026')), page(card(sale='tomorrow')),
            page(card(**{'Judgement Amount': '$1,2.00'})), page(card(Parties='')),
        ]
        for parser in (parse_taylor, parse_dixie, parse_madison):
            for fixture in fixtures:
                with self.subTest(parser=parser.__name__, fixture=fixture[:60]):
                    with self.assertRaises(ValueError):
                        parser(fixture, TODAY)

    def test_explicit_empty_list(self):
        for parser in (parse_taylor, parse_dixie, parse_madison):
            self.assertEqual(parser(page('There are no foreclosure sales available at this time.'), TODAY), [])

    def test_suwannee_defendant_table_with_no_invented_collateral(self):
        row = parse_suwannee(docx([['2026-CA-60', '12/03/2026', 'Alice Example & Bob Example, et al']]), TODAY)[0]
        self.assertEqual(row['owners'], ['Alice Example & Bob Example'])
        self.assertTrue(row['party_roles_verified'])
        self.assertEqual(row['source_url'], URLS['Suwannee'])
        for field in ('plaintiff', 'property_address', 'parcel_id', 'judgment_amount'):
            self.assertIsNone(row[field])

    def test_suwannee_duplicates_and_past_retained(self):
        fixture = ['2026-CA-60', '01/03/2026', 'Alice Example']
        rows = parse_suwannee(docx([fixture, fixture]), TODAY)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['sale_date'], '2026-01-03')

    def test_suwannee_changed_or_malformed_table_fails_closed(self):
        for payload in (
            b'not a zip', docx([], title='Tax Deed List'),
            docx([['2026-CA-60', '12/03/2026']], header=['Case Number', 'Date']),
            docx([['2026-CA-60', '12/03/2026']]),
            docx([['2026-CA-60', '12/03/2026 CANCELLED', 'Alice Example']]),
            docx([['2026-CA-60', '13/03/2026', 'Alice Example']]),
            docx([['2026-CA-60', '12/03/2026', '']]),
        ):
            with self.subTest(payload=payload[:20]):
                with self.assertRaises(ValueError):
                    parse_suwannee(payload, TODAY)

    def test_suwannee_known_empty_table(self):
        self.assertEqual(parse_suwannee(docx([]), TODAY), [])

    def test_suwannee_changed_document_link_detected_not_hardcoded(self):
        link = '<a href="/wp-content/uploads/New-Foreclosure-List.docx">Current Foreclosure Sales Listing - Updated Today</a>'
        self.assertEqual(discover_suwannee_docx(link + link), 'https://www.suwgov.org/wp-content/uploads/New-Foreclosure-List.docx')

    def test_suwannee_document_link_fail_closed(self):
        for html in ('', '<a href="https://other.test/list.docx">Current Foreclosure Sales Listing</a>',
                     '<a href="/wp-content/uploads/file.pdf">Current Foreclosure Sales Listing</a>',
                     '<a href="/wp-content/uploads/a.docx">Current Foreclosure Sales Listing</a>'
                     '<a href="/wp-content/uploads/b.docx">Current Foreclosure Sales Listing</a>'):
            with self.subTest(html=html):
                with self.assertRaises(ValueError):
                    discover_suwannee_docx(html)


if __name__ == '__main__':
    unittest.main()
