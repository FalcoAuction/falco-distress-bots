import unittest
from datetime import date

from src.bots._fl_holmes_sales import parse_holmes

TODAY = date(2026, 12, 2)


def card(case="26-90 CA", sale="DECEMEBER 3, 2026", status="", amount="$172,412.15"):
    return f'''<h2>{case} &#8211; EXAMPLE LENDING, LLC v. JANE EXAMPLE; JOHN EXAMPLE; UKNOWN TENANT IN POSSESSION 1</h2>
    <p></p><ul><li><strong>SALE DATE:</strong> {sale}</li>
    <li><strong>FINAL JUDGMENT AMOUNT:</strong> {amount}</li>
    <li><strong>PARCEL ID:</strong> <a href="ignored">1014.00-000-000-016.000</a></li>
    <li><strong>PROPERTY ADDRESS:</strong> 100 EXAMPLE RD., BONIFAY, FL 32425</li>{status}</ul>'''


def page(cards):
    return '<article id="content"><p>Courthouse: 201 N Oklahoma Street</p><h2 id="upcoming-foreclosure-sales">Upcoming Foreclosure Sales</h2><p>UPDATED: 11/24/2026</p>' + cards + '</article>'


class HolmesSalesTests(unittest.TestCase):
    def test_actual_card_shape_and_source_typo(self):
        rows = parse_holmes(page(card()), TODAY)
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(row['sale_date'], '2026-12-03')
        self.assertEqual(row['source_report_date'], '2026-11-24')
        self.assertEqual(row['owners'], ['JANE EXAMPLE', 'JOHN EXAMPLE'])
        self.assertEqual(row['judgment_amount'], 172412.15)
        self.assertEqual(row['parcel_id'], '1014.00-000-000-016.000')
        self.assertEqual(row['property_address'], '100 EXAMPLE RD., BONIFAY, FL 32425')
        self.assertFalse(row['subject_property_verified'])
        self.assertIn('UKNOWN', row['parties_raw'])

    def test_multiple_cards_and_past_dates(self):
        rows = parse_holmes(page(card() + card('25-124 CA', 'MARCH 25, 2026')), TODAY)
        self.assertEqual([r['sale_date'] for r in rows], ['2026-12-03', '2026-03-25'])

    def test_cancelled_duplicate_wins(self):
        rows = parse_holmes(page(card() + card(status='<li>STATUS: CANCELED</li>')), TODAY)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['status'], 'cancelled')

    def test_inline_cancelled(self):
        self.assertEqual(parse_holmes(page(card(sale='DECEMBER 3, 2026 - CANCELLED')), TODAY)[0]['status'], 'cancelled')

    def test_conflicting_duplicate_fails(self):
        with self.assertRaises(ValueError):
            parse_holmes(page(card() + card(amount='$200.00')), TODAY)

    def test_exact_duplicates_collapse(self):
        self.assertEqual(len(parse_holmes(page(card() + card()), TODAY)), 1)

    def test_empty_source_requires_explicit_message(self):
        self.assertEqual(parse_holmes(page('<p>There are no foreclosure sales available at this time.</p>'), TODAY), [])
        with self.assertRaises(ValueError):
            parse_holmes(page(''), TODAY)

    def test_layout_and_field_failures(self):
        examples = [
            page(card()).replace('id="content"', 'id="other"'),
            page(card()).replace('UPDATED: 11/24/2026', 'UPDATED: unknown'),
            page(card()).replace('PARCEL ID:', 'TAX ID:'),
            page(card()).replace('1014.00-000-000-016.000', 'unknown'),
            page(card()).replace('100 EXAMPLE RD., BONIFAY, FL 32425', 'See legal'),
            page(card()).replace(' v. ', ' versus '),
            page(card()) .replace('</ul>', '<li>STATUS: POSTPONED</li></ul>'),
            page(card()).replace('</ul>', '<li>SALE DATE: MARCH 25, 2027</li></ul>'),
            page(card()).replace('DECEMEBER 3, 2026', 'DECMEBER 3, 2026'),
            page(card()).replace('<p></p>', '<p>CANCELLED BY COURT ORDER</p>'),
        ]
        for html in examples:
            with self.subTest(html=html), self.assertRaises(ValueError):
                parse_holmes(html, TODAY)

    def test_today_type(self):
        with self.assertRaises(TypeError):
            parse_holmes(page(card()), '2026-12-02')


if __name__ == '__main__':
    unittest.main()
