import hashlib
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import patch

from src.bots._co_ned import (
    ARAPAHOE_INDEX, JEFFERSON_INDEX, _parse_pages,
    discover_arapahoe_reports, discover_jefferson_reports,
    parse_arapahoe, parse_jefferson,
)

FIXTURES = Path(__file__).parent / 'fixtures' / 'colorado'
TODAY = date(2026, 12, 2)
URLS = {
    'arapahoe': 'https://foreclosuresearch.arapahoegov.com/Foreclosure/Report_Files/11.25.26%20Notices%20of%20Election%20and%20Demand.pdf',
    'jefferson': 'https://gts.co.jefferson.co.us/Report_Files/NED%2011-25-2026.pdf',
}


def header(county='Arapahoe'):
    return f'Notices of Election and Demand Filed in {county} County\nFrom November 18, 2026 Through November 24, 2026\n'


def case(number='0001-2026'):
    return f'''Foreclosure Number: {number}
NED Date: 11/20/2026 Reception #: E123
Original Sale Date: 03/24/2027
Deed of Trust Date: 01/08/2021 Recording Date: 02/05/2021 Reception #: E456
Re-Recording Date Re-Recorded #:
Legal: LOT 1, BLOCK 2, EXAMPLE SUBDIVISION, COUNTY OF ARAPAHOE, STATE OF COLORADO.
Address: 100 Example St, Aurora, CO 80017
Original Note Amt: $271,115.00 LoanType: Conventional Residential Interest Rate:
Current Amount: $251,723.46 As Of: 11/04/2026 Interest Type: Fixed
Current Lender (Beneficiary): Example Lender, Inc.
Current Owner: Smith and Sons, LLC
Grantee (Lender On Deed of Trust): Original Lender
Grantor (Borrower On Deed of Trust) Smith and Sons, LLC
Publication: Sentinel Colorado First Publication Date: 01/28/2027
Last Publication Date: 02/25/2027
Attorney for Beneficiary: Example Law, PC
Attorney File Number: CO123 Phone: 1234567890 Fax:
'''


def parse_text(text, county='Arapahoe'):
    return _parse_pages(text.split('\f'), county=county, source_url=URLS[county.lower()],
                        observed_on=TODAY, source_sha256='fixture')


class ActualColoradoReportTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.arapahoe_bytes = (FIXTURES / 'arapahoe_2026-11-25.pdf').read_bytes()
        cls.jefferson_bytes = (FIXTURES / 'jefferson_2026-11-25.pdf').read_bytes()
        cls.arapahoe = parse_arapahoe(cls.arapahoe_bytes, source_url=URLS['arapahoe'], observed_on=TODAY)
        cls.jefferson = parse_jefferson(cls.jefferson_bytes, source_url=URLS['jefferson'], observed_on=TODAY)

    def test_actual_report_counts_and_stable_leading_zero_identity(self):
        self.assertEqual(len(self.arapahoe), 22)
        self.assertEqual(len(self.jefferson), 7)
        self.assertEqual([r['foreclosure_number'] for r in self.arapahoe],
                         [f'{i:04}-2026' for i in range(784, 806)])
        self.assertEqual([r['foreclosure_number'] for r in self.jefferson],
                         [f'J2600{i}' for i in range(413, 420)])
        self.assertEqual(self.arapahoe[0]['case_key'], 'CO:ARAPAHOE:0784-2026')

    def test_observed_dates_and_amount_labels_are_not_interchanged(self):
        row = self.arapahoe[0]
        self.assertEqual(row['ned_date'], '2026-11-20')
        self.assertEqual(row['original_sale_date'], '2027-03-24')
        self.assertEqual(row['observed_on'], '2026-12-02')
        self.assertEqual((row['report_period_start'], row['report_period_end']), ('2026-11-18', '2026-11-24'))
        self.assertEqual(row['original_note_amount'], 271115.0)
        self.assertEqual(row['reported_current_amount'], 251723.46)
        self.assertEqual(row['amount_as_of'], '2026-11-04')
        self.assertEqual(row['ned_reception_number'], 'E6081727')
        self.assertEqual(row['deed_reception_number'], 'E1020031')
        self.assertIsNone(row['interest_rate'])
        self.assertFalse(row['current_payoff_verified'])
        self.assertFalse(row['original_sale_date_is_current_schedule'])

    def test_multpage_commercial_keeps_legal_and_attorney_without_next_case(self):
        row = self.jefferson[4]
        self.assertEqual(row['source_pages'], [3, 4])
        self.assertEqual(row['loan_type'], 'Commercial')
        self.assertEqual(row['original_note_amount'], 2000000)
        self.assertEqual(row['reported_current_amount'], 1891190)
        self.assertEqual(row['interest_rate'], 10.77)
        self.assertIn('PARCEL A:', row['legal'])
        self.assertIn('PARCEL B:', row['legal'])
        self.assertIn('BOOK 1822 AT PAGE 250', row['legal'])
        self.assertNotIn('Notices of Election', row['legal'])
        self.assertEqual(row['attorney'], 'Brown Dunning Fein Drusch PC')
        self.assertEqual(row['attorney_file_number'], '3115-035')
        self.assertEqual(row['current_owner'], '12191 W 64th Ave L.L.C.')
        self.assertNotIn('Cavanaugh', row['raw_text'])
        self.assertFalse(row['legal_incomplete'])
        self.assertIsNone(row['parcel_id'])

    def test_missing_exhibit_and_old_amount_are_explicit_holds(self):
        row = self.jefferson[-1]
        self.assertEqual(row['original_note_amount'], 9660000)
        self.assertEqual(row['reported_current_amount'], 8851587.27)
        self.assertEqual(row['amount_as_of'], '2025-01-01')
        self.assertTrue(row['legal_incomplete'])
        self.assertIn('reported_amount_older_than_90_days', row['parse_warnings'])
        self.assertEqual(row['parse_status'], 'partial')
        self.assertTrue(row['research_hold'])
        self.assertFalse(row['auction_ready'])

    def test_apn_is_only_explicit_and_rerecording_is_not_restart(self):
        self.assertEqual(self.jefferson[1]['parcel_id'], '30-123-08-035')
        self.assertEqual(self.arapahoe[8]['parcel_id'], '2073-09-2-12-013')
        self.assertIsNone(self.arapahoe[0]['parcel_id'])
        row = self.arapahoe[3]
        self.assertTrue(row['is_rerecorded'])
        self.assertFalse(row['is_restarted'])
        self.assertEqual(row['rerecording_date'], '2024-11-07')
        self.assertEqual(row['rerecorded_number'], 'E4073337')

    def test_provenance_and_unverified_title_all_cases(self):
        for rows, data in [(self.arapahoe, self.arapahoe_bytes), (self.jefferson, self.jefferson_bytes)]:
            for row in rows:
                self.assertEqual(row['source_sha256'], hashlib.sha256(data).hexdigest())
                self.assertEqual(set(row['source_record_page_text_sha256']), set(map(str, row['source_pages'])))
                self.assertFalse(row['current_title_verified'])
                self.assertEqual(row['current_status'], 'unknown')
                self.assertEqual(row['occupancy'], 'unknown')
                self.assertEqual(row['borrowers'], [row['borrower_caption']])
                self.assertEqual(row['borrowers_representation'], 'verbatim_unsplit_caption')

    def test_actual_blank_address_commercial_case_keeps_legal_and_hold(self):
        source = 'https://gts.co.jefferson.co.us/Report_Files/NED%2011-12-2026.pdf'
        rows = parse_jefferson((FIXTURES / 'jefferson_2026-11-12.pdf').read_bytes(), source_url=source, observed_on=TODAY)
        self.assertEqual(len(rows), 11)
        row = next(row for row in rows if row['foreclosure_number'] == 'J2600392')
        self.assertEqual(row['source_pages'], [2])
        self.assertEqual(row['case_key'], 'CO:JEFFERSON:J2600392')
        self.assertIsNone(row['address'])
        self.assertEqual(row['parse_warnings'], ['missing:address'])
        self.assertIn('Lot 50, Edgewater Block 11', row['legal'])
        self.assertEqual(row['loan_type'], 'Commercial')
        self.assertEqual(row['original_note_amount'], 24600000)
        self.assertEqual(row['reported_current_amount'], 24600000)
        self.assertEqual(row['amount_as_of'], '2026-11-02')
        self.assertTrue(row['research_hold'])


class ColoradoLayoutTests(unittest.TestCase):
    def test_restart_does_not_change_case_identity(self):
        row = parse_text(header() + case('0001-2026 (Restarted)'))[0]
        self.assertEqual(row['case_key'], 'CO:ARAPAHOE:0001-2026')
        self.assertTrue(row['is_restarted'])
        self.assertFalse(row['is_rerecorded'])

    def test_long_legal_spanning_pages_remains_one_case(self):
        text = case().replace('STATE OF COLORADO.', 'STATE OF\nPage 1 of 2\n\f' + header() + 'COLORADO.')
        row = parse_text(header() + text)[0]
        self.assertEqual(row['source_pages'], [1, 2])
        self.assertTrue(row['legal'].endswith('STATE OF COLORADO.'))
        self.assertEqual(row['address'], '100 Example St, Aurora, CO 80017')
        self.assertEqual(row['parse_warnings'], [])

    def test_missing_values_do_not_inherit_next_case(self):
        first = case().replace('NED Date: 11/20/2026', 'NED Date:').replace('Address: 100 Example St, Aurora, CO 80017', 'Address:')
        first = first.replace('Current Amount: $251,723.46 As Of: 11/04/2026', 'Current Amount: As Of:')
        rows = parse_text(header() + first + case('0002-2026'))
        self.assertIsNone(rows[0]['ned_date'])
        self.assertIsNone(rows[0]['address'])
        self.assertIsNone(rows[0]['reported_current_amount'])
        self.assertIn('missing:address', rows[0]['parse_warnings'])
        self.assertEqual(rows[1]['ned_date'], '2026-11-20')

    def test_invalid_case_date_currency_and_address_are_flagged_not_guessed(self):
        text = case('OOO1-2026').replace('11/20/2026', '11/99/2026').replace('$251,723.46', '$251,7O3.46')
        text = text.replace('100 Example St, Aurora, CO 80017', 'NOT PROVIDED')
        row = parse_text(header() + text)[0]
        self.assertIsNone(row['foreclosure_number'])
        self.assertIsNone(row['case_key'])
        self.assertIsNone(row['ned_date'])
        self.assertIsNone(row['reported_current_amount'])
        self.assertIn('unrecognized_address_format', row['parse_warnings'])

    def test_missing_amount_date_has_specific_warning(self):
        row = parse_text(header() + case().replace('As Of: 11/04/2026', 'As Of:'))[0]
        self.assertIn('reported_amount_undated', row['parse_warnings'])

    def test_outside_period_and_future_amount_dates_flagged(self):
        text = case().replace('11/20/2026', '11/17/2026').replace('As Of: 11/04/2026', 'As Of: 12/03/2026')
        row = parse_text(header() + text)[0]
        self.assertIn('ned_date_outside_report_period', row['parse_warnings'])
        self.assertIn('amount_as_of_after_observation', row['parse_warnings'])

    def test_duplicate_cases_preserved_for_review(self):
        rows = parse_text(header() + case() + case())
        self.assertEqual(len(rows), 2)
        self.assertTrue(all('duplicate_case_in_report' in r['parse_warnings'] for r in rows))

    def test_duplicate_field_is_not_selected_arbitrarily(self):
        text = case().replace('Current Owner:', 'Current Owner: Another Person\nCurrent Owner:')
        row = parse_text(header() + text)[0]
        self.assertIsNone(row['current_owner'])
        self.assertIn('duplicate_field:current_owner', row['parse_warnings'])

    def test_borrower_company_is_not_split_on_and_and_no_cre_inference(self):
        row = parse_text(header() + case().replace('Conventional Residential', 'Private'))[0]
        self.assertEqual(row['borrowers'], ['Smith and Sons, LLC'])
        self.assertEqual(row['loan_type'], 'Private')
        self.assertNotIn('property_type', row)

    def test_ambiguous_parcels_remain_unassigned(self):
        text = case().replace('Address:', 'APN #: 123-45\nAPN #: 678-90\nAddress:')
        row = parse_text(header() + text)[0]
        self.assertIsNone(row['parcel_id'])
        self.assertIn('ambiguous_explicit_parcel_id', row['parse_warnings'])

    def test_wrong_heading_empty_scan_and_inconsistent_period_fail_closed(self):
        with self.assertRaises(ValueError):
            parse_text(header('Jefferson') + case())
        with self.assertRaises(ValueError):
            parse_text(header())
        with self.assertRaises(ValueError):
            parse_arapahoe(b'not a pdf', source_url=URLS['arapahoe'], observed_on=TODAY)
        with self.assertRaises(ValueError):
            parse_text(header() + case() + '\f' + header().replace('November 24', 'November 25') + case('0002-2026'))
        with self.assertRaises(ValueError):
            parse_text(header() + case() + 'Page 1 of 2\n')
        with patch('src.bots._co_ned.pdfplumber.open') as opened:
            opened.return_value.__enter__.return_value.pages = [type('Page', (), {'extract_text': lambda self: ''})()]
            with self.assertRaises(ValueError):
                parse_arapahoe(b'%PDF-test', source_url=URLS['arapahoe'], observed_on=TODAY)

    def test_missing_reception_does_not_relabel_deed_as_ned(self):
        row = parse_text(header() + case().replace(' Reception #: E123', ''))[0]
        self.assertIsNone(row['ned_reception_number'])
        self.assertIsNone(row['deed_reception_number'])
        self.assertIn('missing_or_ambiguous_reception_numbers', row['parse_warnings'])


class ColoradoDiscoveryTests(unittest.TestCase):
    def test_published_indexes_sorted_and_bounded(self):
        arapahoe = discover_arapahoe_reports((FIXTURES / 'arapahoe_index.html').read_text(encoding='utf-8'), today=TODAY)
        jefferson = discover_jefferson_reports((FIXTURES / 'jefferson_index.html').read_text(encoding='utf-8'), today=TODAY)
        self.assertEqual(arapahoe[0]['source_url'], URLS['arapahoe'])
        self.assertEqual(jefferson[0]['source_url'], URLS['jefferson'])
        self.assertEqual(len(jefferson), 4)
        self.assertLessEqual(len(arapahoe), 14)
        self.assertTrue(all('2026-09-03' <= row['report_date'] <= '2026-12-02' for row in arapahoe + jefferson))
        self.assertEqual([r['report_date'] for r in arapahoe], sorted([r['report_date'] for r in arapahoe], reverse=True))

    def test_only_linked_same_host_known_path_no_future_or_old(self):
        html = '''<a href="Report_Files/NED 11-25-2026.pdf">new</a>
        <a href="Report_Files/NED 11-25-2026.pdf">duplicate</a>
        <a href="Report_Files/NED 12-5-2026.pdf">future</a>
        <a href="Report_Files/NED 8-5-2026.pdf">old</a>
        <a href="https://other.example/Report_Files/NED 11-25-2026.pdf">offsite</a>
        <a href="/Search/Report_Files/NED 11-25-2026.pdf">search</a>
        <a href="Report_Files/NED 11-25-2026.pdf?accept=true">agreement</a>'''
        rows = discover_jefferson_reports(html, base_url=JEFFERSON_INDEX, today=TODAY)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['source_url'], URLS['jefferson'])

    def test_unrecognized_or_wrong_host_index_fails_closed(self):
        with self.assertRaises(ValueError):
            discover_arapahoe_reports('<a href="search">search</a>', today=TODAY)
        with self.assertRaises(ValueError):
            discover_jefferson_reports('', base_url=ARAPAHOE_INDEX, today=TODAY)


if __name__ == '__main__':
    unittest.main()
