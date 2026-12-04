import copy
import json
import unittest
from unittest.mock import MagicMock, patch

from src.automation import owner_market_discovery as market


SOURCE = {'id': 'market', 'home': 'https://market.example/Executive/Classifieds/ClassifiedSearch',
          'name': 'Public Bulletin', 'categories': {'4': 'Equipment'},
          'min_equipment_asking': 25000, 'min_farm_asking': 100000}
RECORD = {'category': 'Equipment', 'name': 'Jane Smith', 'county': 'Example',
          'email': 'jane@example.com', 'phone': '205-555-0101',
          'description': 'Tractor with loader. $35,000. Must sell.',
          'url': 'https://market.example/Executive/Classifieds/ClassifiedDetails.aspx?ContactID=11'}


def detail(record):
    fields = dict(ContactFN='Jane', ContactLN='Smith', ContactEmailAddress=record['email'],
                  ContactTelephoneNumber=record['phone'], Category=record['category'], City='Example', State='Alabama')
    return ''.join('<span id="ContentPlaceHolder1_lblView' + k + '">' + v + '</span>'
                   for k, v in fields.items()) + '<textarea>' + record['description'] + '</textarea>'


def index():
    headings = ''.join('<th>' + x + '</th>' for x in ['Category','Contact','County','Email','Phone','Description',''])
    cells = ''.join('<td>' + RECORD[k] + '</td>' for k in ('category','name','county','email','phone','description'))
    return '<input type="hidden" name="__VIEWSTATE" value="state"><table id="' + market.GRID + '"><tr>' + headings + '</tr><tr>' + cells + '<td><a href="' + RECORD['url'] + '">Details</a></td></tr><tr><td colspan="7"><a href="javascript:__doPostBack(\'grid\',\'Page$2\')">2</a></td></tr></table>'


class MarketTests(unittest.TestCase):
    def offer(self, text, category='Equipment'):
        return market.offer(dict(RECORD, description=text, category=category), SOURCE)

    def test_search_form_is_read_only_and_pagination_uses_state(self):
        fields = market.search_form(index(), '4', 1)
        self.assertEqual(fields['__VIEWSTATE'], 'state')
        self.assertEqual(fields[market.PREFIX + 'ddlCategory'], '4')
        self.assertEqual(fields[market.PREFIX + 'btnSubmit'], 'Search')
        self.assertEqual(market.search_form(index(), '4', 2)['__EVENTARGUMENT'], 'Page$2')
        with self.assertRaises(ValueError): market.search_form('', '4', 1)

    def test_index_identity_category_columns_and_detail_host(self):
        rows, pages = market.index_rows(index(), SOURCE, 'Equipment')
        self.assertEqual(rows, [RECORD]); self.assertEqual(pages, {2})
        for html in (index().replace('<th>Phone</th>', '<th>Other</th>'),
                     index().replace('https://market.example/', 'https://other.example/'),
                     index().replace('ContactID=11', 'ContactID=oops')):
            with self.assertRaises(ValueError): market.index_rows(html, SOURCE, 'Equipment')
        with self.assertRaises(ValueError): market.index_rows(index(), SOURCE, 'Machinery')

    def test_price_threshold_not_historic_purchase_or_summed_small_assets(self):
        self.assertEqual(self.offer('Tractor purchased for $37,600. Asking $12,250.')[1], 'below_value_floor')
        self.assertEqual(self.offer('Two implements: $15,000 and $15,000.')[1], 'below_value_floor')
        selected, reason = self.offer('Pivot $30,000; engine $5,000.')
        self.assertFalse(reason); self.assertEqual(selected['price'], '')
        self.assertIn('no total or sum inferred', selected['qualification'])

    def test_farms_per_acre_and_qualified_adjectives_do_not_invent_total(self):
        selected, reason = self.offer('56+ acres, peanut land. $6,200/acre.', 'Farms for Sale')
        self.assertFalse(reason); self.assertEqual(selected['price'], '')
        self.assertEqual(selected['public_asking_indication'], 347200)
        self.assertIn('total unverified', selected['qualification'])
        self.assertEqual(self.offer('40 beautiful, fenced acres with house. $939,000.', 'Farms for Sale')[0]['price'], '939000')
        self.assertEqual(self.offer('35 ac. horse facility. MUST SELL $440K.', 'Farms for Sale')[0]['price'], '440000')
        self.assertEqual(self.offer('100 acres $1.2M.', 'Farms for Sale')[0]['price'], '1200000')

    def test_buyers_sold_auctions_and_service_ads_are_held(self):
        for text in ('Wanted 40 acres $500,000', 'Tractor SOLD $30,000', 'Auction tractor $40,000',
                     'Tractor dealer $35,000', 'Tractor rent $30,000 per month'):
            self.assertIsNone(self.offer(text)[0])

    def test_personal_health_is_not_a_signal_or_retained_text(self):
        result, reason = self.offer('Tractor $52,500. Health issues force sale.')
        self.assertFalse(reason)
        self.assertNotIn('health', json.dumps(result).lower())
        self.assertEqual(result['signals'], [])

    def test_search_detail_must_match_contact_and_offer(self):
        parsed = market.detail_record(detail(RECORD), RECORD)
        self.assertEqual(parsed['phone'], '+12055550101')
        for html in (detail(RECORD).replace('jane@example.com', 'other@example.com'),
                     detail(RECORD).replace('Jane', 'Janet'),
                     detail(RECORD).replace('$35,000', '$36,000')):
            with self.assertRaises(ValueError): market.detail_record(html, RECORD)

    def collect(self, previous=None, record=None, today='2026-12-04', deadline=float('inf')):
        record = record or RECORD
        client = MagicMock(); client.request.return_value = detail(record)
        with patch.object(market, 'discover', return_value=([record], 1)):
            return market.collect(SOURCE, previous or {}, today, deadline, lambda s: client)

    def test_history_replay_price_cut_and_stale_signal(self):
        state, rows, report = self.collect(today='2026-08-01')
        old = copy.deepcopy(state)
        state, rows, report = self.collect(state, dict(RECORD, description='Tractor with loader. $30,000.'), today='2026-12-04')
        self.assertEqual(old['listings'][RECORD['url']]['price'], '35000')
        self.assertEqual(rows[0]['previous_price'], '35000')
        self.assertIn('Observed asking-price reduction', rows[0]['signals'])
        self.assertIn('90 days', rows[0]['signals'])
        self.assertEqual(rows[0]['seller_company'], '')
        self.assertEqual(rows[0]['location_city'], '')
        self.assertIn('Advertiser contact location: Example, Alabama', rows[0]['notes'])
        self.assertIn('self-reported', rows[0]['notes'])
        replay, again, _ = self.collect(state, dict(RECORD, description='Tractor with loader. $30,000.'))
        self.assertEqual(again[0]['previous_price'], '35000')
        self.assertEqual(replay['listings'], state['listings'])

    def test_changed_identity_failed_fetch_or_deadline_cannot_export_old_contact(self):
        state, _, _ = self.collect()
        state['listings'][RECORD['url']]['name'] = 'Other Seller'
        _, rows, report = self.collect(state)
        self.assertEqual(rows, []); self.assertEqual(report['status'], 'partial')
        _, rows, report = self.collect(deadline=0)
        self.assertEqual(rows, []); self.assertEqual(report['remaining_for_today'], 1)
        client = MagicMock(); client.open.side_effect = market.shared.SourceUnavailable('blocked')
        _, rows, report = market.collect(SOURCE, state, '2026-12-04', float('inf'), lambda s: client)
        self.assertEqual(rows, []); self.assertEqual(report['status'], 'partial')

    def test_disappeared_offer_is_retained_without_export(self):
        state, _, _ = self.collect()
        with patch.object(market, 'discover', return_value=([], 1)):
            updated, rows, _ = market.collect(SOURCE, state, '2026-12-05', float('inf'), lambda s: MagicMock())
        self.assertEqual(rows, [])
        self.assertEqual(updated['listings'][RECORD['url']]['status'], 'not_in_current_index')


if __name__ == '__main__': unittest.main()
