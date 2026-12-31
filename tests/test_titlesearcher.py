"""TitleSearcher parser, Williamson parcel match, spend cap and review card.
Made-up people; no network, no database."""
import os
import unittest
from datetime import date
from unittest.mock import MagicMock, patch

from src.bots import titlesearcher_substitute_trustee_bot as mod
from src.bots._davidson_review import WILLIAMSON, davidson_card
from src.bots._pretrace_check import check_row
from src.bots._titlesearcher import (billed_rate, csrf_token, deed_of_trust_ref, is_trustee_name, open_params,
                                     parse_detail, parse_names, parse_rows, signed_in)
from src.bots._williamson_parcel_match import candidates, choose, owner_where

TODAY = date(2026, 12, 31)

SEARCH = """<html><a href="index.php?logout=1">LOGOUT</a>
<span>Your search found <b>3</b> unique name(s) with a total of <b>4</b> matching document(s). </span>
<table><tr><td></td></tr>
<tr><td><a name="SAMPLE+TRUSTEE+PLLC+%28SUB+TR%29" href="nameSearch.php?expand=1&amp;paysearchexpandclick=1&amp;lastName=SAMPLE+TRUSTEE+PLLC+%28SUB+TR%29&amp;firstName=#SAMPLE+TRUSTEE+PLLC+%28SUB+TR%29">
<img src="images/plusbox.gif"></a></td><td> SAMPLE TRUSTEE PLLC (SUB TR) <span><i>(3 hits)</i></span></td></tr>
<tr><td><a name="SAMPLE+COURTNEY+R" href="nameSearch.php?expand=1&amp;paysearchexpandclick=1&amp;lastName=SAMPLE&amp;firstName=COURTNEY+R#SAMPLE+COURTNEY+R">
<img src="images/plusbox.gif"></a></td><td> SAMPLE COURTNEY R <span><i>(1 hits)</i></span></td></tr>
</table></html>"""

CONFIRM = """<html><body>Your account will be billed <b>$0.25</b> for viewing the details of SAMPLE TRUSTEE PLLC (SUB TR).
<form><input type="submit" name="confirmed" value="Continue"></form></body></html>"""

ROWS = """<html><table><tr><td><span><B>Details</B></span></td><td><span><b>Date<br> B-P/Inst # </b></span></td>
<td><span><b>Type</b></span></td><td><span><b>Legal Description</b></span></td><td><span><b>Grantor/Debtor</b></span></td>
<td><span><b>Grantee/Secured Party</b></span></td><td><span><B>Cross-Refs</B></span></td><td><b>Image?</b></td></tr>
<tr><td><A href="viewDetails.php?instNum=26099001&amp;year=2026&amp;rName=&amp;rPage=%2326099001">Details</A></td>
<td><span> 12/15/2026<BR> </span><span> 10190-101 </span></td><td><span>AT&nbsp;</span></td><td><span>&nbsp;</span></td>
<td><div><span>EXAMPLE BANK NA </span><br><span>DOE JOHN </span><br>&nbsp;
<div><a href="viewDetails.php?instNum=26099001&amp;year=2026"><img src="images/plusbox.gif" /></a></div></div></td>
<td><div><span>SAMPLE TRUSTEE PLLC (SUB TR) </span><br>&nbsp;</div></td>
<td nowrap><span><A href="viewDetails.php?instNum=19012345&amp;year=2019&amp;rName=&amp;rPage=%2326099001"> TD- 7600-21</A></span></td>
<td><a href="#">View Image</a></td></tr>
</table></html>"""

DETAIL = """<html>Detail Information for Instrument #19012345 In Year 2019
<table><tr><td>File Date: 05/01/2019</td><td>File Time: 10:02 AM</td><td>Tax $</td><td>Trans $0.00</td><td>VERIFIED</td></tr>
<tr><td>Doc Type: TRUST DEED</td><td>Lien Amt $0</td><td>Mort $380000.00</td><td>IMAGE ON FILE</td></tr>
<tr><td>Book# 7600 &nbsp;&nbsp; Page# 21</td><td>File# 0</td><td>Instrument Date: 04/29/2019</td></tr></table>
<table><tr><td>Grantor(s)</td><td>Grantee(s)</td><td>Cross References</td></tr>
<tr><td><div>DOE JOHN <br />DOE JANE <br /></div></td><td><div>EXAMPLE BANK NA <br /></div></td>
<td><table><tr><td>Link</td><td>Inst #</td><td>Year</td><td>XRef Type</td><td>XRef Book</td><td>XRef Page</td></tr>
<tr><td><form action="viewDetails.php"><input type="hidden" name="instNum" value="26099001"></form></td>
<td>26099001</td><td>2026</td><td>AT</td><td>10190</td><td>101</td></tr></table></td></tr></table>
<table><tr><td>DISTRICT</td><td>ACRES</td><td>SUBDIVISION</td><td>LOT</td><td>SECTION</td><td>BLOCK</td></tr>
<tr><td>&nbsp;</td><td>&nbsp;</td><td>SAMPLE FARMS</td><td>12</td><td>A</td><td>&nbsp;</td></tr></table></html>"""

COUNTY_ROW = {"parcel_id": "090K A 01200 00010090K", "prop_stree": "12 MADE UP TRL", "owner1": "DOE JOHN L",
              "owner2": "DOE JANE S", "deed_book": "7600", "deed_page": "18", "total_valu": 400000,
              "own_street": "12 MADE UP TRL", "own_city": "FRANKLIN", "own_state": "TN", "own_zip": "37064"}
CITY_ROW = {"PARCEL_ID": "090K A 01200 00010090K", "LEG_DESCRI": "Subd SAMPLE FARMS SEC A PB 26 Pg 81 Lot 0012",
            "total_market": 640000}


class ParserTests(unittest.TestCase):
    def test_search_lists_names_and_hit_counts(self):
        self.assertTrue(signed_in(SEARCH))
        self.assertEqual(parse_names(SEARCH), [{"name": "SAMPLE TRUSTEE PLLC (SUB TR)", "hits": 3},
                                               {"name": "SAMPLE", "hits": 1}])
        self.assertIsNone(parse_names("<html>Please log in</html>"))

    def test_only_trustee_firms_are_opened(self):
        self.assertTrue(is_trustee_name("SAMPLE TRUSTEE PLLC (SUB TR)"))
        self.assertTrue(is_trustee_name("ALAW (SUC TR)"))
        self.assertFalse(is_trustee_name("WILSON COURTNEY R"))

    def test_confirmation_page_gives_the_charge(self):
        self.assertEqual(billed_rate(CONFIRM), 0.25)
        self.assertIsNone(billed_rate(ROWS))
        self.assertEqual(open_params("X", 0.25)["confirm_ppcrate"], "0.25")
        self.assertNotIn("confirmed", open_params("X"))

    def test_rows_and_trust_deed_reference(self):
        rows = parse_rows(ROWS)
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual((row["instrument"], row["recorded"], row["book"], row["page"], row["code"]),
                         ("26099001", "2026-12-15", "10190", "101", "AT"))
        self.assertEqual(row["grantors"], ["EXAMPLE BANK NA", "DOE JOHN"])
        self.assertEqual(row["grantees"], ["SAMPLE TRUSTEE PLLC (SUB TR)"])
        self.assertEqual(deed_of_trust_ref(row), {"instrument": "19012345", "year": "2019", "code": "TD",
                                                  "book": "7600", "page": "21"})

    def test_detail_page(self):
        dot = parse_detail(DETAIL)
        self.assertEqual((dot["instrument"], dot["doc_type"], dot["recorded"], dot["consideration"]),
                         ("19012345", "TRUST DEED", "2019-05-01", 380000.0))
        self.assertEqual((dot["book"], dot["page"], dot["subdivision"], dot["lot"], dot["section"], dot["block"]),
                         ("7600", "21", "SAMPLE FARMS", "12", "A", None))
        self.assertEqual(dot["grantors"], ["DOE JOHN", "DOE JANE"])
        self.assertEqual(dot["grantees"], ["EXAMPLE BANK NA"])
        self.assertEqual(dot["xrefs"][0]["code"], "AT")

    def test_form_token(self):
        self.assertEqual(csrf_token('<form><input type="hidden" name="csrf_token" value="abc"></form>'), "abc")
        self.assertIsNone(csrf_token("<form></form>"))


class ParcelTests(unittest.TestCase):
    DOT = {"book": "7600", "page": "21", "lot": "12", "subdivision": "SAMPLE FARMS"}

    def test_owner_filter(self):
        self.assertEqual(owner_where("DOE JOHN"), "owner1 LIKE 'DOE JOHN%' OR owner2 LIKE 'DOE JOHN%'")
        self.assertIsNone(owner_where("DOE"))
        self.assertIn("O''BRIEN", owner_where("O'BRIEN PAT"))

    def test_owner_and_legal(self):
        found = candidates([{"attributes": COUNTY_ROW}], ["DOE JOHN", "DOE JANE"])
        match = choose(found, [{"attributes": CITY_ROW}], {**self.DOT, "book": "1", "page": "1"})
        self.assertEqual((match["basis"], match["address"], match["total_appraisal"], match["prior_appraisal"]),
                         ("owner_and_legal", "12 MADE UP TRL, FRANKLIN, TN 37064", 640000.0, 400000.0))
        self.assertTrue(match["owner_is_borrower"])

    def test_owner_and_deed_outside_franklin_has_no_value(self):
        found = candidates([{"attributes": COUNTY_ROW}], ["DOE JOHN"])
        match = choose(found, [], self.DOT)
        self.assertEqual((match["basis"], match["total_appraisal"]), ("owner_and_deed", None))

    def test_name_alone_is_not_a_match(self):
        found = candidates([{"attributes": COUNTY_ROW}], ["DOE JOHN"])
        self.assertIsNone(choose(found, [], {**self.DOT, "book": "9999"}))
        self.assertIsNone(choose(found, [{"attributes": {**CITY_ROW, "LEG_DESCRI": "Subd OTHER PLACE Lot 0012"}}],
                                 {**self.DOT, "book": "9999"}))

    def test_another_owner_or_two_parcels_do_not_match(self):
        self.assertEqual(candidates([{"attributes": {**COUNTY_ROW, "owner1": "ROE RICHARD", "owner2": None}}], ["DOE JOHN"]), {})
        two = candidates([{"attributes": COUNTY_ROW},
                          {"attributes": {**COUNTY_ROW, "parcel_id": "X 2", "prop_stree": "14 MADE UP TRL"}}], ["DOE JOHN"])
        self.assertIsNone(choose(two, [], self.DOT))


def response(text):
    res = MagicMock()
    res.status_code, res.text = 200, text
    return res


class SpendTests(unittest.TestCase):
    def bot(self):
        bot = mod.TitleSearcherSubstituteTrusteeBot()
        bot.dry_run, bot.throttle_seconds, bot.spent = True, 0, 0.0
        return bot

    def test_cap_reads_the_environment(self):
        with patch.dict(os.environ, {"FALCO_TITLESEARCHER_MAX_SPEND_PER_RUN": ""}):
            self.assertEqual(mod.spend_cap(), 2.0)
        with patch.dict(os.environ, {"FALCO_TITLESEARCHER_MAX_SPEND_PER_RUN": "0.50"}):
            self.assertEqual(mod.spend_cap(), 0.5)
        with patch.dict(os.environ, {"FALCO_TITLESEARCHER_MAX_SPEND_PER_RUN": "lots"}):
            self.assertEqual(mod.spend_cap(), 0.0)

    def test_off_without_the_paid_switch(self):
        env = {"FALCO_TITLESEARCHER_ENABLED": "1", "FALCO_TITLESEARCHER_USERNAME": "u",
               "FALCO_TITLESEARCHER_PASSWORD": "p", "FALCO_PAID_DATA_ENABLED": "0"}
        with patch.dict(os.environ, env):
            self.assertFalse(mod.configured())
            self.assertEqual(mod.run()["status"], "off")
        with patch.dict(os.environ, {**env, "FALCO_PAID_DATA_ENABLED": "1"}):
            self.assertTrue(mod.configured())

    def test_names_already_staged_are_not_reopened(self):
        names = [{"name": "SAMPLE TRUSTEE PLLC (SUB TR)", "hits": 2}, {"name": "WILSON COURTNEY R", "hits": 1}]
        held = [{"trustees": ["SAMPLE TRUSTEE PLLC (SUB TR)"]}]
        self.assertEqual(mod.names_to_open(names, held), ["SAMPLE TRUSTEE PLLC (SUB TR)"])
        self.assertEqual(mod.names_to_open(names, held * 2), [])

    def test_open_confirms_once_and_counts_it(self):
        bot = self.bot()
        bot._request = MagicMock(side_effect=[response(CONFIRM), response(ROWS)])
        rows = bot._open("SAMPLE TRUSTEE PLLC (SUB TR)", cap=2.0)
        self.assertEqual(len(rows), 1)
        self.assertEqual(bot.spent, 0.25)
        self.assertEqual(bot._request.call_args_list[1].kwargs["params"]["confirmed"], "Continue")

    def test_open_refuses_over_the_cap_or_a_higher_price(self):
        bot = self.bot()
        bot.spent = 1.90
        bot._request = MagicMock(side_effect=[response(CONFIRM)])
        self.assertIsNone(bot._open("X LLC", cap=2.0))
        self.assertEqual((bot.spent, bot._request.call_count), (1.90, 1))
        bot = self.bot()
        bot._request = MagicMock(side_effect=[response(CONFIRM.replace("$0.25", "$2.00"))])
        self.assertIsNone(bot._open("X LLC", cap=5.0))
        self.assertEqual((bot.spent, bot._request.call_count), (0.0, 1))

    def test_run_stops_opening_at_the_cap(self):
        bot = self.bot()
        bot._today = lambda: TODAY
        opened = []
        bot._request = MagicMock(side_effect=lambda *a, **k: response(SEARCH))

        def fake_open(name, cap):
            opened.append(name)
            bot.spent += 0.25
            return []
        bot._open = fake_open
        with patch.dict(os.environ, {"FALCO_TITLESEARCHER_MAX_SPEND_PER_RUN": "0.50"}):
            self.assertEqual(bot._collect(), [])
        self.assertEqual(len(opened), 2)
        self.assertEqual(bot.spent, 0.5)


class LeadAndCardTests(unittest.TestCase):
    def lead(self, **parcel_over):
        bot = mod.TitleSearcherSubstituteTrusteeBot()
        row, dot = parse_rows(ROWS)[0], parse_detail(DETAIL)
        found = candidates([{"attributes": COUNTY_ROW}], ["DOE JOHN", "DOE JANE"])
        parcel = {**choose(found, [{"attributes": CITY_ROW}], dot), **parcel_over}
        return mod.build_lead(bot, row, dot, today=TODAY, parcel=parcel)

    def test_lead_carries_the_loan_and_the_owner_record(self):
        lead = self.lead()
        self.assertEqual((lead.county, lead.property_address, lead.full_name),
                         ("Williamson", "12 MADE UP TRL, FRANKLIN, TN 37064", "DOE JOHN"))
        self.assertEqual(lead.raw_payload["loan"]["original_amount"], 380000.0)
        self.assertEqual(lead.raw_payload["lenders"], ["EXAMPLE BANK NA"])
        match = lead.raw_payload["parcel_match"]
        self.assertEqual((match["parcel_id"], match["checked_on"]), ("090K A 01200 00010090K", "2026-12-31"))
        self.assertTrue(match["source_url"].startswith("https://publicmaps.franklintn.gov"))

    def card(self, lead, link=None):
        row = {"id": "row-1", "property_address": lead.property_address, "source_url": lead.source_url,
               "raw": lead.raw_payload}
        return davidson_card(row, link or {"status": "none"}, TODAY, ranked=True, place=WILLIAMSON)

    def test_early_filing_with_equity_goes_to_first_trace_with_its_own_sources(self):
        # $640,000 county value against a $380,000 loan from 2019.
        lead = self.lead()
        card = self.card(lead)
        self.assertEqual(card["route"], "first_trace_review")
        self.assertTrue(card["route_reason"].startswith("Early filing cleared for first trace before a sale date"))
        row = {"id": "row-1", "pipeline_lead_key": "k", "bot_source": mod.TitleSearcherSubstituteTrusteeBot.name,
               "county": "Williamson", "property_address": lead.property_address,
               "owner_name_records": "DOE JOHN; DOE JANE", "full_name": "DOE JOHN",
               "raw_payload": {**lead.raw_payload, "pilot_review": card}, "pilot_review": card}
        checked = check_row(row, {}, TODAY)
        self.assertEqual(checked["queue"], "trace_now", checked["reason"])
        thin = self.card(self.lead(total_appraisal=400000.0))
        self.assertEqual(thin["route"], "research_hold")
        self.assertIn("under the 30% needed", thin["route_reason"])
        self.assertEqual(card["county"], "williamson")
        text = repr(card)
        self.assertNotIn("Metro", text)
        self.assertNotIn("Davidson", text)
        self.assertIn("TitleSearcher", text)

    def test_no_current_value_holds(self):
        card = self.card(self.lead(total_appraisal=None))
        self.assertEqual(card["route"], "research_hold")
        self.assertIn("no sourced value", card["route_reason"])

    def test_advertised_sale_clears_first_trace_and_the_pretrace_check(self):
        link = {"status": "linked", "basis": "The notice names the borrower and the street", "notice_id": "N-1",
                "staging_id": "notice-1", "first_advertised": "2027-01-05", "appointment_recorded": "2026-12-15",
                "days_gained": 21, "sale_date": "2027-02-10"}
        lead = self.lead()
        card = self.card(lead, link)
        self.assertEqual(card["route"], "first_trace_review")
        row = {"id": "row-1", "pipeline_lead_key": "k", "bot_source": mod.TitleSearcherSubstituteTrusteeBot.name,
               "county": "Williamson", "property_address": lead.property_address,
               "owner_name_records": "DOE JOHN; DOE JANE", "full_name": "DOE JOHN",
               "raw_payload": {**lead.raw_payload, "pilot_review": card}, "pilot_review": card}
        checked = check_row(row, {}, TODAY)
        self.assertEqual(checked["queue"], "trace_now", checked["reason"])


if __name__ == "__main__":
    unittest.main()
