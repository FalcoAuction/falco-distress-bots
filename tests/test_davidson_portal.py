"""Tests for the Davidson County Register of Deeds portal parser and the
substitute trustee bot. No network. Fixtures copy the portal's markup
(2026-12-30) with made-up names and numbers.

    python -m unittest tests.test_davidson_portal -v
"""

from __future__ import annotations

import os
import sys
import unittest
from datetime import date
from pathlib import Path
from unittest.mock import Mock, patch

os.environ["NEXT_PUBLIC_SUPABASE_URL"] = ""
os.environ["SUPABASE_SERVICE_ROLE_KEY"] = ""
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.bots import davidson_substitute_trustee_bot as mod  # noqa: E402
from src.bots._davidson_parcel_match import (address_of, choose_by_deed, choose_by_legal, choose_by_owner,  # noqa: E402
                                             deed_where, legal_where, normalize_legal, owner_is_borrower, owner_where)
from src.bots._davidson_portal import (deed_of_trust_ref, detail_url, is_search_page, parse_detail,  # noqa: E402
                                       parse_results, search_form)
from src.bots.davidson_substitute_trustee_bot import (DavidsonSubstituteTrusteeBot, PortalUnavailable,  # noqa: E402
                                                      build_lead)

TD = 'style="border-top: 1px solid black; border-right: 1px solid black;"'


def result_row(inst, recorded, grantors, grantees, xrefs, desc=""):
    names = lambda items: "".join(f"\n {n}\n <br/><br/>" for n in items)  # noqa: E731
    links = "".join(f"<a href='javascript: loadDetailsScreen(\"{x.split('-')[0]}\")'>{x}</a><br>\n <br/>\n" for x in xrefs)
    click = f"onclick=\"loadDetailsScreen('{inst}');\""
    return (
        f'<tr id="{inst}" class="" style="vertical-align: top" onclick="changeBG(\'{inst}\');">\n'
        f' <td id="{inst}" style="vertical-align: top;" {click}>\n {inst}\n </td>\n'
        f' <td id="{inst}" {click} {TD}>\n {recorded}\n </td>\n'
        f' <td id="{inst}" {click} {TD}>{names(grantors)}\n </td>\n'
        f' <td id="{inst}" {click} {TD}>{names(grantees)}\n </td>\n'
        f' <td id="{inst}" {click} {TD}>\n APTSUBTR\n </td>\n'
        f' <td id="{inst}" {click} {TD}>\n {desc}\n </td>\n'
        f' <td {click} {TD}>\n </td>\n'
        f' <td class="" id="{inst}" {TD}>\n {links} </td>\n\n'
        f' <td {click} {TD}>\n </td>\n'
        f' <td id="{inst}" {TD}>\n <a href="view_image.php?key=/img/tn/davidson/2026/1214/{inst}.tif" target="_blank">PDF</a>\n'
        f' <br/>\n <a href="view_image.php?key=/img/tn/davidson/2026/1214/{inst}.tif&type=tif" target="_blank">TIFF</a>\n </td>\n </tr>\n'
    )


HEAD = (
    '<form id="davidson_form" method="post" action="content.php?123"></form>'
    '<table cellpadding="0" cellspacing="0" border="0" class="display" id="results" width="100%">\n <thead>\n <tr>\n'
    ' <th id="rc_verify" class="rc_verify">Record Info</th>\n <th id="rc_date">Rec. Date</th>\n <th>Grantor</th>\n'
    ' <th>Grantee</th>\n <th>Instrument Type</th>\n <th>Prop. Description</th>\n <th>Ext. Desc</th>\n'
    ' <th>Cross-References</th>\n <th>Consideration</th>\n <th>Image?</th>\n </tr>\n </thead>\n <tbody>\n'
)
FOOT = (' </tbody>\n <tfoot>\n <tr><th>Record Info</th><th>Rec. Date</th><th>Grantor</th><th>Grantee</th>'
        '<th>Instrument Type</th><th>Prop. Description</th><th>Ext. Desc</th><th>Cross-References</th>'
        '<th>Consideration</th><th>Image?</th></tr>\n </tfoot>\n</table>')
NBSP = "&nbsp;&nbsp;&nbsp;&nbsp;"
RESULTS = HEAD + "".join([
    result_row("202612140110001", "2026/12/14", ["DOE JANE Q", "DOE JOHN", "ACME SERVICING CORP ", "FIRST EXAMPLE BANK NA TRUSTEE "],
               ["SMITH ROBERT D", "SMITH LAW GROUP "], ["202411150080001-DOT"]),
    result_row("202612160110002", "2026/12/16", ["EXAMPLE MORTGAGE CORP ", "ROE RICHARD"], ["TRUSTEE FIRM PC "],
               ["202509240070002-DOTASSN", "202406180040002-DOT"]),
    result_row("202612290110003", "2026/12/29", ["EXAMPLE LOAN SERVICING LLC ", "POE MARY ANN"], ["LLG TRUSTEE LLC "],
               [], desc=f"{NBSP}D{NBSP}1200 SAMPLE STREET TOWNHOMES{NBSP}"),
]) + FOOT


def detail(inst="202411150080001", doc="DOT", recorded="11/15/2024", amount="322905",
           grantors=("DOE JANE Q", "DOE JOHN"), grantees=("EXAMPLE MORTGAGE INC ", "MERS INC ", "ROE MEGAN K TRUSTEE")):
    names = lambda items: "".join(f"\n {n}\n <br/>\n" for n in items)  # noqa: E731
    xref = lambda n, label, code, day: (  # noqa: E731
        f'<tr style=""><td><a href="javascript:loadDetailsScreenFrame({n})">{label}</a></td>'
        f'<td><a href="javascript:loadDetailsScreenFrame({n})">CR</a></td><td><a></a></td><td>\n </td>'
        f'<td><a href="javascript:loadDetailsScreenFrame({n})">{n}-{code}</a></td>'
        f'<td>\n <a href="javascript:loadDetailsScreenFrame({n})">\n {day}\n </a>\n </td></tr>')
    return (
        '<center><br/><table height="700px" border="1" width="80%"><tr><td valign="top">'
        '<table class="" cellpadding="5"><tr bgcolor="#CCCCCC"><td colspan="11">&nbsp;<span>Printed: 12/30/2026 03:02:23</span>'
        '<span>Page 1 of 1</span></td></tr>'
        '<tr style="font-weight:bold"><td>Index Status</td><td>Instrument Type</td><td>Recording Date</td>'
        '<td>Recording Time</td><td id="bookucc" class="bookucc">Book Code</td><td>Book</td><td>Prefix</td><td>Page</td>'
        '<td>Suffix</td><td>Instrument #</td><td>Consideration</td></tr>'
        f'<tr><td>Perm Indexed</td><td>\n {doc}\n </td><td>{recorded}</td><td>09:25:30 AM</td><td>CR</td><td></td><td></td>'
        f'<td>\n </td><td></td><td>{inst}</td><td>\n {amount}\n </td></tr></table>'
        '<table class=""><tr style="font-weight:bold"><td width="50%">Grantors</td><td width="50%">Grantees</td></tr>'
        f'<tr><td valign="top">{names(grantors)}</td><td valign="top">{names(grantees)}</td></tr></table>'
        '<table class=""><tr style="font-weight:bold"><td>Lot</td><td>Unit</td><td>Block</td><td>Subdivision</td>'
        '<td>Ext. Desc.</td><td>Acres</td><td>Parcel</td></tr>'
        '<tr><td>299</td><td></td><td></td><td>SAMPLE PARK SECTION 4</td><td>\n <br/>\n <br/>\n </td><td></td><td></td></tr></table>'
        '<table class=""><tr style="font-weight:bold"><td colspan="6">Public Remarks</td></tr></table>'
        '<table class=""><tr style="font-weight:bold"><td colspan="6">Cross-Ref Information</td></tr>'
        '<tr style="font-weight:bold"><td>Doc Type</td><td>Book Code</td><td>Book</td><td>Page</td><td>InstNum</td><td>Date</td></tr>'
        + xref("202602040000003", "DEED OF TRUST ASSIGNMENT", "DOTASSN", "02/04/2026")
        + xref("202612140110001", "APPOINTMENT OF SUBSTITUTE TRUSTEE", "APTSUBTR", "12/14/2026")
        + '</table><br/><b>Image On File</b>'
        f'<a href="view_image.php?key=/img/tn/davidson/2024/1115/{inst}.tif" target="_blank">Open in New Window</a>'
        '</td></tr></table></center>')


class ParserTest(unittest.TestCase):
    def test_results_rows(self):
        rows = parse_results(RESULTS)
        self.assertEqual([r["instrument"] for r in rows], ["202612140110001", "202612160110002", "202612290110003"])
        first = rows[0]
        self.assertEqual(first["recorded"], "2026-12-14")
        self.assertEqual(first["grantors"], ["DOE JANE Q", "DOE JOHN", "ACME SERVICING CORP", "FIRST EXAMPLE BANK NA TRUSTEE"])
        self.assertEqual(first["grantees"], ["SMITH ROBERT D", "SMITH LAW GROUP"])
        self.assertEqual(first["code"], "APTSUBTR")
        self.assertEqual(first["xrefs"], [{"instrument": "202411150080001", "code": "DOT"}])
        self.assertIsNone(first["description"])
        self.assertEqual(rows[2]["description"], "D 1200 SAMPLE STREET TOWNHOMES")
        self.assertEqual(rows[2]["xrefs"], [])

    def test_loan_reference_skips_assignments(self):
        rows = parse_results(RESULTS)
        self.assertEqual(deed_of_trust_ref(rows[1]), {"instrument": "202406180040002", "code": "DOT"})
        self.assertIsNone(deed_of_trust_ref(rows[2]))
        self.assertIsNone(deed_of_trust_ref({"xrefs": [{"instrument": "1234567", "code": "DOTASSN"}]}))

    def test_missing_table_and_page_check(self):
        self.assertEqual(parse_results("<html><body>Please log in</body></html>"), [])
        self.assertFalse(is_search_page("<html><body>Please log in</body></html>"))
        self.assertTrue(is_search_page(RESULTS))

    def test_detail(self):
        d = parse_detail(detail())
        self.assertEqual(d["instrument"], "202411150080001")
        self.assertEqual(d["doc_type"], "DOT")
        self.assertEqual(d["recorded"], "2024-11-15")
        self.assertEqual(d["consideration"], 322905.0)
        self.assertEqual(d["grantors"], ["DOE JANE Q", "DOE JOHN"])
        self.assertEqual(d["grantees"], ["EXAMPLE MORTGAGE INC", "MERS INC", "ROE MEGAN K TRUSTEE"])
        self.assertEqual((d["lot"], d["subdivision"], d["parcel_id"]), ("299", "SAMPLE PARK SECTION 4", None))
        self.assertEqual([x["code"] for x in d["xrefs"]], ["DOTASSN", "APTSUBTR"])
        self.assertEqual(d["xrefs"][0]["recorded"], "2026-02-04")

    def test_detail_of_an_unrelated_page_is_empty(self):
        d = parse_detail("<html><body>error</body></html>")
        self.assertIsNone(d["instrument"])
        self.assertEqual(d["grantors"], [])

    def test_search_form_matches_the_portal(self):
        form = dict(search_form("12/14/2026", "12/30/2026"))
        self.assertEqual(form["searchType"], "davidson")
        self.assertEqual(form["InstGroupSelect"], "DocType")
        self.assertEqual(form["instType[ALL]"], "ALL")   # without a group the portal answers 500
        self.assertEqual(form["instDocType[$k][APTSUBTR]"], "APTSUBTR")
        self.assertEqual(form["instDocType[$k][APTSUBTRMD]"], "APTSUBTRMD")
        self.assertEqual((form["start_date"], form["end_date"]), ("12/14/2026", "12/30/2026"))
        self.assertNotIn("view_image", detail_url("1234567"))


class LeadTest(unittest.TestCase):
    def setUp(self):
        self.bot = DavidsonSubstituteTrusteeBot()
        self.rows = parse_results(RESULTS)

    def test_lead_with_deed_of_trust(self):
        lead = build_lead(self.bot, self.rows[0], parse_detail(detail()), today=date(2026, 12, 30))
        self.assertEqual(lead.distress_type, "SUBSTITUTION_OF_TRUSTEE")
        self.assertEqual(lead.county, "Davidson")
        self.assertIsNone(lead.property_address)
        self.assertEqual(lead.full_name, "DOE JANE Q")
        self.assertEqual(lead.owner_name_records, "DOE JANE Q; DOE JOHN")
        raw = lead.raw_payload
        self.assertEqual(raw["lenders"], ["ACME SERVICING CORP", "FIRST EXAMPLE BANK NA TRUSTEE"])
        self.assertEqual(raw["party_basis"], "deed_of_trust")
        self.assertEqual(raw["loan"]["original_amount"], 322905.0)
        self.assertEqual(raw["loan"]["loan_date"], "2024-11-15")
        self.assertTrue(0 < lead.mortgage_balance < 322905)
        self.assertEqual(raw["subdivision"], "SAMPLE PARK SECTION 4")
        self.assertIn("lot 299, SAMPLE PARK SECTION 4", lead.admin_notes)
        self.assertNotIn("view_image", lead.source_url)
        self.assertEqual(lead.pipeline_lead_key, self.bot.make_lead_key(self.bot.name, "davidson|202612140110001"))

    def test_borrower_under_a_second_name_is_not_a_lender(self):
        row = {**self.rows[0], "grantors": ["DOE JANE Q", "SMITH JANE QUINN", "ACME SERVICING CORP"]}
        lead = build_lead(self.bot, row, parse_detail(detail()), today=date(2026, 12, 30))
        self.assertEqual(lead.raw_payload["borrowers"], ["DOE JANE Q", "SMITH JANE QUINN"])
        self.assertEqual(lead.raw_payload["lenders"], ["ACME SERVICING CORP"])

    def test_lead_without_deed_of_trust_uses_lender_words(self):
        lead = build_lead(self.bot, self.rows[2], None)
        self.assertEqual(lead.full_name, "POE MARY ANN")
        self.assertEqual(lead.raw_payload["lenders"], ["EXAMPLE LOAN SERVICING LLC"])
        self.assertIsNone(lead.mortgage_balance)
        self.assertIsNone(lead.raw_payload["loan"])
        self.assertIsNone(lead.raw_payload["dot_checked_at"])


def parcel(owner, legal, addr="2009 SAMPLE LN", apn="141050A52400CO", city="NASHVILLE", zip_code="37221"):
    return {"attributes": {"Owner": owner, "LegalDesc": legal, "PropAddr": addr, "PropCity": city, "PropZip": zip_code,
                           "APN": apn, "LUDesc": "SINGLE FAMILY", "TotlAppr": 546400.0, "OwnDate": 1727758800000}}


class ParcelMatchTest(unittest.TestCase):
    def test_both_sources_normalize_to_one_spelling(self):
        self.assertEqual(normalize_legal("LOT 1 VILLAGES OF RIVERWOOD PH 1, SEC 1 REV 1"),
                         normalize_legal("LOT 1 VILLAGES OF RIVERWOOD PHASE 1 SECTION 1 REVISION 1"))
        self.assertEqual(normalize_legal("UNIT A-301 RIVER PLANTATION COND. SEC. 3"),
                         normalize_legal("Unit A-301 River Plantation Condominiums Section 3"))

    def test_queries(self):
        self.assertEqual(legal_where("524", None, "AVONDALE PHASE 3 SECTION 1"), "LegalDesc LIKE 'LOT 524 AVONDALE%'")
        self.assertEqual(legal_where(None, "A-301", "RIVER PLANTATION"), "LegalDesc LIKE 'UNIT A-301 RIVER%'")
        self.assertIsNone(legal_where(None, None, "AVONDALE"))
        self.assertIsNone(legal_where("5", None, None))
        self.assertIsNone(legal_where("5' OR 1=1 --", None, "AVONDALE"))
        self.assertEqual(owner_where("O'BRIEN MARY%"), "Owner LIKE 'O''BRIEN, MARY%'")
        self.assertIsNone(owner_where("ACME"))

    def test_deed_instrument_is_the_strongest_key(self):
        xrefs = [{"instrument": "202602040000003", "code": "DOTASSN"}, {"instrument": "202410040077133", "code": "DEEDWARR"}]
        self.assertEqual(deed_where(xrefs), "OwnInstr LIKE '%-20241004 0077133'")
        self.assertIsNone(deed_where(xrefs[:1]))
        self.assertIsNone(deed_where([{"instrument": "LM6983", "code": "DEEDWARR"}]))
        one = [parcel("THIGPEN, JAMES AUSTIN", "E SIDE OF A ROAD WITH NO LOT")]
        self.assertEqual(choose_by_deed(one, ["THIGPEN JAMES AUSTIN"])["basis"], "deed_instrument")
        self.assertIsNone(choose_by_deed(one + [parcel("THIGPEN, JAMES AUSTIN", "LOT 2", "9 B ST", "A2")], ["THIGPEN JAMES AUSTIN"]))

    def test_condos_hyphens_and_companies(self):
        self.assertEqual(legal_where(None, "B", "508 36TH AVE NORTH"), "LegalDesc LIKE 'UNIT B 508%'")
        self.assertEqual(owner_where("LASSEN-GREENE CAROLINE"), "Owner LIKE 'LASSEN%GREENE%, CAROLINE%'")
        self.assertEqual(owner_where("RK JUNIOR CONTRACTING SERVICES LLC"), "Owner LIKE 'RK JUNIOR%'")
        self.assertTrue(owner_is_borrower("LASSEN - GREENE, CAROLINE", ["LASSEN-GREENE CAROLINE"]))
        self.assertTrue(owner_is_borrower("HVH HYDES, LLC", ["HVH HYDES LLC"]))
        self.assertTrue(owner_is_borrower("RK JUNIOR CONTRACTING SERVICING LLC", ["RK JUNIOR CONTRACTING SERVICES LLC"]))
        self.assertFalse(owner_is_borrower("RK SENIOR HOLDINGS LLC", ["RK JUNIOR CONTRACTING SERVICES LLC"]))
        m = choose_by_owner([parcel("LASSEN - GREENE, CAROLINE", "UNIT 148 LION'S HEAD COND.", "4487 SAMPLE PL 148")],
                            "LIONS HEAD CONDOMINIUM APARTMENTS", ["LASSEN-GREENE CAROLINE"])
        self.assertEqual(m["basis"], "owner_and_subdivision")

    def test_owner_names_compare_loosely_but_not_blindly(self):
        self.assertTrue(owner_is_borrower("JONES, TATKIA", ["JONES TATIKA"]))          # assessor typo, seen live
        self.assertTrue(owner_is_borrower("THIGPEN, JAMES AUSTIN", ["THIGPEN JAMES A"]))
        self.assertTrue(owner_is_borrower("DOE, JOHN & JANE", ["DOE JANE Q", "DOE JOHN"]))
        self.assertFalse(owner_is_borrower("JONES, MARCUS", ["JONES TATIKA"]))
        self.assertFalse(owner_is_borrower("RIVERWOOD HOMEOWNERS ASSOCIATION INC", ["JONES TATIKA"]))

    def test_exact_legal_description_wins_even_with_a_misspelled_owner(self):
        found = [parcel("WINE, ALLISON", "LOT 1 VILLAGES OF RIVERWOOD PH 2", "302 OTHER ALY", "A2"),
                 parcel("JONES, TATKIA", "LOT 1 VILLAGES OF RIVERWOOD PH 1, SEC 1 REV 1", "1010 SAMPLE BLVD", "A1", "HERMITAGE", "37076")]
        m = choose_by_legal(found, "1", None, "VILLAGES OF RIVERWOOD PHASE 1 SECTION 1 REVISION 1", ["JONES TATIKA"])
        self.assertEqual((m["basis"], m["address"], m["apn"]), ("legal_description", "1010 SAMPLE BLVD, HERMITAGE, TN 37076", "A1"))
        self.assertTrue(m["owner_is_borrower"])

    def test_exact_legal_with_a_new_owner_is_kept_and_flagged(self):
        m = choose_by_legal([parcel("BUYER, NEW", "LOT 524 AVONDALE PH 3 SEC 1")], "524", None, "AVONDALE PHASE 3 SECTION 1",
                            ["THIGPEN JAMES AUSTIN"])
        self.assertEqual(m["basis"], "legal_description")
        self.assertFalse(m["owner_is_borrower"])

    def test_lot_and_owner_when_the_wording_differs(self):
        found = [parcel("ROE, RICHARD", "LOT 7 AVONDALE PARK 2ND ADDN", "11 A ST", "A1"),
                 parcel("OTHER, PERSON", "LOT 7 AVONDALE PH 1", "12 B ST", "A2")]
        m = choose_by_legal(found, "7", None, "AVONDALE PK SECOND ADDITION", ["ROE RICHARD"])
        self.assertEqual((m["basis"], m["apn"]), ("lot_and_owner", "A1"))

    def test_no_guess_when_it_is_not_certain(self):
        two = [parcel("A, B", "LOT 7 AVONDALE PH 1", "11 A ST", "A1"), parcel("C, D", "LOT 7 AVONDALE PH 2", "12 B ST", "A2")]
        self.assertIsNone(choose_by_legal(two, "7", None, "AVONDALE ESTATES", ["ROE RICHARD"]))
        self.assertIsNone(choose_by_legal([], "7", None, "AVONDALE", ["ROE RICHARD"]))
        # A parcel with no house number is not an address.
        self.assertIsNone(choose_by_legal([parcel("ROE, RICHARD", "LOT 7 AVONDALE", "0 TINNIN RD")], "7", None, "AVONDALE", ["ROE RICHARD"]))
        self.assertIsNone(address_of({"PropAddr": "0 TINNIN RD"}))

    def test_owner_search_needs_the_subdivision_too(self):
        found = [parcel("ROE, RICHARD", "LOT 9 AVONDALE PH 3 SEC 1", "11 A ST", "A1"),
                 parcel("ROE, RICHARD", "LOT 2 SOMEWHERE ELSE", "12 B ST", "A2")]
        m = choose_by_owner(found, "AVONDALE PHASE 3", ["ROE RICHARD"])
        self.assertEqual((m["basis"], m["apn"]), ("owner_and_subdivision", "A1"))
        self.assertIsNone(choose_by_owner(found, None, ["ROE RICHARD"]))            # name alone is a guess
        self.assertIsNone(choose_by_owner(found[1:], "AVONDALE PHASE 3", ["ROE RICHARD"]))


def response(text="", payload=None, status=200):
    res = Mock(status_code=status, text=text)
    res.json = Mock(return_value=payload) if payload is not None else Mock(side_effect=ValueError)
    return res


ACCOUNT = [{"AccountID": "77", "UserName": "tester", "Password": "hashed-value", "FullName": "Test User",
            "ParentAccountID": None}]
ENV = {"FALCO_DAVIDSON_PORTAL_ENABLED": "1", "FALCO_DAVIDSON_PORTAL_USERNAME": "tester",
       "FALCO_DAVIDSON_PORTAL_PASSWORD": "not-a-real-password"}


class BotTest(unittest.TestCase):
    def bot(self, replies):
        bot = DavidsonSubstituteTrusteeBot()
        bot.throttle_seconds = 0
        bot.session = Mock()
        bot.session.request = Mock(side_effect=replies)
        bot._known = Mock(return_value=set())
        bot._today = lambda: date(2026, 12, 30)
        bot._parcels = Mock(return_value=[])   # parcel layer: nothing found
        return bot

    def test_off_without_the_switch(self):
        with patch.dict(os.environ, {"FALCO_DAVIDSON_PORTAL_ENABLED": ""}):
            bot = self.bot([])
            self.assertEqual(bot.run()["status"], "off")
            bot.session.request.assert_not_called()
        with patch.dict(os.environ, {**ENV, "FALCO_DAVIDSON_PORTAL_PASSWORD": ""}):
            self.assertEqual(DavidsonSubstituteTrusteeBot().run()["status"], "off")

    def test_full_run_reads_one_page_per_filing_and_signs_out(self):
        replies = [response(payload=ACCOUNT), response('"OK"'), response("<a>Log-Out</a>"), response("land"), response("frame"),
                   response(RESULTS),
                   response(detail(inst="202406180040002", grantors=("ROE RICHARD",))),   # 12/16 filing
                   response(detail()),                                                    # 12/14 filing
                   response('"continue"')]
        bot = self.bot(replies)
        with patch.dict(os.environ, ENV):
            leads = bot.scrape()
        self.assertEqual([l.raw_payload["instrument"] for l in leads],
                         ["202612290110003", "202612160110002", "202612140110001"])   # newest first
        self.assertEqual(leads[1].full_name, "ROE RICHARD")
        self.assertEqual(leads[2].raw_payload["loan"]["original_amount"], 322905.0)
        calls = bot.session.request.call_args_list
        self.assertEqual(len(calls), 9)
        self.assertEqual(calls[-1].kwargs["params"], {"action": "clearUser"})
        self.assertTrue(all("view_image" not in str(c) for c in calls))
        self.assertEqual(calls[1].kwargs["data"]["EndSession"], "false")
        # Empty account fields go as the word "null", as the portal's script sends them.
        self.assertEqual(calls[2].kwargs["params"]["ParentID"], "null")
        self.assertEqual(calls[2].kwargs["params"]["Escrow"], "null")

    def test_handoff_that_lands_on_the_sign_in_page_stops_the_run(self):
        bot = self.bot([response(payload=ACCOUNT), response('"OK"'), response("<input id='password'>"), response("")])
        with patch.dict(os.environ, ENV), self.assertRaises(PortalUnavailable):
            bot.scrape()
        self.assertEqual(bot.session.request.call_count, 4)   # no search was sent

    def test_address_comes_from_the_parcel_layer(self):
        replies = [response(payload=ACCOUNT), response('"OK"'), response("<a>Log-Out</a>"), response("land"), response("frame"),
                   response(HEAD + result_row("202612140110001", "2026/12/14", ["DOE JANE Q", "ACME BANK "], ["T LLC "],
                                              ["202411150080001-DOT"]) + FOOT),
                   response(detail()), response('"continue"')]
        bot = self.bot(replies)
        bot._parcels = Mock(return_value=[parcel("DOE, JANE Q", "LOT 299 SAMPLE PARK SEC 4")])
        with patch.dict(os.environ, ENV):
            lead = bot.scrape()[0]
        bot._parcels.assert_called_once_with("LegalDesc LIKE 'LOT 299 SAMPLE%'")   # no deed on this loan
        self.assertEqual(lead.property_address, "2009 SAMPLE LN, NASHVILLE, TN 37221")
        self.assertEqual(lead.raw_payload["parcel_match"]["basis"], "legal_description")
        self.assertEqual(lead.raw_payload["parcel_id"], "141050A52400CO")
        self.assertIn("legal description", lead.admin_notes)

    def test_no_parcel_falls_back_to_owner_search_then_stages_without_an_address(self):
        replies = [response(payload=ACCOUNT), response('"OK"'), response("<a>Log-Out</a>"), response("land"), response("frame"),
                   response(HEAD + result_row("202612140110001", "2026/12/14", ["DOE JANE Q", "ACME BANK "], ["T LLC "],
                                              ["202411150080001-DOT"]) + FOOT),
                   response(detail()), response('"continue"')]
        bot = self.bot(replies)
        with patch.dict(os.environ, ENV):
            lead = bot.scrape()[0]
        self.assertEqual([c.args[0] for c in bot._parcels.call_args_list],
                         ["LegalDesc LIKE 'LOT 299 SAMPLE%'", "Owner LIKE 'DOE, JANE%'"])
        self.assertIsNone(lead.property_address)
        self.assertIn("No certain parcel match", lead.admin_notes)

    def test_parcel_layer_down_leaves_the_filing_for_the_next_run(self):
        replies = [response(payload=ACCOUNT), response('"OK"'), response("<a>Log-Out</a>"), response("land"), response("frame"),
                   response(RESULTS), response(detail(inst="202406180040002", grantors=("ROE RICHARD",))), response('"continue"')]
        bot = self.bot(replies)
        bot._parcels = Mock(side_effect=PortalUnavailable("parcel layer: no answer"))
        with patch.dict(os.environ, ENV):
            leads = bot.scrape()
        # Only the filing with no deed of trust (nothing to look up) is staged.
        self.assertEqual([l.raw_payload["instrument"] for l in leads], ["202612290110003"])
        self.assertEqual(bot.session.request.call_args_list[-1].kwargs["params"], {"action": "clearUser"})

    def test_parcel_request_reads_the_layer(self):
        bot = self.bot([])
        del bot._parcels
        bot.fetch = Mock(return_value=response(payload={"features": [parcel("A, B", "LOT 1 X")]}))
        self.assertEqual(len(bot._parcels("LegalDesc LIKE 'LOT 1 X%'")), 1)
        self.assertIn("maps.nashville.gov", bot.fetch.call_args.args[0])
        bot.fetch = Mock(return_value=response(payload={"error": {"code": 400}}))
        with self.assertRaises(PortalUnavailable):
            bot._parcels("x")
        bot.fetch = Mock(return_value=None)
        with self.assertRaises(PortalUnavailable):
            bot._parcels("x")

    def test_known_filings_cost_no_detail_request(self):
        replies = [response(payload=ACCOUNT), response('"OK"'), response("<a>Log-Out</a>"), response("land"), response("frame"),
                   response(RESULTS), response('"continue"')]
        bot = self.bot(replies)
        bot._known = Mock(side_effect=lambda keys: set(keys))
        with patch.dict(os.environ, ENV):
            self.assertEqual(bot.scrape(), [])
        self.assertEqual(bot.session.request.call_count, 7)

    def test_user_signed_in_elsewhere_is_left_alone(self):
        bot = self.bot([response(payload=ACCOUNT), response('"CURRENTLY ACTIVE"')])
        with patch.dict(os.environ, ENV), self.assertRaises(PortalUnavailable):
            bot.scrape()
        # No EndSession=true and no sign-out: the other session is not ours to end.
        self.assertEqual(bot.session.request.call_count, 2)

    def test_bad_password_and_lost_session_fail_loudly_without_a_url(self):
        bot = self.bot([response(payload=False)])
        with patch.dict(os.environ, ENV), self.assertRaises(PortalUnavailable) as caught:
            bot.scrape()
        self.assertNotIn("http", str(caught.exception))
        replies = [response(payload=ACCOUNT), response('"OK"'), response("<a>Log-Out</a>"), response("land"), response("frame"),
                   response("<html>Please log in</html>"), response('"continue"')]
        bot = self.bot(replies)
        with patch.dict(os.environ, ENV), self.assertRaises(PortalUnavailable):
            bot.scrape()
        self.assertEqual(bot.session.request.call_args_list[-1].kwargs["params"], {"action": "clearUser"})

    def test_wrong_page_for_the_loan_is_not_used(self):
        replies = [response(payload=ACCOUNT), response('"OK"'), response("<a>Log-Out</a>"), response("land"), response("frame"),
                   response(HEAD + result_row("202612140110001", "2026/12/14", ["DOE JANE Q", "ACME BANK "], ["T LLC "],
                                              ["202411150080001-DOT"]) + FOOT),
                   response(detail(inst="999999999999999")), response('"continue"')]
        bot = self.bot(replies)
        with patch.dict(os.environ, ENV):
            lead = bot.scrape()[0]
        self.assertIsNone(lead.raw_payload["loan"])
        self.assertEqual(lead.raw_payload["party_basis"], "lender_words")

    def test_dry_run_writes_nothing(self):
        with patch.dict(os.environ, {"FALCO_DAVIDSON_PORTAL_ENABLED": ""}):
            self.assertEqual(mod.dry_run()["status"], "off")


if __name__ == "__main__":
    unittest.main()
