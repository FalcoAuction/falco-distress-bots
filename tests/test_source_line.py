"""The printed line kept beside a fact (invented records only)."""
import re
import unittest
from datetime import date, datetime, timezone

from src.bots import _source_line as sl
from src.bots import main_street_media_bot as msm
from src.bots import rubin_lublin_list
from src.bots import rubin_lublin_trustee_bot as rl
from src.bots._mackie_refresh import refresh_patch as mackie_patch
from tests.test_mackie_pdf import TITLE, parse
from tests.test_mackie_refresh import lead as mackie_lead, report, row as mackie_row
from tests.test_rubin_lublin_trustee import page

LISTING = ("01/22/2027", "26-09999", "12 Invented Way", "Portland", "37148", "Sumner")
NOTICE = ["SUBSTITUTE TRUSTEE'S SALE", "Filler wording. " * 60,
          "The sale will be held on January 21, 2027 at 10:00 AM at the courthouse door.",
          "More filler. " * 60, "Property address: 44 Invented Lane, Lebanon, TN 37087 Parcel 1", "Closing words. " * 60]


class SourceLineTests(unittest.TestCase):
    def test_limit_holds_and_the_match_survives(self):
        text = "alpha beta " * 200 + "January 21, 2027" + " gamma delta" * 200
        m = re.search(r"January 21, 2027", text)
        out = sl.excerpt(text, m.start(), m.end())
        self.assertLessEqual(len(out), sl.MAX_CHARS)
        self.assertIn("January 21, 2027", out)
        self.assertTrue(set(out.replace("January 21, 2027", "").split()) <= {"alpha", "beta", "gamma", "delta"}, "cut at a space")
        self.assertLessEqual(len(sl.excerpt("word " * 500)), sl.MAX_CHARS)

    def test_nothing_printed_stores_nothing(self):
        self.assertEqual(sl.lines(sale_date=None, listing=sl.line("  ", "2026-12-23")), {})

    def test_mackie_keeps_the_listing_and_not_the_footer(self):
        lead, = parse([TITLE, "1/7/2027 25-000487-671 204 Invented Bend Road Sumner HUBZU", "Gallatin TN 37066",
                       "Footer wording that is not part of the listing"])
        kept = lead.raw_payload[sl.KEY]["listing"]
        self.assertEqual(kept["excerpt"], "1/7/2027 25-000487-671 204 Invented Bend Road Sumner HUBZU Gallatin TN 37066")
        self.assertRegex(kept["read_on"], r"^\d{4}-\d{2}-\d{2}$")

    def test_mackie_refresh_replaces_an_old_line_and_never_keeps_a_stale_one(self):
        old = {"notice_tracking": {"source_line": {"excerpt": "12/3/2026 old line", "read_on": "2026-11-17"}}}
        fresh = mackie_lead()
        fresh.raw_payload[sl.KEY] = {"listing": {"excerpt": "1/14/2027 new line", "read_on": "2026-11-22"}}
        row = {**mackie_row(), "phone_metadata": old}
        self.assertEqual(mackie_patch(row, report(), fresh)["phone_metadata"]["notice_tracking"]["source_line"]["excerpt"], "1/14/2027 new line")
        self.assertNotIn("source_line", mackie_patch(row, report(), mackie_lead())["phone_metadata"]["notice_tracking"])

    def test_rubin_keeps_the_row_as_printed(self):
        read = datetime(2026, 12, 23, 12, tzinfo=timezone.utc)
        (lead,), _ = rl.leads_from(rubin_lublin_list.parse_rows(page(LISTING)), read)
        kept = lead.raw_payload[sl.KEY]["listing"]
        self.assertTrue(kept["excerpt"].startswith("01/22/2027 (9am - 7pm) | 26-09999 | 12 Invented Way | Portland"))
        self.assertEqual(kept["read_on"], "2026-12-23")
        stored = {"county": lead.county, "property_address": lead.property_address, "trustee_sale_date": "2026-12-18",
                  "phone_metadata": {"notice_tracking": {"published_sale_date": "2026-12-18"}}}
        patch = rl.refresh_patch(stored, lead, read.isoformat())
        self.assertEqual(patch["phone_metadata"]["notice_tracking"]["source_line"], kept)

    def test_main_street_keeps_the_words_behind_date_and_address(self):
        lead, = msm.MainStreetMediaBot()._leads("https://example.invalid/post/", "wilson", date(2026, 12, 2), 0, NOTICE)
        self.assertEqual(lead.trustee_sale_date, "2027-01-21")
        kept = lead.raw_payload[sl.KEY]
        self.assertIn("held on January 21, 2027 at 10:00", kept["sale_date"]["excerpt"])
        self.assertIn("44 Invented Lane, Lebanon, TN 37087", kept["property_address"]["excerpt"])
        self.assertTrue(all(len(v["excerpt"]) <= sl.MAX_CHARS for v in kept.values()))


if __name__ == "__main__":
    unittest.main()
