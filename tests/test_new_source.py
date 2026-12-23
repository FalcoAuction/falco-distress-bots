"""new_source: closed sources stop, uncertain columns stay unmapped, and the
draft it writes runs. Invented people and addresses only; no network."""

import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from unittest import mock

from src.bots import _source_layout as sl
from src.bots import new_source as ns
from src.bots._alert import LAYOUT_CHANGED
from src.bots._base import BotBase

NOW = datetime(2026, 12, 23, 18, 0, tzinfo=timezone.utc)
TODAY = NOW.date()
REPO = Path(__file__).resolve().parents[1]
URL = "https://records.example.test/sales"
LAYER = "https://gis.example.test/arcgis/rest/services/Codes/FeatureServer/0"
COLUMNS = ("Case #", "Sale Date", "Address", "City", "Borrower", "Lender", "Date")


def grid(n=4, **over):
    rows = [[f"T-{i}", "01/15/2099", f"{i + 10} Invented Ln", "Sampleville", f"Exampleton Person {'ABCDEFGHIJ'[i % 10]}", "EXAMPLE BANK NA", "12/01/2026"] for i in range(n)]
    for row in rows:
        for column, value in over.items():
            row[COLUMNS.index(column)] = value
    return [list(COLUMNS)] + rows


def html(rows, extra=""):
    return ("<html><body><table>" + "".join("<tr>" + "".join(f"<td>{c}</td>" for c in r) + "</tr>" for r in rows) + f"</table>{extra}</body></html>").encode()


def layer_page(rows, more=False):
    names = ["ObjectId", "Request_Nbr", "Property_Address", "Status", "Date_Received"]
    return json.dumps({"fields": [{"name": n, "type": {"ObjectId": "esriFieldTypeOID", "Date_Received": "esriFieldTypeDate"}.get(n, "esriFieldTypeString")} for n in names],
                       "features": [{"attributes": dict(zip(names, r))} for r in rows], "exceededTransferLimit": more}).encode()


class Answer:
    def __init__(self, content=b"", status=200, headers=None):
        self.content, self.status_code, self.headers = content, status, headers or {}
        self.text = content.decode("utf-8", "replace")


class Site:
    """A session that serves fixed pages and records what was asked."""

    def __init__(self, page=b"", robots=Answer(status=404), pages=None):
        self.page, self.robots, self.pages, self.asked = page, robots, pages or {}, []

    def get(self, url, **kwargs):
        self.asked.append(url)
        if url.endswith("/robots.txt"):
            return self.robots
        found = self.pages.get(url, self.page)
        return found if isinstance(found, Answer) else Answer(found(url) if callable(found) else found)


class Case(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        # The unit tests themselves run in a public job.
        patch = mock.patch.object(ns, "public_job", return_value=False)
        patch.start()
        self.addCleanup(patch.stop)
        self.lines = []

    def go(self, site, *extra, source=URL, county="Wilson", kind="foreclosure"):
        args = ns._arguments([source, "--county", county, "--kind", kind, *extra])
        return ns.run(args, self.root, ns.Reader(site, sleep=lambda s: None), NOW, self.lines.append)

    def stops(self, site, words, *extra, **kw):
        with self.assertRaises(ns.Stop) as caught:
            self.go(site, *extra, **kw)
        self.assertIn(words, str(caught.exception))
        self.assertFalse((self.root / "src").exists())

    def files(self):
        return sorted(p.relative_to(self.root).as_posix() for p in self.root.rglob("*") if p.is_file() and "source_samples" not in p.parts)


class Access(Case):
    def test_a_stopped_source_is_never_asked(self):
        site = Site(html(grid()))
        self.stops(site, "was stopped on", source="https://www.tnpublicnotice.com/x")
        self.assertEqual(site.asked, [])

    def test_robots_closed_path_and_refused_robots(self):
        site = Site(html(grid()), Answer(b"User-agent: *\nDisallow: /sal*s\n"))
        self.stops(site, "robots.txt closes")
        self.assertEqual(len(site.asked), 1)
        self.stops(Site(html(grid()), Answer(status=403)), "refuses the shared agent")
        self.stops(Site(html(grid()), Answer(status=503)), "could not be read")

    def test_robots_rules(self):
        rules, delay = ns.robots_rules("User-agent: *\nDisallow: /\n\nUser-agent: FALCO-research\nCrawl-delay: 5\nDisallow: /a\nAllow: /a/open$\n")
        self.assertEqual(delay, 5.0)
        self.assertTrue(ns.robots_allows(rules, "https://x.test/b"))
        self.assertFalse(ns.robots_allows(rules, "https://x.test/a/b"))
        self.assertTrue(ns.robots_allows(rules, "https://x.test/a/open"))
        self.assertFalse(ns.robots_allows(rules, "https://x.test/a/open/more"))

    def test_refusal_login_captcha_and_redirect_to_a_stopped_site(self):
        self.stops(Site(Answer(status=403)), "HTTP 403")
        self.stops(Site(html(grid(), '<input name=p type="password">')), "login")
        self.stops(Site(html(grid(), '<div class="g-recaptcha"></div>')), "CAPTCHA")
        site = Site(Answer(status=302, headers={"Location": "https://www.tnpublicnotice.com/x"}))
        self.stops(site, "was stopped on")
        self.assertFalse(any("tnpublicnotice" in u for u in site.asked))
        login = json.dumps({"error": {"code": 499, "message": "Token Required"}}).encode()
        self.stops(Site(login), "login", source=LAYER, kind="code")

    def test_a_saved_file_does_not_get_around_access(self):
        saved = self.root / "saved.html"
        saved.write_bytes(html(grid()))
        self.stops(Site(robots=Answer(b"User-agent: *\nDisallow: /")), "robots.txt closes", "--source-url", URL, "--terms-reviewed", source=str(saved))

    def test_public_job_log(self):
        with mock.patch.object(ns, "public_job", return_value=True):
            self.stops(Site(html(grid())), "public")

    def test_terms_gate(self):
        site = Site(html(grid(), '<a href="/terms-of-use">Terms of Use</a>'))
        self.assertEqual(self.go(site), 3)
        self.assertEqual(self.files(), [])
        self.assertEqual(len(site.asked), 2)      # robots.txt and one sample
        out = "\n".join(self.lines)
        self.assertIn("https://records.example.test/terms-of-use", out)
        self.assertIn("--terms-reviewed", out)
        # The second run uses the saved sample and asks only for robots.txt.
        self.assertEqual(self.go(site, "--terms-reviewed"), 0)
        self.assertEqual(site.asked[2:], ["https://records.example.test/robots.txt"])


class Mapping(unittest.TestCase):
    def judge(self, name, values, kind="foreclosure"):
        return ns._judge(name, values, kind)

    def test_known_names_need_values_that_agree(self):
        self.assertEqual(self.judge("Property Address", ["12 Invented Ln", "14 Invented Ln"]).field, "property_address")
        wrong = self.judge("Address", ["Sampleville", "Testburg"])
        self.assertIsNone(wrong.field)
        self.assertIn("0%", wrong.reason)

    def test_unclear_and_other_party_columns_stay_out(self):
        for name in ("Date", "Name", "Defendant", "Grantor", "Lender", "Substitute Trustee", "Purchaser", "Mailing Address", "OwnAddr1", "Owner City", "ObjectId"):
            with self.subTest(name):
                self.assertIsNone(self.judge(name, ["12 Invented Ln", "Exampleton Mara"]).field)

    def test_a_lender_column_named_owner_is_not_the_owner(self):
        self.assertIsNone(self.judge("Owner", ["EXAMPLE BANK NA", "SAMPLE MORTGAGE LLC", "Testerly June"]).field)

    def test_a_code_source_has_no_sale_date(self):
        self.assertIsNone(self.judge("Sale Date", ["2026-01-01"], "code").field)

    def test_rivals_are_both_left_out(self):
        rows = [{"Address": "1 Invented Ln", "Location": "2 Invented Ln"}] * 3
        self.assertTrue(all(c.field is None for c in ns.propose(["Address", "Location"], rows, "code")))

    def test_overrides(self):
        cols = [ns.Column("A", "status", 0.9, "")]
        self.assertEqual(ns.apply_overrides(cols, ["status=", "lead_id=B"], ["A", "B"]), {"lead_id": "B"})
        for bad in ("nope=A", "status=C", "status"):
            with self.assertRaises(ns.Stop):
                ns.apply_overrides(cols, [bad], ["A", "B"])


class Reading(unittest.TestCase):
    def layout(self, **over):
        base = dict(format="html", columns=COLUMNS, kind="foreclosure", county="Wilson", row_range=(1, 50),
                    mapping={"lead_id": "Case #", "trustee_sale_date": "Sale Date", "property_address": "Address", "city": "City", "owner_name_records": "Borrower"})
        return sl.Layout(**{**base, **over})

    def build(self, rows, **over):
        lay = self.layout(**over)
        return sl.build(sl.read_rows(html(rows), lay), lay, "t", URL, BotBase.make_lead_key, TODAY)

    def test_moved_renamed_or_missing_columns_stop(self):
        moved = grid()
        moved[0][1], moved[0][2] = moved[0][2], moved[0][1]
        renamed = grid()
        renamed[0][0] = "File"
        for rows in (moved, renamed, [["nothing", "here"]]):
            with self.assertRaises(sl.LayoutChanged) as caught:
                sl.read_rows(html(rows), self.layout())
            self.assertRegex(str(caught.exception), r"columns changed")

    def test_the_source_watch_recognises_every_stop(self):
        class Draft(BotBase):
            name = "draft"
        for page in (html([["a", "b"], ["1", "2"]]), html(grid(60))):
            bot = Draft()
            bot.fetch = lambda url, page=page: Answer(page)
            with self.assertRaises(sl.LayoutChanged) as caught:
                sl.collect(bot, URL, self.layout())
            self.assertTrue(LAYOUT_CHANGED.search(f"{type(caught.exception).__name__}: {caught.exception}"))

    def test_guards(self):
        leads, counts = self.build(grid(3, Borrower="EXAMPLE BANK NA"))
        self.assertEqual([x.owner_name_records for x in leads], [None] * 3)
        self.assertEqual(counts["lender_not_staged_as_owner"], 3)
        self.assertEqual(self.build(grid(3, **{"Sale Date": "12/01/2026"}))[1]["past_sale_not_staged"], 3)
        self.assertEqual(self.build(grid(3, **{"Case #": "SAME"}))[1]["conflicting_id"], 1)
        self.assertEqual(self.build(grid(3, **{"Address": ""}))[1]["no_address"], 3)
        self.assertEqual(self.build(grid(3))[0][0].property_address, "10 Invented Ln, Sampleville, TN")

    def test_refused_and_failed_reads_raise(self):
        for answer in (None, Answer(status=403), Answer(status=500)):
            with self.assertRaises(RuntimeError):
                sl.fetch_all(lambda url: answer, URL, "html", "1=1", 10)

    def test_arcgis_reads_every_page_or_raises(self):
        rows = [[i, f"C-{i}", f"{i} Invented Ln", "OPEN", 1767225600000] for i in range(1, 6)]

        def serve(url):
            at = int(url.split("resultOffset=")[1].split("&")[0])
            return Answer(layer_page(rows[at:at + 2], at + 2 < 5))
        data = json.loads(sl.fetch_all(serve, LAYER, "arcgis", "1=1", 100))
        self.assertEqual([f["attributes"]["ObjectId"] for f in data["features"]], [1, 2, 3, 4, 5])
        self.assertEqual(sl.grids("arcgis", json.dumps(data).encode())[0][1][4], "2026-01-01")
        with self.assertRaises(RuntimeError):
            sl.fetch_all(serve, LAYER, "arcgis", "1=1", 3)
        with self.assertRaises(RuntimeError):
            sl.fetch_all(lambda u: Answer(b'{"error": {"code": 400}}'), LAYER, "arcgis", "1=1", 3)

    def test_dates(self):
        for given, want in (("1/5/2027", "2027-01-05"), ("January 5, 2027", "2027-01-05"), ("2027-01-05T00:00", "2027-01-05"), ("46027", "2026-01-05"), ("13/45/2027", None), ("soon", None)):
            self.assertEqual(sl.to_date(given), want)


class Drafts(Case):
    def source(self, fmt):
        lay = sl.Layout(fmt, COLUMNS, {}, "foreclosure", "Wilson", (0, 99))
        rows = [dict(zip(COLUMNS, r)) for r in grid(12)[1:]]
        return ns.make_fixture(lay, rows)

    def test_every_format_gives_a_draft_whose_own_test_passes(self):
        for fmt in ("html", "csv", "xlsx", "pdf", "json"):
            with self.subTest(fmt):
                self.lines.clear()
                name = f"draft_{fmt}"
                self.assertEqual(self.go(Site(self.source(fmt)), "--terms-reviewed", "--name", name), 0, self.lines)
                self.run_draft(name)
        rows = [[i, f"C-{i}", f"{i} Invented Ln", "OPEN", 1767225600000] for i in range(1, 9)]
        self.assertEqual(self.go(Site(layer_page(rows)), "--terms-reviewed", "--name", "draft_layer", "--keep", "Status=OPEN", source=LAYER, kind="code"), 0, self.lines)
        self.run_draft("draft_layer")
        self.assertEqual(self.go(Site(layer_page(rows)), "--terms-reviewed", "--name", "draft_parcels", "--map", "lead_id=Request_Nbr", source=LAYER, kind="parcels"), 0, self.lines)
        self.run_draft("draft_parcels")

    def run_draft(self, name):
        """Run the written test in its own process, with the draft added to the real package."""
        code = ("import sys, unittest, src.bots; src.bots.__path__.append(sys.argv[1] + '/src/bots'); sys.path.insert(0, sys.argv[1] + '/tests');"
                f"r = unittest.main(module='test_{name}_bot', argv=['x'], exit=False).result; sys.exit(not (r.wasSuccessful() and r.testsRun))")
        done = subprocess.run([sys.executable, "-c", code, str(self.root)], cwd=REPO, capture_output=True, text=True, env=dict(os.environ))
        self.assertEqual(done.returncode, 0, done.stderr[-1500:])

    def test_nothing_real_is_written_and_nothing_registered(self):
        registered = (REPO / "src/bots/_run_new.py").read_bytes()
        self.assertEqual(self.go(Site(html(grid())), "--terms-reviewed"), 0)
        self.assertEqual(self.files(), ["src/bots/wilson_foreclosure_bot.py", "tests/fixtures/new_source/wilson_foreclosure.html", "tests/test_wilson_foreclosure_bot.py"])
        written = "\n".join((self.root / f).read_text() for f in self.files())
        for real in ("Exampleton Person", "EXAMPLE BANK NA", "Sampleville\"", "T-0"):
            self.assertNotIn(real, written)
        said = "\n".join(self.lines)
        self.assertNotIn("Exampleton", said)
        self.assertNotIn("Invented", said)
        self.assertIn('("wilson_foreclosure", wilson_foreclosure_bot.run),', said)
        self.assertEqual((REPO / "src/bots/_run_new.py").read_bytes(), registered)
        with self.assertRaises(ns.Stop) as caught:
            self.go(Site(html(grid())), "--terms-reviewed")
        self.assertIn("not overwritten", str(caught.exception))

    def test_one_existing_file_blocks_all_three(self):
        there = self.root / "tests" / "test_wilson_foreclosure_bot.py"
        there.parent.mkdir(parents=True)
        there.write_text("mine")
        with self.assertRaises(ns.Stop):
            self.go(Site(html(grid())), "--terms-reviewed")
        self.assertEqual(self.files(), ["tests/test_wilson_foreclosure_bot.py"])
        self.assertEqual(there.read_text(), "mine")

    def test_column_names_cannot_become_code(self):
        rows = grid()
        rows[0][6] = '"""+__import__("os")+"""'
        self.assertEqual(self.go(Site(html(rows)), "--terms-reviewed", "--name", "draft_odd"), 0)
        self.run_draft("draft_odd")

    def test_no_id_column_writes_nothing(self):
        rows = [r[1:] for r in grid()]
        self.assertEqual(self.go(Site(html(rows)), "--terms-reviewed"), 2)
        self.assertEqual(self.files(), [])
        self.assertIn("No column for lead_id", "\n".join(self.lines))

    def test_row_problems_are_counted(self):
        rows = grid(5, **{"Sale Date": "12/01/2026", "Address": "Invented Ln"})
        self.go(Site(html(rows)))
        said = "\n".join(self.lines)
        self.assertIn("sale date already passed: 5 rows (100%)", said)
        found = ns.problems([dict(zip(COLUMNS, r)) for r in grid(2, Address="Lot 4", Borrower="EXAMPLE BANK NA")[1:]],
                            {"property_address": "Address", "owner_name_records": "Borrower"}, "foreclosure", date(2026, 12, 23))
        self.assertEqual(found, {"address without a house number": [1, 2], "lender or company in the owner column": [1, 2]})

    def test_formats_that_cannot_be_read_stop(self):
        for content, words in ((b"\xd0\xcf\x11\xe0 old", ".xls"), (b"PK\x03\x04junk", "archive"), (b"<html><p>loading</p></html>", "no table"), (b"{broken", "JSON")):
            self.stops(Site(content), words)

    def test_command_line_prints_the_reason(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(ns.main(["https://www.tnpublicnotice.com/x", "--county", "Wilson", "--kind", "foreclosure"]), 1)
        self.assertIn("STOPPED:", out.getvalue())


if __name__ == "__main__":
    unittest.main()
