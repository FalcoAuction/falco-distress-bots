"""A broken source becomes a private repair case, and a fix has to pass a gate.
Every page here is invented: the people, addresses and case numbers are made
up, and each is a marker that must never reach anything the tool shows."""
import base64
import contextlib
import gzip
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from src.bots import _alert, _page_shape as ps, _page_store as store, repair  # noqa: E402

# Planted in cells, links, attribute values, comments, scripts and JSON values.
MARKERS = ("Zebulon Markerfield", "Ottoline Markerby", "4417 Markerwood Loop", "88 Markerdale Court", "MRK-90001", "MRK-90002",
           "marker-href-value", "marker title value", "marker comment words", "markerScriptBody", "marker hidden value",
           "Marker page title", "Markerton")
HEAD = ["County", "Sale Date", "Case #", "Address", "Owner"]
ROWS = [["Markerton", "2027-06-02", "MRK-90001", "4417 Markerwood Loop", "Zebulon Markerfield"],
        ["Markerton", "2027-06-03", "MRK-90002", "88 Markerdale Court", "Ottoline Markerby"]]
URL = "https://source.test/sales"


def html(head=HEAD, rows=ROWS, body=None):
    table = ("<table class='sales' id='results'><thead><tr>" + "".join(f"<th>{h}</th>" for h in head) + "</tr></thead><tbody>"
             + "".join(f"<tr id='row-{90001 + n}' title='marker title value'>"
                       + "".join(f"<td><a href='/case/marker-href-value'>{c}</a></td>" for c in row) + "</tr>" for n, row in enumerate(rows))
             + "</tbody></table>")
    return ("<html><head><title>Marker page title</title><script>var markerScriptBody = 1;</script></head><body>"
            "<!-- marker comment words --><form method='post' action='/find?marker-href-value'>"
            "<input type='hidden' name='__STATE' value='marker hidden value'><input name='q' type='text'></form>"
            f"{table if body is None else body}</body></html>").encode()


def csv(head=HEAD, rows=ROWS):
    return "\n".join(",".join(line) for line in ([head] if head else []) + rows).encode()


def records(rows=ROWS):
    return [{"caseNumber": r[2], "saleDate": r[1], "owner": r[4], "property": {"address": r[3], "county": r[0]}} for r in rows]


def doc(value):
    return json.dumps(value).encode()


CODE = '''
COLUMNS = ("County", "Sale Date", "Case #", "Address", "Owner")
HEADERS = {"User-Agent": "x"}
def scrape(self, soup, data, os, re):
    table = soup.select_one("table.sales")
    for tr in table.find_all("tr", class_="sale"):
        tr.get("data-case")
    token = os.environ.get("NOT_A_PAGE_KEY")
    for item in data["results"]:
        item.get("saleDate"), item["caseNumber"]
    re.search(r"Sale\\s+Date", "x", re.I)
'''


class Shapes(unittest.TestCase):
    """Healthy and broken pairs, one for each cause the tool can name."""

    def setUp(self):
        self.out = []

    def tearDown(self):
        text = "\n".join(self.out).casefold()
        for marker in MARKERS:
            self.assertNotIn(marker.casefold(), text)

    def cause(self, old, new, rows=0, error="", found=(), status=200):
        known = ps.known_names(found)
        page = ps.read(new)
        before = ps.shape(ps.read(old), known, 200) if old is not None else None
        now = ps.shape(page, known | ps.header_names(before), status)
        entry = {"label": ps.page_label("GET", URL + "?case=MRK-90001"), "before": before, "now": now,
                 "counts": [ps.count(m, page, now) for m in found], "changed": ps.diff(before, now) if before else {}}
        key, evidence = ps.likely_cause([entry], {"rows": rows, "error": error, "gaps": 0}, found, healthy=before is not None)
        self.out.append(json.dumps([ps.public(entry), evidence]))
        self.changed, self.evidence = entry["changed"], " ".join(evidence)
        return key

    def test_header_renamed(self):
        renamed = ["Auction Date" if h == "Sale Date" else h for h in HEAD]
        self.assertEqual("renamed", self.cause(html(), html(renamed), error="KeyError"))
        self.assertEqual({"header_gone": ["Sale Date"], "header_new": ["Auction Date"]}, self.changed["table"])
        self.assertIn("Auction Date", self.evidence)
        self.assertEqual("renamed", self.cause(csv(), csv(renamed)))
        self.assertEqual("renamed", self.cause(html(), html(HEAD[::-1], [r[::-1] for r in ROWS])))

    def test_column_added_or_removed(self):
        self.assertEqual("columns", self.cause(html(), html(HEAD + ["Status"], [r + ["Open"] for r in ROWS])))
        self.assertEqual([5, 6], self.changed["table"]["columns"])
        self.assertEqual("columns", self.cause(csv(), csv(HEAD[:4], [r[:4] for r in ROWS])))
        self.assertIn("5 before, 4 now", self.evidence)

    def test_table_missing(self):
        cards = "".join(f"<div class='sale'><span>{' '.join(r)}</span></div>" for r in ROWS)
        self.assertEqual("table_missing", self.cause(html(), html(body=cards)))
        self.assertEqual([1, 0], self.changed["table_count"])
        self.assertIn("div.sale", " ".join(self.changed["elements"]["new"]))

    def test_page_now_needs_login(self):
        login = html(body="<form><input name='user'><input type='password' name='pw'></form>")
        self.assertEqual("login", self.cause(html(), login))
        self.assertEqual([0, 1], self.changed["password_fields"])
        self.assertEqual("login", self.cause(html(), html(), status=403))
        self.assertEqual("login", self.cause(None, login))
        self.assertEqual("login", self.cause(csv(), html(body="<div class='g-recaptcha'></div>")))

    def test_file_has_no_header_row(self):
        self.assertEqual("no_header", self.cause(csv(), csv(None)))
        self.assertEqual([True, False], self.changed["table"]["header_row"])
        self.assertNotIn("header_new", self.changed["table"])       # a data row is never shown as a header

    def test_json_key_moved(self):
        self.assertEqual("json_moved", self.cause(doc({"count": 2, "results": records()}), doc({"count": 2, "data": {"results": records()}})))
        self.assertIn("$.results[].caseNumber is now $.data.results[].caseNumber", self.evidence)
        renamed = [{("saleDay" if k == "saleDate" else k): v for k, v in r.items()} for r in records()]
        self.assertEqual("json_moved", self.cause(doc({"results": records()}), doc({"results": renamed})))
        self.assertEqual({"gone": ["$.results[].saleDate"], "new": ["$.results[].saleDay"]}, self.changed["keys"])

    def test_empty_but_unchanged_layout(self):
        self.assertEqual("empty", self.cause(html(), html(rows=[])))
        self.assertEqual("empty", self.cause(csv(), csv(rows=[])))
        # Keys under a list that is now empty are unknown, not gone.
        self.assertEqual("empty", self.cause(doc({"count": 2, "results": records()}), doc({"count": 0, "results": []})))

    def test_cannot_tell(self):
        self.assertEqual("unknown", self.cause(html(), html(), error="ValueError"))
        self.assertIn("same layout", self.evidence)
        self.assertIn("ValueError", self.evidence)
        self.assertEqual("unknown", self.cause(html(), html(rows=ROWS[:1]), rows=1))        # fewer rows alone is not a layout change
        self.assertFalse(ps.layout_changed(self.changed))
        self.assertEqual("unknown", self.cause(csv(), b""))
        self.assertEqual("unknown", self.cause(None, html(), rows=2))

    def test_without_a_healthy_page_the_code_is_the_yardstick(self):
        found = ps.mentions(CODE)
        renamed = ["Auction Date" if h == "Sale Date" else h for h in HEAD]
        self.assertEqual("renamed", self.cause(None, html(renamed), found=found))
        self.assertIn(ps.NO_HEALTHY, self.evidence)
        self.assertEqual("columns", self.cause(None, csv(HEAD[:4], [r[:4] for r in ROWS]), found=found))
        self.assertEqual("table_missing", self.cause(None, html(body="<div class='sale'>Zebulon Markerfield</div>"), found=found))
        self.assertEqual("no_header", self.cause(None, csv(None), found=found))
        self.assertEqual("json_moved", self.cause(None, doc({"results": [{"caseNumber": "MRK-90001", "saleDay": "x"}]}), found=found))
        self.assertEqual("empty", self.cause(None, html(rows=[]), found=found))
        # Code alone never explains a read that worked.
        self.assertEqual("unknown", self.cause(None, html(renamed), found=found, rows=2))

    def test_values_are_never_copied_out(self):
        keyed = {"parcels": {f"MRK-9000{n}": {"owner": "Zebulon Markerfield"} for n in range(1, 6)}, "Zebulon Markerfield 4417": 1}
        shape = ps.public(ps.shape(ps.read(doc(keyed))))
        self.assertEqual({"$", "$.*", "$.parcels", "$.parcels.*", "$.parcels.*.owner"}, set(shape["paths"]))
        headless = ps.public(ps.shape(ps.read(html(body="<table><tr><td>Zebulon Markerfield</td><td>Markerton</td></tr>"
                                                        "<tr><td>Ottoline Markerby</td><td>Markerton</td></tr></table>"))))
        self.assertIsNone(headless["tables"][0]["header"])
        marked = ps.public(ps.shape(ps.read(html(["Owner", "4417 Markerwood Loop", "2027-06-02"], []))))
        self.assertEqual(["Owner", "(not shown)", "(not shown)"], marked["tables"][0]["header"])
        self.assertEqual("GET source.test/case/*/view?id&page", ps.page_label("GET", "https://source.test/case/MRK-90001/view?page=2&id=MRK-90002"))
        self.out += [json.dumps(shape), json.dumps(headless), json.dumps(marked)]


class Mentions(unittest.TestCase):
    def test_what_the_code_names_is_read_from_its_literals(self):
        found = {(m["how"], m["text"]): m for m in ps.mentions(CODE)}
        for wanted in (("selector", "table.sales"), ("tag", "tr"), ("class", "sale"), ("key", "data-case"), ("key", "results"),
                       ("key", "saleDate"), ("key", "caseNumber"), ("column", "Sale Date"), ("regex", r"Sale\s+Date")):
            self.assertIn(wanted, found)
        self.assertNotIn(("key", "NOT_A_PAGE_KEY"), found)
        self.assertNotIn(("column", "User-Agent"), found)
        self.assertEqual([5], found[("selector", "table.sales")]["lines"])

    def test_counts_on_a_page(self):
        found = ps.mentions(CODE)
        page = ps.read(html())
        view = ps.shape(page, ps.known_names(found))
        got = {(m["how"], m["text"]): ps.count(m, page, view) for m in found}
        self.assertEqual((1, 3, 0, 1, 1), (got[("selector", "table.sales")], got[("tag", "tr")], got[("class", "sale")],
                                           got[("column", "Sale Date")], got[("regex", r"Sale\s+Date")]))
        data = ps.read(doc({"results": records()}))
        self.assertEqual(2, ps.count({"how": "key", "text": "saleDate"}, data, ps.shape(data)))
        self.assertIsNone(ps.count({"how": "selector", "text": "table.sales"}, data, ps.shape(data)))


SAMPLE_BOT = '''
from bs4 import BeautifulSoup

from ._base import BotBase, LeadPayload


class RepairSampleBot(BotBase):
    name = "repair_sample"
    throttle_seconds = 0

    def scrape(self):
        res = self.fetch("https://source.test/sales")
        table = BeautifulSoup(res.text, "html.parser").select_one("table.sales")
        head = [th.get_text(strip=True) for th in table.find_all("th")]
        leads = []
        for tr in table.select("tbody tr"):
            row = dict(zip(head, [td.get_text(strip=True) for td in tr.find_all("td")]))
            leads.append(LeadPayload(bot_source=self.name, pipeline_lead_key=self.make_lead_key(self.name, row["Case #"]),
                                     property_address=row["Address"], county=row["County"], owner_name_records=row["Owner"],
                                     trustee_sale_date=row["Sale Date"]))
        return leads
'''
READS = 'trustee_sale_date=row["Sale Date"]'
RENAMED = ["Auction Date" if h == "Sale Date" else h for h in HEAD]


class Command(unittest.TestCase):
    """The whole command, with the real replay child and a copy of the code that holds a sample bot."""

    @classmethod
    def setUpClass(cls):
        cls.code = Path(tempfile.mkdtemp(prefix="falco-repair-code-"))
        cls.addClassCleanup(shutil.rmtree, cls.code, True)
        shutil.copytree(ROOT / "src", cls.code / "src", ignore=shutil.ignore_patterns("__pycache__"))

    def setUp(self):
        self.temp = Path(tempfile.mkdtemp(prefix="falco-repair-test-"))
        self.addCleanup(shutil.rmtree, self.temp, True)
        self.bot = self.code / "src" / "bots" / "repair_sample_bot.py"
        self.bot.write_text(SAMPLE_BOT, encoding="utf-8")
        for patch in (mock.patch.object(store, "HOME", self.temp / "home"), mock.patch.dict(os.environ, {"GITHUB_ACTIONS": ""})):
            patch.start()
            self.addCleanup(patch.stop)

    def save(self, stamp, body, status=200):
        folder = store.HOME / "pages" / f"{stamp}-1"
        folder.mkdir(parents=True)
        entry = {"method": "GET", "url": URL, "status": status, "final_url": URL, "headers": {"Content-Type": "text/html; charset=utf-8"},
                 "content": base64.b64encode(body).decode("ascii")}
        (folder / f"{store.request_key('GET', URL, None, True)}-0000.json.gz").write_bytes(gzip.compress(json.dumps(entry).encode()))
        (folder / "bot-repair_sample").touch()

    def run_tool(self, *argv):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = repair.main(list(argv), root=self.code)
        for marker in MARKERS:
            self.assertNotIn(marker.casefold(), out.getvalue().casefold())
        return code, out.getvalue()

    def case(self):
        return sorted((store.HOME / "repair").iterdir())[-1]

    def test_a_case_is_written_and_a_fix_must_pass_the_gate(self):
        self.save("20261201T120000Z", html())
        self.save("20261220T120000Z", html(RENAMED))
        code, text = self.run_tool("repair_sample")
        self.assertEqual(0, code, text)
        self.assertIn("newest pages: saved 2026-12-20 12:00 UTC, 1 saved responses, 0 rows, 0.0 fields filled per row, stopped with KeyError", text)
        self.assertIn("last healthy pages: saved 2026-12-01 12:00 UTC, 1 saved responses, 2 rows", text)
        self.assertIn("shape: 1 pages compared, 1 changed", text)
        self.assertIn("likely cause: A header was renamed.", text)
        case = self.case()
        self.assertIn(str(case), text)

        written = {name: (case / name).read_text(encoding="utf-8") for name in
                   ("CASE.txt", "case.json", "structure_diff.json", "test_repair_repair_sample.py")}
        for name, body in written.items():
            for marker in MARKERS:
                self.assertNotIn(marker.casefold(), body.casefold(), name)
        self.assertIn("header no longer there: Sale Date", written["CASE.txt"])
        self.assertIn("new header: Auction Date", written["CASE.txt"])
        self.assertIn(f"line 20: {READS}", written["CASE.txt"])
        self.assertIn("python -m src.bots.replay --bot repair_sample --base origin/main --pages", written["CASE.txt"])
        self.assertIn("Never commit", written["CASE.txt"])
        self.assertIn("Never commit", written["test_repair_repair_sample.py"])
        saved = json.loads(written["case.json"])
        self.assertEqual(("renamed", 2, 0), (saved["cause"], saved["healthy"]["parsed"]["rows"], saved["newest"]["parsed"]["rows"]))
        self.assertTrue(saved["healthy"]["parsed"]["fields"]["trustee_sale_date"])
        diff = json.loads(written["structure_diff.json"])
        self.assertEqual(["Auction Date"], diff["pages"][0]["changed"]["table"]["header_new"])
        self.assertIn({"how": "key", "text": "Sale Date", "lines": [20], "before": 1, "now": 0}, diff["code_mentions"])
        # The pages are kept with the case, so it still replays after the 30 day cleanup.
        shutil.rmtree(store.HOME / "pages")

        code, text = self.run_tool("--check", "repair_sample")
        self.assertEqual(1, code, text)
        self.assertIn("newest pages: the parser stopped with KeyError", text)
        self.assertIn("FAILED. Do not run this bot live.", text)

        # A fix that stops the error but leaves the sale date empty and drops half the rows does not pass.
        self.bot.write_text(SAMPLE_BOT.replace(READS, 'trustee_sale_date=row.get("Sale Date")')
                            .replace("        return leads", "        return leads[:1]"), encoding="utf-8")
        code, text = self.run_tool("--check", "repair_sample")
        self.assertEqual(1, code, text)
        self.assertIn("newest pages: 1 fields that used to be filled are empty in every row: trustee_sale_date", text)
        self.assertIn("last healthy pages: 1 rows, 2 needed", text)
        self.assertNotIn("last healthy pages: 1 fields", text)

        self.bot.write_text(SAMPLE_BOT.replace(READS, 'trustee_sale_date=row.get("Sale Date") or row["Auction Date"]'), encoding="utf-8")
        code, text = self.run_tool("--check", "repair_sample")
        self.assertEqual(0, code, text)
        self.assertIn("PASSED", text)
        done = subprocess.run([sys.executable, str(case / "test_repair_repair_sample.py")], cwd=self.code, capture_output=True, text=True)
        self.assertEqual(0, done.returncode, done.stderr)

    def test_without_a_healthy_page_the_gate_is_never_green(self):
        self.save("20261220T120000Z", html(RENAMED))
        code, text = self.run_tool("repair_sample", "--out", str(self.temp / "my case"))
        self.assertEqual(0, code, text)
        self.assertIn("last healthy pages: none saved", text)
        self.assertIn("likely cause: A header was renamed.", text)
        self.assertIn(ps.NO_HEALTHY, (self.temp / "my case" / "CASE.txt").read_text(encoding="utf-8"))
        self.bot.write_text(SAMPLE_BOT.replace(READS, 'trustee_sale_date=row["Auction Date"]'), encoding="utf-8")
        code, text = self.run_tool("--check", "repair_sample", "--out", str(self.temp / "my case"), "--rows", "2")
        self.assertEqual(2, code, text)
        self.assertIn("NOT A COMPLETE CHECK: no healthy pages were saved", text)

    def test_what_fails_one_parser_run(self):
        good = {"rows": 40, "error": "", "gaps": 0, "refused": [], "fields": {"county": 40, "raw_payload.x": 3}}
        self.assertEqual([], repair.judge("newest pages", good, 32, ["county", "raw_payload.x"]))
        self.assertEqual(["newest pages: 31 rows, 32 needed"], repair.judge("newest pages", {**good, "rows": 31}, 32, []))
        self.assertEqual(3, len(repair.judge("x", {**good, "error": "KeyError", "gaps": 1, "refused": ["network"]}, 32, [])))
        self.assertEqual(1, len(repair.judge("x", {**good, "fields": {"county": 40}}, 32, ["county", "raw_payload.x"])))

    def test_refusals(self):
        with mock.patch.dict(os.environ, {"GITHUB_ACTIONS": "true"}), self.assertRaisesRegex(SystemExit, "public"):
            repair.main(["repair_sample"], root=self.code)
        with mock.patch.dict(os.environ, {"GITHUB_ACTIONS": "true"}), self.assertRaisesRegex(SystemExit, "public"):
            repair.main(["--check", "repair_sample"], root=self.code)
        with self.assertRaisesRegex(SystemExit, r"python -m src\.bots\.replay --bot repair_sample --capture"):
            repair.main(["repair_sample"], root=self.code)
        with self.assertRaisesRegex(SystemExit, "no bot named"):
            repair.main(["no_such_bot"], root=self.code)
        with self.assertRaisesRegex(SystemExit, "bot name"):
            repair.main(["../x"], root=self.code)
        with self.assertRaisesRegex(SystemExit, "--set"):
            repair.main(["repair_sample", "--set", "SUPABASE_SERVICE_ROLE_KEY=x"], root=self.code)
        with self.assertRaisesRegex(SystemExit, "no repair case"):
            repair.main(["--check", "repair_sample"], root=self.code)
        self.save("20261220T120000Z", html())
        with self.assertRaisesRegex(SystemExit, "not ignored by git"):
            repair.main(["brock_scott_trustee", "--pages", str(store.captures()[0]), "--out", str(ROOT / "tests" / "repair-case")], root=ROOT)
        self.assertFalse((ROOT / "tests" / "repair-case").exists())
        self.assertFalse((self.temp / "home" / "repair").exists())

    def test_the_default_folder_is_one_git_ignores(self):
        self.assertTrue(repair.outside_git(ROOT / "data" / "page_replay" / "repair" / "x", ROOT))
        self.assertTrue(repair.outside_git(self.temp / "x", ROOT))
        self.assertFalse(repair.outside_git(ROOT / "tests" / "x", ROOT))


class AlertLine(unittest.TestCase):
    def test_broken_source_alerts_name_the_command(self):
        alerts = {"layout_changed": ["roll: layout_changed: columns missing: X"], "volume_drop": ["court: read 8 then 8 before it; normally about 100"],
                  "failed_twice": ["other: boom"], "silent": ["quiet: no runs in 30d"]}
        lines = _alert.format_report(alerts, None, datetime(2026, 12, 25, tzinfo=timezone.utc)).splitlines()
        at = lines.index("  - roll: layout_changed: columns missing: X")
        self.assertEqual("    to build a repair case on your own machine: python -m src.bots.repair roll", lines[at + 1])
        self.assertEqual("    to build a repair case on your own machine: python -m src.bots.repair court",
                         lines[lines.index("  - court: read 8 then 8 before it; normally about 100") + 1])
        self.assertEqual(2, sum("src.bots.repair" in line for line in lines))
        # The line is in the report only: what is recorded and compared day to day is unchanged.
        self.assertEqual([], _alert.new_alerts(alerts, alerts))


if __name__ == "__main__":
    unittest.main()
