"""Lane tester: scoring core, verdict rules, readers against fake answers of
the recorded shape, and the two example specs. No network; every row invented."""
import copy
import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import date
from pathlib import Path
from unittest import mock
from urllib.parse import parse_qs, urlsplit

from src.bots.new_source import Reader
from src.lanes import readers, score, spec as lane_spec, tester

ROOT = Path(__file__).resolve().parents[1]
SPECS = ROOT / "src" / "lanes" / "specs"
FIXTURES = ROOT / "tests" / "fixtures" / "lanes"
TODAY = date(2026, 12, 25)
LAYER = "https://gis.example.test/arcgis/rest/services/Cases/FeatureServer/0"
DATASET = "https://data.example.test/resource/abcd-1234.json"


def make_spec(**over):
    base = {
        "name": "sample_lane", "title": "Sample lane",
        "feed": {"kind": "arcgis", "url": LAYER, "date_field": "Opened", "posted_field": "Posted",
                 "place_fields": ["Site"], "contact_fields": ["Owner"], "sample_cap": 300},
        "real_job": {"filters": [{"field": "Kind", "op": "eq", "value": "roof"}], "max_age_days": 90},
        "hand_checks": {"open_share": {"open": 8, "checked": 10, "source": "ten rows looked up"}},
        "market": {
            "payer": "a contractor", "payers_reachable": {"value": 6, "basis": "measured", "source": "six called"},
            "finder_pay_allowed": {"value": "yes", "source": "rule read"}, "payer_signed": True,
            "already_sold": {"value": "no", "source": "searched"}, "force": {"value": "yes", "source": "order with a date"},
        },
        "assumptions": {
            "job_size_usd": {"low": 15000, "base": 20000, "high": 30000, "basis": "measured", "source": "permits"},
            "share": {"low": 0.1, "base": 0.1, "high": 0.1, "basis": "measured", "source": "written"},
            "reach_rate": {"low": 0.4, "base": 0.5, "high": 0.6, "basis": "measured", "source": "calls"},
            "close_rate": {"low": 0.2, "base": 0.25, "high": 0.3, "basis": "measured", "source": "calls"},
        },
    }
    for key, value in over.items():
        if isinstance(value, dict) and isinstance(base.get(key), dict):
            base[key] = {**base[key], **value}
        else:
            base[key] = value
    return lane_spec.check(base)


def rows_for(per_month=12, real_every=2, owner_every=1, site=True):
    """Invented rows, the same number in each of the 13 months to TODAY."""
    out, n = [], 0
    for key in score.window(TODAY) + ["2026-12"]:
        for i in range(per_month):
            n += 1
            row = {"Opened": f"{key}-{1 + i % 20:02d}", "Posted": f"{key}-{4 + i % 20:02d}",
                   "Kind": "roof" if i % real_every == 0 else "weeds",
                   "Owner": f"Invented Owner {n}" if n % owner_every == 0 else ""}
            if site:
                row["Site"] = f"{100 + n} Fixture Way"
            out.append(row)
    return out


def card_for(spec, rows):
    return score.scorecard(spec, score.measure(score.local_pull(rows, spec, TODAY), spec, TODAY))


class Rows(unittest.TestCase):
    def test_dates(self):
        self.assertEqual(score.parse_day(1766664000000), date(2025, 12, 25))      # ArcGIS milliseconds
        self.assertEqual(score.parse_day("2026-03-04T10:00:00.000"), date(2026, 3, 4))
        self.assertEqual(score.parse_day("3/4/2026"), date(2026, 3, 4))
        self.assertIsNone(score.parse_day("soon"))
        self.assertIsNone(score.parse_day(None))

    def test_window_is_twelve_full_months(self):
        months = score.window(TODAY)
        self.assertEqual((months[0], months[-1], len(months)), ("2025-12", "2026-11", 12))
        self.assertEqual(score.next_month("2025-12"), date(2026, 1, 1))

    def test_filters(self):
        row = {"Kind": "Roof ", "Cost": "250,000", "Who": "", "Note": "tear off ROOF and deck"}
        yes = [{"field": "Kind", "op": "eq", "value": "roof"}, {"field": "Cost", "op": "gte", "value": 250000},
               {"field": "Who", "op": "blank"}, {"field": "Note", "op": "contains", "value": "roof"},
               {"field": "Kind", "op": "in", "value": ["ROOF", "siding"]}, {"field": "Kind", "op": "not_in", "value": ["weeds"]},
               {"field": "Note", "op": "not_blank"}, {"field": "Kind", "op": "ne", "value": "weeds"}]
        self.assertTrue(score.matches(row, yes))
        for no in ({"field": "Cost", "op": "lte", "value": 1000}, {"field": "Missing", "op": "gte", "value": 1},
                   {"field": "Who", "op": "not_blank"}, {"field": "Kind", "op": "eq", "value": "weeds"}):
            self.assertFalse(score.matches(row, [no]))


class Measurements(unittest.TestCase):
    def test_counts_shares_and_freshness(self):
        spec = make_spec()
        m = score.measure(score.local_pull(rows_for(owner_every=3), spec, TODAY), spec, TODAY)
        self.assertEqual(m["records_per_month"], 12)
        self.assertEqual(m["real_per_month"], 6)
        self.assertEqual(m["real_share"], 0.5)
        self.assertEqual(m["trend"]["label"], "flat")
        self.assertIsNone(m["seasonality"])
        self.assertEqual(m["address_share"], 1.0)
        self.assertEqual(m["contact_share"], 0.3333)     # real rows are the odd ones; a third of those have an owner
        self.assertEqual(m["duplicate_share"], 0.0)
        self.assertEqual(m["freshness_median_days"], 3)
        self.assertEqual(m["sample_size"], 72)

    def test_month_in_progress_is_not_counted(self):
        spec = make_spec()
        pull = score.local_pull(rows_for(), spec, TODAY)
        self.assertNotIn("2026-12", pull["monthly"])
        self.assertEqual(sum(pull["monthly"].values()), 144)
        self.assertGreater(pull["open_now"], 0)          # but its rows do count as fresh

    def test_trend_and_season(self):
        spec = make_spec()
        months = score.window(TODAY)
        pull = {"monthly": dict(zip(months, [2, 2, 2, 2, 2, 2, 2, 2, 2, 30, 30, 30])), "real_12m": 50, "open_now": 9, "sample": []}
        m = score.measure(pull, spec, TODAY)
        self.assertEqual(m["trend"]["label"], "rising")
        self.assertEqual(m["seasonality"]["months"], months[-3:])
        pull["monthly"] = dict(zip(months, [30] * 9 + [5, 5, 5]))
        self.assertEqual(score.measure(pull, spec, TODAY)["trend"]["label"], "falling")

    def test_duplicates_shrink_supply(self):
        spec = make_spec()
        rows = rows_for()
        for row in rows:
            row["Site"] = "100 Fixture Way" if row["Kind"] == "roof" and row["Opened"].endswith(("-01", "-03")) else row["Site"]
        m = score.measure(score.local_pull(rows, spec, TODAY), spec, TODAY)
        self.assertGreater(m["duplicate_share"], 0.3)
        self.assertLess(m["distinct_real_per_month"], m["real_per_month"])

    def test_missing_field_is_unknown_not_zero(self):
        spec = make_spec()
        m = score.measure(score.local_pull(rows_for(site=False), spec, TODAY), spec, TODAY)
        self.assertEqual(m["missing_fields"], ["Site"])
        self.assertIsNone(m["address_share"])
        self.assertIsNone(m["duplicate_share"])
        self.assertEqual(m["contact_share"], 1.0)


class Verdicts(unittest.TestCase):
    def verdict(self, rows=None, **over):
        return card_for(make_spec(**over), rows_for() if rows is None else rows)

    def test_build_when_everything_is_measured(self):
        card = self.verdict()
        # 6 a month x 12 x 0.8 open x 0.5 reached x 0.25 won x $20,000 x 0.1
        self.assertEqual(card["money_usd_per_year"]["base"], 14400)
        self.assertEqual((card["verdict"], card["killed_by"], card["blocks_build"]), ("build", [], []))
        self.assertEqual(card["weakest"]["why"], "thinnest pass")

    def test_one_assumed_money_input_blocks_build(self):
        for key in ("job_size_usd", "share", "reach_rate", "close_rate"):
            spec = make_spec()
            spec["assumptions"][key] = {**spec["assumptions"][key], "basis": "assumed"}
            card = card_for(spec, rows_for())
            self.assertEqual(card["verdict"], "test with 20 calls", key)
            self.assertIn("money", card["blocks_build"])

    def test_generous_guesses_alone_never_build(self):
        spec = make_spec(hand_checks={}, market={"payer_signed": False})
        for key in spec["assumptions"]:
            spec["assumptions"][key] = {"low": 1 if key != "job_size_usd" else 900000, "base": 1 if key != "job_size_usd" else 900000,
                                        "high": 1 if key != "job_size_usd" else 900000, "basis": "assumed", "source": "hope"}
        card = card_for(spec, rows_for())
        self.assertGreater(card["money_usd_per_year"]["worst"], 1_000_000)
        self.assertEqual(card["verdict"], "test with 20 calls")

    def test_unsigned_payer_or_unchecked_gate_blocks_build(self):
        self.assertIn("payer_signed", self.verdict(market={"payer_signed": False})["blocks_build"])
        self.assertEqual(self.verdict(market={"already_sold": {"value": "not_checked"}})["verdict"], "test with 20 calls")
        self.assertEqual(self.verdict(market={"force": {"value": "no"}})["verdict"], "test with 20 calls")
        few = self.verdict(hand_checks={"open_share": {"open": 5, "checked": 5, "source": "five rows"}})
        self.assertEqual((few["verdict"], few["weakest"]["key"]), ("test with 20 calls", "timing"))

    def test_kill_rules(self):
        cases = {
            "supply": dict(rows=rows_for(per_month=6, real_every=6)[:-6]),          # 1 a month, none fresh
            "timing": dict(hand_checks={"open_share": {"open": 2, "checked": 10, "source": "ten rows"}}),
            "edge": dict(market={"already_sold": {"value": "yes", "source": "a list seller"}}),
            "payers": dict(market={"finder_pay_allowed": {"value": "no", "source": "rule"}}),
            "size": dict(assumptions={"job_size_usd": {"low": 200, "base": 300, "high": 400, "basis": "assumed", "source": "published"}}),
            "reach": dict(rows=[{**r, "Site": "ZIP 00000", "Owner": ""} for r in rows_for()]),
        }
        for gate, kw in cases.items():
            card = self.verdict(**kw)
            self.assertEqual(card["verdict"], "kill", gate)
            self.assertIn(gate, card["killed_by"], gate)
        self.assertEqual(self.verdict(**cases["timing"])["weakest"]["key"], "timing")

    def test_three_of_ten_open_is_enough(self):
        card = self.verdict(hand_checks={"open_share": {"open": 3, "checked": 10, "source": "ten rows"}},
                            assumptions={"job_size_usd": {"low": 60000, "base": 60000, "high": 60000, "basis": "measured", "source": "permits"}})
        self.assertNotIn("timing", card["killed_by"])
        self.assertEqual(card["verdict"], "build")

    def test_money_kills_only_when_the_best_case_is_short(self):
        low = {"low": 0.01, "base": 0.02, "high": 0.03, "basis": "assumed", "source": "guess"}
        card = self.verdict(assumptions={"close_rate": low})
        self.assertEqual((card["verdict"], card["killed_by"]), ("kill", ["money"]))
        self.assertTrue(card["killed_on_guesses_only"])
        wide = {"low": 0.01, "base": 0.02, "high": 0.5, "basis": "assumed", "source": "guess"}
        card = self.verdict(assumptions={"close_rate": wide})
        self.assertEqual((card["verdict"], card["weakest"]["key"]), ("test with 20 calls", "money"))

    def test_recurring_work_passes_size(self):
        card = self.verdict(assumptions={
            "job_size_usd": {"low": 2000, "base": 2500, "high": 3000, "basis": "measured", "source": "invoices"},
            "recurring_usd_per_year": {"low": 3000, "base": 4000, "high": 5000, "basis": "measured", "source": "invoices"}})
        self.assertNotIn("size", card["killed_by"])
        self.assertTrue(next(g for g in card["questions"] if g["key"] == "size")["passes"])

    def test_summary_has_no_row_contents(self):
        card = self.verdict()
        text = score.summary_text(card, "2026-12-25", "Offline.")
        self.assertIn("VERDICT: BUILD", text)
        self.assertNotIn("Fixture Way", text)
        self.assertNotIn("Invented Owner", text)
        self.assertNotIn("\u2014", text)


class SpecChecks(unittest.TestCase):
    def test_rejects(self):
        good = make_spec()
        bad = [("name", "Bad Name"), ("feed", {**good["feed"], "kind": "scrape"}),
               ("feed", {**good["feed"], "date_field": "x; drop"}), ("feed", {**good["feed"], "sample_cap": 5000}),
               ("real_job", {"filters": [{"field": "Kind", "op": "like", "value": "x"}]}),
               ("real_job", {"filters": [{"field": "Kind' OR 1=1", "op": "eq", "value": "x"}]}),
               ("hand_checks", {"open_share": {"open": 9, "checked": 3}}),
               ("assumptions", {**good["assumptions"], "share": {"low": 0.5, "base": 0.2, "high": 0.9, "basis": "assumed"}}),
               ("assumptions", {**good["assumptions"], "share": {"low": 0.5, "base": 0.6, "high": 2, "basis": "assumed"}}),
               ("assumptions", {k: v for k, v in good["assumptions"].items() if k != "close_rate"}),
               ("assumptions", {**good["assumptions"], "close_rate": {"low": 0, "base": 0, "high": 0, "basis": "hoped"}})]
        for key, value in bad:
            with self.assertRaises(lane_spec.SpecError, msg=f"{key}={value}"):
                lane_spec.check({**copy.deepcopy(good), key: value})


class Answer:
    def __init__(self, body, status=200, headers=None):
        self.content = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.status_code, self.headers = status, headers or {}
        self.text = self.content.decode("utf-8", "replace")


class Site:
    """A session that answers from a function of the query and records what was asked."""

    def __init__(self, answer, robots=None):
        self.answer, self.robots, self.asked = answer, robots or Answer(b"", 404), []

    def get(self, url, **kwargs):
        if url.endswith("/robots.txt"):
            return self.robots
        query = {k: v[0] for k, v in parse_qs(urlsplit(url).query).items()}
        self.asked.append(query)
        found = self.answer(query)
        return found if isinstance(found, Answer) else Answer(found)


def reader(site):
    return Reader(site, sleep=lambda s: None)


class ArcGisReader(unittest.TestCase):
    def layer(self, total=230, error_on=None):
        def answer(q):
            if error_on and error_on in q.get("outFields", q.get("where", "")):
                return {"error": {"code": 400, "message": "Invalid field"}}
            if q.get("returnCountOnly") == "true":
                return {"count": 7 if "upper(Kind)" in q["where"] else 20}
            start, size = int(q["resultOffset"]), int(q["resultRecordCount"])
            batch = [{"attributes": {"Opened": 1764590400000 + i * 86400000, "Posted": 1764590400000 + (i + 2) * 86400000,
                                     "Site": f"{i} Fixture Way", "Owner": f"Invented Owner {i}", "Kind": "roof"}}
                     for i in range(start, min(start + size, total))]
            return {"features": batch, "exceededTransferLimit": start + size < total}
        return Site(answer)

    def test_counts_and_paged_sample(self):
        site, spec = self.layer(), make_spec()
        pull = readers.pull(spec, TODAY, ROOT, reader(site))
        self.assertEqual(pull["monthly"], {m: 20 for m in score.window(TODAY)})
        self.assertEqual((pull["real_12m"], pull["open_now"], len(pull["sample"])), (7, 7, 230))
        samples = [q for q in site.asked if "resultOffset" in q]
        self.assertEqual([q["resultOffset"] for q in samples], ["0", "100", "200"])
        self.assertTrue(all(q["returnGeometry"] == "false" and "*" not in q["outFields"] for q in samples))
        self.assertEqual(samples[0]["outFields"], "Opened,Posted,Site,Owner,Kind")
        self.assertIn("Opened >= DATE '2025-12-01' AND Opened < DATE '2026-12-01' AND upper(Kind) = 'ROOF'", samples[0]["where"])
        self.assertEqual(len(site.asked), 12 + 2 + 3)
        self.assertEqual(pull["requests"], len(site.asked) + 1)          # plus robots.txt

    def test_sample_stops_at_the_cap(self):
        site, spec = self.layer(total=5000), make_spec(feed={"sample_cap": 150})
        pull = readers.pull(spec, TODAY, ROOT, reader(site))
        self.assertEqual(len(pull["sample"]), 150)
        self.assertEqual([q["resultRecordCount"] for q in site.asked if "resultOffset" in q], ["100", "50"])

    def test_error_page_is_not_read(self):
        with self.assertRaisesRegex(readers.LaneReadError, "error \\(code 400\\)"):
            readers.pull(make_spec(), TODAY, ROOT, reader(Site(lambda q: {"error": {"code": 400, "message": "x"}})))
        with self.assertRaisesRegex(readers.LaneReadError, "did not answer JSON"):
            readers.pull(make_spec(), TODAY, ROOT, reader(Site(lambda q: Answer(b"<html>maintenance</html>"))))
        with self.assertRaisesRegex(readers.LaneReadError, "HTTP 500"):
            readers.pull(make_spec(), TODAY, ROOT, reader(Site(lambda q: Answer(b"", 500))))

    def test_missing_field_is_an_error_not_an_empty_lane(self):
        with self.assertRaisesRegex(readers.LaneReadError, "check the field names"):
            readers.pull(make_spec(), TODAY, ROOT, reader(self.layer(error_on="Owner")))

    def test_refusal_robots_and_stopped_sources_stop(self):
        with self.assertRaisesRegex(readers.LaneReadError, "refused"):
            readers.pull(make_spec(), TODAY, ROOT, reader(Site(lambda q: Answer(b"", 403))))
        closed = Site(lambda q: {"count": 1}, robots=Answer(b"User-agent: *\nDisallow: /arcgis/"))
        with self.assertRaisesRegex(readers.LaneReadError, "robots.txt closes"):
            readers.pull(make_spec(), TODAY, ROOT, reader(closed))
        self.assertEqual(closed.asked, [])
        stopped = Site(lambda q: {"count": 1})
        url = "https://www.tnpublicnotice.com/arcgis/rest/services/X/FeatureServer/0"
        with self.assertRaisesRegex(readers.LaneReadError, "stopped"):
            readers.pull(make_spec(feed={"url": url}), TODAY, ROOT, reader(stopped))
        self.assertEqual(stopped.asked, [])

    def test_request_budget(self):
        site = self.layer()
        with mock.patch.object(readers, "MAX_REQUESTS", 5):
            with self.assertRaisesRegex(readers.LaneReadError, "stay polite"):
                readers.pull(make_spec(), TODAY, ROOT, reader(site))
        self.assertEqual(len(site.asked), 4)


class SocrataReader(unittest.TestCase):
    def dataset(self, total=130):
        def answer(q):
            if "$group" in q:
                return [{"m": "2026-03-01T00:00:00.000", "n": "40"}, {"m": "2026-11-01T00:00:00.000", "n": "9"}]
            if q.get("$select", "").startswith("count"):
                return [{"n": "12"}]
            start, size = int(q["$offset"]), int(q["$limit"])
            return [{"Opened": "2026-11-02T00:00:00.000", "Site": f"{i} Fixture Way", "Kind": "roof"}
                    for i in range(start, min(start + size, total))]
        return Site(answer)

    def spec(self, **feed):
        return make_spec(feed={"kind": "socrata", "url": DATASET, "posted_field": None, **feed})

    def test_group_by_month_counts_and_paged_sample(self):
        site = self.dataset()
        pull = readers.pull(self.spec(), TODAY, ROOT, reader(site))
        self.assertEqual((pull["monthly"]["2026-03"], pull["monthly"]["2026-11"], pull["monthly"]["2026-04"]), (40, 9, 0))
        self.assertEqual((pull["real_12m"], pull["open_now"], len(pull["sample"])), (12, 12, 130))
        self.assertEqual(site.asked[0]["$select"], "date_trunc_ym(Opened) as m, count(*) as n")
        self.assertIn("Opened >= '2025-12-01T00:00:00' AND Opened < '2026-12-01T00:00:00'", site.asked[0]["$where"])
        self.assertEqual([q["$offset"] for q in site.asked if "$offset" in q], ["0", "100"])
        self.assertEqual(len(site.asked), 1 + 2 + 2)
        # The owner field is not in this dataset's rows: unknown, not zero.
        m = score.measure(pull, self.spec(), TODAY)
        self.assertEqual(m["missing_fields"], ["Owner"])
        self.assertIsNone(m["contact_share"])

    def test_error_page_is_not_read(self):
        bad = Site(lambda q: {"error": True, "message": "no such column"})
        with self.assertRaisesRegex(readers.LaneReadError, "answered an error"):
            readers.pull(self.spec(), TODAY, ROOT, reader(bad))
        with self.assertRaisesRegex(readers.LaneReadError, "HTTP 400"):
            readers.pull(self.spec(), TODAY, ROOT, reader(Site(lambda q: Answer({"error": True}, 400))))


class Filters(unittest.TestCase):
    def test_sql_quotes_values(self):
        sql = readers.where_filters([
            {"field": "Kind", "op": "eq", "value": "o'neil"}, {"field": "Cost", "op": "gte", "value": 250000},
            {"field": "Kind", "op": "in", "value": ["a", "b"]}, {"field": "Who", "op": "blank"},
            {"field": "Note", "op": "contains", "value": "roof"}, {"field": "Cost", "op": "eq", "value": 5}])
        self.assertEqual(sql, ["upper(Kind) = 'O''NEIL'", "Cost >= 250000", "upper(Kind) IN ('A', 'B')",
                               "(Who IS NULL OR Who = '')", "upper(Note) LIKE '%ROOF%'", "Cost = 5"])


class Command(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.out = Path(folder.name) / "report"
        patch = mock.patch.object(tester, "public_job", return_value=False)   # the tests run in a public job
        patch.start()
        self.addCleanup(patch.stop)
        self.lines = []

    def go(self, *argv, **kw):
        code = tester.run(list(argv), today=TODAY, say=self.lines.append, **kw)
        return code, "\n".join(self.lines)

    def card(self):
        return json.loads((self.out / "scorecard.json").read_text(encoding="utf-8"))

    def test_dropped_example_is_killed_for_the_reasons_it_was_dropped(self):
        code, text = self.go(str(SPECS / "plan_review_jobs.json"), "--out", str(self.out))
        card = self.card()
        self.assertEqual((code, card["verdict"]), (0, "kill"))
        # The hand test of 12/23: a service already sells it, and 0 of 48 jobs could be shown open.
        self.assertIn("timing", card["killed_by"])
        self.assertIn("edge", card["killed_by"])
        self.assertEqual(card["weakest"]["key"], "timing")
        self.assertFalse(card["killed_on_guesses_only"])
        m = card["measurements"]
        self.assertEqual(m["real_per_month"], 21.5)          # 129 filings in 180 days
        self.assertAlmostEqual(m["distinct_real_per_month"], 17.7, delta=0.4)   # 106 distinct jobs
        self.assertIn("VERDICT: KILL", text)

    def test_example_that_went_ahead_fails_the_money_floor(self):
        # The operator went ahead on this lane before the gate existed. With the
        # spec's placeholder share the tester disagrees, and says its only killing
        # number is a guess. The best case sits near the floor, so the real
        # written share decides between this and "test with 20 calls".
        code, text = self.go(str(SPECS / "code_repair_leads.json"), "--offline", str(FIXTURES / "code_repair_leads.csv"), "--out", str(self.out))
        card = self.card()
        self.assertEqual((code, card["verdict"], card["killed_by"]), (0, "kill", ["money"]))
        self.assertTrue(card["killed_on_guesses_only"])
        self.assertEqual(card["measurements"]["real_per_month"], 10.5)       # "about 10 worthwhile leads a month"
        self.assertLess(card["money_usd_per_year"]["best"], score.MONEY_MIN_USD)
        self.assertIn("Every killing number is a guess", text)

    def test_writes_three_files_and_keeps_rows_off_the_console(self):
        code, text = self.go(str(SPECS / "code_repair_leads.json"), "--offline", str(FIXTURES / "code_repair_leads.csv"), "--out", str(self.out))
        self.assertEqual(sorted(p.name for p in self.out.iterdir()), ["sample_rows.json", "scorecard.json", "summary.txt"])
        sample = json.loads((self.out / "sample_rows.json").read_text(encoding="utf-8"))
        self.assertEqual(len(sample), 126)
        self.assertIn("Invented Owner", json.dumps(sample))
        self.assertNotIn("Invented Owner", text)
        self.assertNotIn("Fixture Way", text)
        self.assertNotIn("Invented Owner", (self.out / "scorecard.json").read_text(encoding="utf-8"))

    def test_offline_never_touches_the_network(self):
        with mock.patch.object(readers, "Reader", side_effect=AssertionError("network")):
            code, _ = self.go(str(SPECS / "code_repair_leads.json"), "--offline", str(FIXTURES / "code_repair_leads.csv"), "--out", str(self.out))
        self.assertEqual(code, 0)

    def test_unread_feed_gives_no_verdict(self):
        refused = reader(Site(lambda q: {"count": 1}, robots=Answer(b"", 403)))
        code, text = self.go(str(SPECS / "code_repair_leads.json"), "--out", str(self.out), reader=refused)
        self.assertEqual(code, 3)
        self.assertIn("Feed not read on 2026-12-25", text)
        self.assertIn("No verdict.", text)
        self.assertNotIn("VERDICT", text)
        self.assertFalse(self.out.exists())

    def test_refuses_public_job_repo_folder_and_bad_spec(self):
        with mock.patch.object(tester, "public_job", return_value=True):
            self.assertEqual(self.go(str(SPECS / "plan_review_jobs.json"), "--out", str(self.out))[0], 2)
        code, text = self.go(str(SPECS / "plan_review_jobs.json"), "--out", str(ROOT / "out" / "lane"))
        self.assertEqual(code, 2)
        self.assertIn("inside the repository", text)
        bad = self.out.parent / "bad.json"
        bad.write_text("{not json", encoding="utf-8")
        self.assertEqual(self.go(str(bad), "--out", str(self.out))[0], 2)
        self.assertFalse(self.out.exists())

    def test_main_prints_through_print(self):
        buffer = io.StringIO()
        with redirect_stdout(buffer):
            code = tester.run([str(SPECS / "plan_review_jobs.json"), "--out", str(self.out)], today=TODAY)
        self.assertEqual(code, 0)
        self.assertIn("Report folder:", buffer.getvalue())


if __name__ == "__main__":
    unittest.main()
