"""hmda_enricher: a geocoder that does not answer is not "this address has no
census tract". Invented addresses; no request leaves the test."""
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from src.bots import _base
from src.bots import hmda_enricher_bot as hmda
from tests._fake_supabase import FakeClient

TRACT = "47037000100"


def lead(n):
    return {"id": f"lead{n}", "county": "Davidson", "property_address": f"{n} Testseed Lane, Nashville, TN 37000",
            "property_value": 300000, "raw_payload": {}, "mortgage_balance": None, "phone_metadata": {},
            "priority_score": 10, "owner_name_records": "ORLIN TESTBY", "full_name": None}


class Answer:
    def __init__(self, body, status=200):
        self.body, self.status_code = body, status

    def json(self):
        if isinstance(self.body, Exception):
            raise self.body
        return self.body


FOUND = Answer({"result": {"addressMatches": [{"geographies": {"Census Tracts": [{"GEOID": TRACT}]}}]}})
NO_MATCH = Answer({"result": {"addressMatches": []}})
NO_TRACT = Answer({"result": {"addressMatches": [{"geographies": {}}]}})
DOWN = OSError("refused")


def bot_with(answers):
    """A bot whose geocoder gives `answers` in order (an exception is raised)."""
    with patch.object(hmda, "CACHE_DIR", Path(tempfile.mkdtemp())):
        bot = hmda.HmdaEnricherBot()
    queue = list(answers)
    asked = []

    def get(url, **kwargs):
        asked.append(url)
        answer = queue.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer
    bot._session.get = get
    bot._sale_data = lambda *a, **k: {}
    bot._hmda = lambda *a, **k: []
    bot.asked = asked
    return bot


def run(answers, leads, health=()):
    bot = bot_with(answers)
    client = FakeClient(staging=leads)
    client.tables["bot_run_health"] = [dict(r) for r in health]
    reports = []
    bot._report_health = lambda **row: reports.append(row)
    with patch.object(hmda, "_supabase", return_value=client), patch.object(_base, "_supabase", return_value=None):
        result = bot.run()
    return bot, client, result, reports[-1]


class GeocodeTests(unittest.TestCase):
    def test_an_answer_and_a_failure_are_told_apart(self):
        for answer, tract, failed in [(FOUND, TRACT, False), (NO_MATCH, None, False), (NO_TRACT, None, False),
                                      (DOWN, None, True), (Answer({"errors": ["busy"]}, 500), None, True),
                                      (Answer({"errors": ["bad"]}), None, True), (Answer(ValueError("not json")), None, True),
                                      (Answer(["unexpected"]), None, True)]:
            with self.subTest(answer=getattr(answer, "body", answer)):
                bot = bot_with([answer])
                self.assertEqual(bot._geocode("1 Testseed Lane"), tract)
                self.assertEqual("1 Testseed Lane" in bot._geocode_unanswered, failed)
                self.assertEqual(bot._geocode_asked, 1)

    def test_a_failed_lookup_is_not_asked_again_in_the_run(self):
        bot = bot_with([DOWN])
        self.assertIsNone(bot._geocode("1 Testseed Lane"))
        self.assertIsNone(bot._geocode("1 Testseed Lane"))
        self.assertEqual((len(bot.asked), bot._geocode_asked, len(bot._geocode_unanswered)), (1, 1, 1))


class RunTests(unittest.TestCase):
    def test_every_lookup_failing_is_a_failed_run_that_names_the_source(self):
        _, client, result, health = run([DOWN, DOWN, DOWN], [lead(1), lead(2), lead(3)])
        self.assertEqual(result["status"], "failed")
        self.assertEqual((result["geocode_failed"], result["errors"], result["no_tract"]), (3, 3, 0))
        self.assertEqual(result["error"], "source_not_read: the Census geocoder answered none of 3 lookups.")
        self.assertEqual(health["status"], "failed")
        self.assertEqual(health["error_message"], result["error"])
        self.assertEqual(health["notes"], {"geocoder_asked": 3, "geocoder_not_read": 3})
        self.assertEqual(client.updates, [], "a lead was written")

    def test_a_total_outage_quotes_the_day_of_the_last_answer(self):
        ok = {"bot_source": "hmda_enricher", "status": "ok"}
        history = [{**ok, "started_at": "2026-12-20T09:00:00+00:00", "notes": {"geocoder_read_on": "2026-12-20"}},
                   {**ok, "started_at": "2026-12-22T09:00:00+00:00", "notes": {"geocoder_read_on": "2026-12-22", "geocoder_asked": 5}},
                   {**ok, "started_at": "2026-12-23T09:00:00+00:00", "notes": None},     # a run with no candidates
                   {"bot_source": "hmda_enricher", "status": "failed", "started_at": "2026-12-24T09:00:00+00:00",
                    "notes": {"geocoder_asked": 4, "geocoder_not_read": 4}},
                   {"bot_source": "other_bot", "status": "ok", "started_at": "2026-12-25T09:00:00+00:00",
                    "notes": {"geocoder_read_on": "2026-12-25"}}]
        _, _, result, _ = run([DOWN], [lead(1)], health=history)
        self.assertEqual(result["error"], "source_not_read: the Census geocoder answered none of 1 lookups. "
                                          "The Census geocoder has not been read since 2026-12-22.")

    def test_a_partial_outage_stays_ok_and_shows_in_the_counts(self):
        _, _, result, health = run([FOUND, DOWN, NO_MATCH, DOWN], [lead(1), lead(2), lead(3), lead(4)])
        self.assertEqual(result["status"], "ok")
        self.assertIsNone(result["error"])
        self.assertEqual((result["geocode_failed"], result["errors"], result["no_tract"], result["no_match"]), (2, 2, 1, 1))
        self.assertEqual((health["notes"]["geocoder_asked"], health["notes"]["geocoder_not_read"]), (4, 2))
        self.assertRegex(health["notes"]["geocoder_read_on"], r"^\d{4}-\d{2}-\d{2}$")

    def test_addresses_with_no_tract_are_still_an_ok_run(self):
        _, _, result, health = run([NO_MATCH, NO_TRACT], [lead(1), lead(2)])
        self.assertEqual((result["status"], result["no_tract"], result["errors"], result["geocode_failed"]), ("ok", 2, 0, 0))
        self.assertEqual(health["notes"]["geocoder_not_read"], 0)
        self.assertIn("geocoder_read_on", health["notes"])

    def test_a_run_with_nothing_to_look_up_is_ok_and_says_nothing_about_the_geocoder(self):
        bot, _, result, health = run([], [])
        self.assertEqual((result["status"], result["geocoder_asked"]), ("ok", 0))
        self.assertIsNone(health["notes"])
        self.assertEqual(bot.asked, [])


if __name__ == "__main__":
    unittest.main()
