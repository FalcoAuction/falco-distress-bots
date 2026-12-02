"""County-specific DOR roll vintage selection, using synthetic ZIPs."""
import csv
import io
import logging
import sqlite3
import tempfile
import unittest
import zipfile
from contextlib import closing
from pathlib import Path
from unittest.mock import Mock, patch

from src.bots import _fl_roll as roll


def metadata(county, number, year=2026, phase="F", kind="NAL"):
    label = "Final" if phase == "F" else "Preliminary"
    name = f"{county} {number} {label} {kind} {year}.zip"
    return {"Name": name, "ServerRelativeUrl": "/files/" + name,
            "TimeLastModified": f"{year}-{'10' if phase == 'F' else '07'}-01T00:00:00Z"}


def archive(number, marker):
    data = io.StringIO()
    writer = csv.DictWriter(data, fieldnames=["CO_NO", "PARCEL_ID", "OWN_NAME", "JV", "PHY_ADDR1"])
    writer.writeheader()
    writer.writerow({"CO_NO": number, "PARCEL_ID": marker, "OWN_NAME": "EXAMPLE OWNER", "JV": "100000", "PHY_ADDR1": "1 EXAMPLE ST"})
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as z:
        z.writestr("roll.csv", data.getvalue())
    return out.getvalue()


class RollFallbackTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.data_patch = patch.object(roll, "DATA_DIR", self.tmp.name)
        self.data_patch.start()
        self.addCleanup(self.data_patch.stop)
        self.county_patch = patch.dict(roll.TARGET_COUNTIES, {"desoto": 24, "hardee": 35})
        self.county_patch.start()
        self.addCleanup(self.county_patch.stop)
        self.log = logging.getLogger("test-roll-fallback")
        self.listings = {}
        self.calls = []
        self.downloads = []
        self.fail_download = False
        self.session = Mock()
        self.session.get.side_effect = self.download

    def download(self, url, **kwargs):
        self.downloads.append(url)
        number = 24 if "DeSoto" in url else 35
        response = Mock(status_code=403 if self.fail_download else 200)
        response.iter_content.return_value = [archive(number, url.rsplit("/", 1)[-1])]
        return response

    def listing(self, session, kind, year, phase="F"):
        self.calls.append((kind, year, phase))
        value = self.listings.get((kind, year, phase), [])
        if isinstance(value, Exception):
            raise value
        return value

    def run_refresh(self, counties=("desoto", "hardee")):
        with patch.object(roll, "list_files", side_effect=self.listing):
            result = roll.open_roll(self.session, self.log, 2026, counties=counties)
        if result:
            result.db.close()

    def source_names(self):
        with closing(sqlite3.connect(Path(self.tmp.name) / "roll.sqlite")) as db:
            return dict(db.execute("SELECT co_no, name FROM source WHERE kind='NAL'"))

    def test_missing_county_uses_preliminary_without_replacing_final_county(self):
        self.listings["NAL", 2026, "F"] = [metadata("Hardee", 35)]
        self.listings["NAL", 2026, "P"] = [metadata("DeSoto", 24, phase="P"), metadata("Hardee", 35, phase="P")]
        self.run_refresh()
        names = self.source_names()
        self.assertEqual(names[35], "Hardee 35 Final NAL 2026.zip")
        self.assertEqual(names[24], "DeSoto 24 Preliminary NAL 2026.zip")
        self.assertEqual(len(self.downloads), 2)
        self.assertEqual([c for c in self.calls if c[0] == "NAL"], [("NAL", 2026, "F"), ("NAL", 2026, "P")])

    def test_preliminary_upgrades_to_final_and_unchanged_skips_download(self):
        self.listings["NAL", 2026, "P"] = [metadata("DeSoto", 24, phase="P")]
        self.run_refresh(("desoto",))
        self.listings["NAL", 2026, "F"] = [metadata("DeSoto", 24)]
        self.run_refresh(("desoto",))
        self.assertEqual(self.source_names()[24], "DeSoto 24 Final NAL 2026.zip")
        self.assertEqual(len(self.downloads), 2)
        self.run_refresh(("desoto",))
        self.assertEqual(len(self.downloads), 2)

    def test_previous_final_precedes_previous_preliminary(self):
        self.listings["NAL", 2025, "F"] = [metadata("DeSoto", 24, year=2025)]
        self.listings["NAL", 2025, "P"] = [metadata("Hardee", 35, year=2025, phase="P")]
        self.run_refresh()
        names = self.source_names()
        self.assertEqual(names[24], "DeSoto 24 Final NAL 2025.zip")
        self.assertEqual(names[35], "Hardee 35 Preliminary NAL 2025.zip")

    def test_listing_failure_keeps_newer_cache_and_no_lower_priority_request(self):
        self.listings["NAL", 2026, "F"] = [metadata("DeSoto", 24)]
        self.run_refresh(("desoto",))
        self.listings["NAL", 2026, "F"] = OSError("permission/network unavailable")
        self.listings["NAL", 2025, "F"] = [metadata("DeSoto", 24, year=2025)]
        self.calls.clear()
        self.run_refresh(("desoto",))
        self.assertEqual(self.source_names()[24], "DeSoto 24 Final NAL 2026.zip")
        self.assertEqual(len(self.downloads), 1)
        self.assertEqual([c for c in self.calls if c[0] == "NAL"], [("NAL", 2026, "F")])

    def test_download_denied_keeps_cached_preliminary(self):
        self.listings["NAL", 2026, "P"] = [metadata("DeSoto", 24, phase="P")]
        self.run_refresh(("desoto",))
        self.listings["NAL", 2026, "F"] = [metadata("DeSoto", 24)]
        self.fail_download = True
        self.run_refresh(("desoto",))
        self.assertEqual(self.source_names()[24], "DeSoto 24 Preliminary NAL 2026.zip")

    def test_year_takes_priority_over_final_phase(self):
        self.listings["NAL", 2026, "P"] = [metadata("DeSoto", 24, phase="P")]
        self.listings["NAL", 2025, "F"] = [metadata("DeSoto", 24, year=2025)]
        self.run_refresh(("desoto",))
        self.assertEqual(self.source_names()[24], "DeSoto 24 Preliminary NAL 2026.zip")
        self.assertNotIn(("NAL", 2025, "F"), self.calls)

    def test_list_files_default_final_and_optional_preliminary_preserve_headers(self):
        session = Mock()
        session.get.return_value = Mock(status_code=200)
        session.get.return_value.json.return_value = {"value": [metadata("DeSoto", 24)]}
        roll.list_files(session, "NAL", 2026)
        self.assertIn("2026F", session.get.call_args.args[0])
        roll.list_files(session, "NAL", 2026, phase="P")
        self.assertIn("2026P", session.get.call_args.args[0])
        self.assertEqual(session.get.call_args.kwargs["headers"], {"Accept": "application/json;odata=nometadata"})
        session.get.return_value.status_code = 403
        self.assertEqual(roll.list_files(session, "NAL", 2026), [])
        with self.assertRaises(ValueError):
            roll.list_files(session, "NAL", 2026, phase="invalid")


if __name__ == "__main__":
    unittest.main()
