"""Read the existing free statewide cache by county AND exact parcel only."""
import json
import re
import sqlite3
from datetime import date
from email.utils import parsedate_to_datetime
from pathlib import Path

from ._comptroller import _record, county_key
from ._value_guard import address_unit
from ._held_research import card_for, digest

DEFAULT_DIR = Path(__file__).resolve().parents[2] / 'data' / 'comptroller'
BASE = 'https://comptroller.tn.gov/content/dam/cot/pa/documents/landuse/maps/parcel-maps-data/'


def parcel_key(value):
    # Preserve every digit (including trailing 000), unit and decimal point.
    return re.sub(r'[\s-]', '', str(value or '')).upper()


def identity(row):
    raw = row.get('raw_payload') or {}
    asset = card_for(row).get('asset') or {}
    candidates = [asset.get('parcel'), raw.get('parcel'), raw.get('parcel_id'),
                  (raw.get('comptroller_parcel') or {}).get('parcelid')]
    keys = {parcel_key(p) for p in candidates if p}
    return (county_key(row.get('county')), next(iter(keys))) if len(keys) == 1 else (None, None)


class CachedParcels:
    def __init__(self, today, directory=DEFAULT_DIR):
        self.today, self.directory = today, Path(directory)
        try:
            self.state = json.loads((self.directory / 'refresh_state.json').read_text())
            if not isinstance(self.state, dict):
                self.state = {}
        except (OSError, ValueError):
            self.state = {}
        self.names = {county_key(k): k for k in self.state}

    def version(self, row):
        county, parcel = identity(row)
        name = self.names.get(county)
        return digest([name, self.state.get(name)]) if parcel and name else ''

    def lookup(self, row):
        county, parcel = identity(row)
        name = self.names.get(county)
        if not parcel:
            return {'status': 'identity_missing_or_conflicting'}
        if not name or not (self.directory / 'index.sqlite').exists():
            return {'status': 'county_cache_unavailable'}
        stamp = self.state[name]
        try:
            day = date.fromisoformat(str(stamp)[:10])
        except ValueError:
            try:
                day = parsedate_to_datetime(str(stamp)).date()
            except (ValueError, TypeError):
                return {'status': 'county_cache_undated'}
        if not 0 <= (self.today - day).days <= 30:
            return {'status': 'county_cache_stale', 'document_date': day.isoformat()}
        con = sqlite3.connect((self.directory / 'index.sqlite').resolve().as_uri() + '?mode=ro', uri=True)
        con.row_factory = sqlite3.Row
        try:
            rows = con.execute("SELECT * FROM parcels WHERE county=? AND "
                "upper(replace(replace(parcelid,' ',''),'-',''))=? LIMIT 2", (county, parcel)).fetchall()
        finally:
            con.close()
        if len(rows) != 1:
            return {'status': 'parcel_not_unique' if rows else 'no_exact_parcel'}
        record = _record(rows[0])
        if address_unit(row.get('property_address')) != address_unit(record.get('address')):
            return {'status': 'unit_conflict'}
        record.update(county=county, method='exact_parcel', as_of=day.isoformat(),
                      source_url=BASE + name + '.zip')
        return {'status': 'matched', 'record': record, 'document_date': day.isoformat(),
                'basis': 'County assessment roll; not market value, title clearance or payoff.'}
