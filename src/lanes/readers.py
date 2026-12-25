"""Thin readers for a lane test: counts and a capped sample, never a whole
dataset.

Every request goes through new_source.Reader: the one shared agent,
robots.txt first for each host, the stopped-source list, a pause between
requests, and a stop on any refusal, login or bot check. A feed that answers
an error is "not read": this module raises and the command gives no verdict.

  ArcGIS   12 monthly returnCountOnly queries, two more counts, then the
           sample in pages (only the fields the spec names, no geometry)
  Socrata  one group-by-month query, two counts, then the sample in pages
  file     a CSV or JSON file read whole from disk (no network)
"""

from __future__ import annotations

import csv
import io
import json
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Dict, List, Sequence
from urllib.parse import urlencode

from src.bots.new_source import Reader, Stop

from .score import local_pull, month_start, next_month, window

PAGE = 100            # rows asked for at a time
MAX_REQUESTS = 40     # one run never asks a host for more than this


class LaneReadError(RuntimeError):
    """The feed was not read. Never a reason to call a lane empty."""


def _text(value: Any) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def _literal(value: Any) -> str:
    return str(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else _text(str(value).upper())


def where_filters(filters: Sequence[Dict[str, Any]]) -> List[str]:
    """The spec's real-job filters as SQL both ArcGIS and Socrata accept.
    Field names were checked by spec.check; values are quoted here."""
    out = []
    for f in filters:
        field, op, value = f["field"], f["op"], f.get("value")
        numeric = isinstance(value, (int, float)) and not isinstance(value, bool)
        left = field if numeric else f"upper({field})"
        if op in ("eq", "ne"):
            out.append(f"{left} {'=' if op == 'eq' else '<>'} {_literal(value)}")
        elif op in ("in", "not_in"):
            out.append(f"upper({field}) {'IN' if op == 'in' else 'NOT IN'} (" + ", ".join(_text(str(v).upper()) for v in value) + ")")
        elif op == "contains":
            out.append(f"upper({field}) LIKE " + _text("%" + str(value).upper() + "%"))
        elif op == "blank":
            out.append(f"({field} IS NULL OR {field} = '')")
        elif op == "not_blank":
            out.append(f"({field} IS NOT NULL AND {field} <> '')")
        else:
            out.append(f"{field} {'>=' if op == 'gte' else '<='} {value}")
    return out


def _fields(spec: Dict[str, Any]) -> List[str]:
    feed = spec["feed"]
    names = [feed["date_field"], feed.get("posted_field")] + feed["place_fields"] + feed["contact_fields"]
    names += [f["field"] for f in spec["real_job"]["filters"]]
    return list(dict.fromkeys(n for n in names if n))


class _Feed:
    def __init__(self, spec: Dict[str, Any], reader: Reader):
        self.spec, self.feed, self.reader = spec, spec["feed"], reader

    def get(self, url: str) -> Any:
        if self.reader.requests >= MAX_REQUESTS:
            raise LaneReadError(f"stopped at {MAX_REQUESTS} requests to stay polite")
        try:
            body = self.reader.content(url)
        except Stop as stop:
            raise LaneReadError(str(stop))
        try:
            return json.loads(body)
        except ValueError:
            raise LaneReadError("the feed did not answer JSON")

    def pull(self, today: date) -> Dict[str, Any]:
        job = self.spec["real_job"]
        months = window(today)
        start, end = month_start(months[0]), next_month(months[-1])
        filters = where_filters(job["filters"])
        fresh_from = today - timedelta(days=job["max_age_days"])
        monthly = self.monthly(months)
        year = [self.between(start, end)] + filters
        return {
            "monthly": monthly,
            "real_12m": self.count(year) if filters else sum(monthly.values()),
            "open_now": self.count([self.between(fresh_from, today + timedelta(days=1))] + filters),
            "sample": self.sample(year, self.feed["sample_cap"]),
            "sample_of": "real-job rows of the last 12 full months, newest first",
            "requests": self.reader.requests,
        }


class ArcGis(_Feed):
    def url(self, **params: Any) -> str:
        base = self.feed["url"].split("?")[0].rstrip("/").removesuffix("/query")
        return base + "/query?" + urlencode({**params, "f": "json"})

    def between(self, start: date, end: date) -> str:
        d = self.feed["date_field"]
        return f"{d} >= DATE '{start.isoformat()}' AND {d} < DATE '{end.isoformat()}'"

    def ask(self, **params: Any) -> Dict[str, Any]:
        data = self.get(self.url(**params))
        # ArcGIS answers HTTP 200 with an error object for a bad field or query.
        if not isinstance(data, dict) or data.get("error"):
            code = (data.get("error") or {}).get("code") if isinstance(data, dict) else None
            raise LaneReadError(f"the layer answered an error (code {code}); check the field names in the spec")
        return data

    def count(self, clauses: Sequence[str]) -> int:
        data = self.ask(where=" AND ".join(clauses), returnCountOnly="true")
        if not isinstance(data.get("count"), int):
            raise LaneReadError("the layer gave no count")
        return data["count"]

    def monthly(self, months: Sequence[str]) -> Dict[str, int]:
        return {m: self.count([self.between(month_start(m), next_month(m))]) for m in months}

    def sample(self, clauses: Sequence[str], cap: int) -> List[Dict[str, Any]]:
        rows: List[Dict[str, Any]] = []
        while len(rows) < cap:
            data = self.ask(where=" AND ".join(clauses), outFields=",".join(_fields(self.spec)), returnGeometry="false",
                            orderByFields=self.feed["date_field"] + " DESC", resultOffset=len(rows),
                            resultRecordCount=min(PAGE, cap - len(rows)))
            if not isinstance(data.get("features"), list):
                raise LaneReadError("the layer gave no rows")
            batch = [f.get("attributes") for f in data["features"] if isinstance(f, dict) and isinstance(f.get("attributes"), dict)]
            rows.extend(batch)
            if not data.get("exceededTransferLimit"):
                break
            if not batch:
                raise LaneReadError("the layer said there were more rows and sent none")
        return rows[:cap]


class Socrata(_Feed):
    def between(self, start: date, end: date) -> str:
        d = self.feed["date_field"]
        return f"{d} >= '{start.isoformat()}T00:00:00' AND {d} < '{end.isoformat()}T00:00:00'"

    def ask(self, **params: Any) -> List[Dict[str, Any]]:
        data = self.get(self.feed["url"].split("?")[0] + "?" + urlencode({"$" + k: v for k, v in params.items()}))
        if not isinstance(data, list) or any(not isinstance(r, dict) for r in data):
            raise LaneReadError("the dataset answered an error; check the field names in the spec")
        return data

    def count(self, clauses: Sequence[str]) -> int:
        data = self.ask(select="count(*) as n", where=" AND ".join(clauses))
        try:
            return int(data[0]["n"])
        except (IndexError, KeyError, TypeError, ValueError):
            raise LaneReadError("the dataset gave no count")

    def monthly(self, months: Sequence[str]) -> Dict[str, int]:
        d = self.feed["date_field"]
        data = self.ask(select=f"date_trunc_ym({d}) as m, count(*) as n", group="m", limit=50,
                        where=self.between(month_start(months[0]), next_month(months[-1])))
        out = {m: 0 for m in months}
        try:
            for r in data:
                if str(r["m"])[:7] in out:
                    out[str(r["m"])[:7]] = int(r["n"])
        except (KeyError, TypeError, ValueError):
            raise LaneReadError("the dataset gave no monthly counts")
        return out

    def sample(self, clauses: Sequence[str], cap: int) -> List[Dict[str, Any]]:
        rows: List[Dict[str, Any]] = []
        while len(rows) < cap:
            size = min(PAGE, cap - len(rows))
            batch = self.ask(select=",".join(_fields(self.spec)), where=" AND ".join(clauses),
                             order=self.feed["date_field"] + " DESC", limit=size, offset=len(rows))
            rows.extend(batch)
            if len(batch) < size:
                break
        return rows[:cap]


def read_rows(path: Path) -> List[Dict[str, Any]]:
    """Rows of a local CSV or JSON file. JSON may be a list of rows, an object
    with "rows", or a saved ArcGIS answer with "features"."""
    try:
        raw = Path(path).read_bytes()
    except OSError:
        raise LaneReadError("the file cannot be opened")
    text = raw.decode("utf-8-sig", errors="replace")
    if text.lstrip()[:1] in ("[", "{"):
        try:
            data = json.loads(text)
        except ValueError:
            raise LaneReadError("the file starts like JSON but cannot be read")
        if isinstance(data, dict):
            data = data.get("rows") if "rows" in data else [f.get("attributes") for f in data.get("features") or [] if isinstance(f, dict)]
        if not isinstance(data, list) or any(not isinstance(r, dict) for r in data):
            raise LaneReadError("the file holds no list of rows")
        return data
    return [dict(r) for r in csv.DictReader(io.StringIO(text))]


def pull(spec: Dict[str, Any], today: date, spec_dir: Path, reader: Any = None) -> Dict[str, Any]:
    """Counts and a sample for the spec's feed, read today."""
    feed = spec["feed"]
    if feed["kind"] == "file":
        return file_pull(spec, today, Path(spec_dir) / feed["url"])
    cls = ArcGis if feed["kind"] == "arcgis" else Socrata
    return cls(spec, reader or Reader()).pull(today)


def file_pull(spec: Dict[str, Any], today: date, path: Path) -> Dict[str, Any]:
    rows = read_rows(path)
    if rows and not any(spec["feed"]["date_field"] in r for r in rows):
        raise LaneReadError(f"the date field {spec['feed']['date_field']} is not in the file")
    return local_pull(rows, spec, today)
