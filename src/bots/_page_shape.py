"""The shape of a saved page with its words left out, what changed between two
shapes, and the likely reason a bot stopped reading it (see repair.py).

A saved page names people, so nothing here copies what a page says. Kept:
tag names, class and id names (digits masked), attribute names, form field
names, header cells, column counts, JSON key names and value types, counts.
Never kept: cell text, attribute values, links, comments, script bodies, JSON
values.

A row is treated as a header only when it is marked up as one (th cells or a
thead), or when its first row looks like labels and either the bot's code
names one of its cells or the row under it looks like data. A JSON object
keyed by its own data (many keys, or four or more children of one shape) has
its keys shown as "*".

All of it is best effort. The cause is a guess with its evidence beside it,
taken from a fixed list; "cannot tell" is an answer.

No side effects: callers pass bytes and get plain dicts back. Keys that start
with "_" hold raw cells for the comparison and are dropped by public().
"""

from __future__ import annotations

import ast
import json
import re
from collections import Counter
from itertools import islice
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple
from urllib.parse import parse_qsl, urlsplit

from . import _source_layout as sl
from .new_source import barrier, looks_like_header

CAUSES = {
    "login": "The page now needs a login or shows a bot check.",
    "table_missing": "The table the bot reads is no longer on the page.",
    "no_header": "The file no longer has a header row.",
    "columns": "A column was added or removed.",
    "renamed": "A header was renamed.",
    "json_moved": "A JSON key moved or was renamed.",
    "empty": "The page is empty but its layout has not changed.",
    "unknown": "Cannot tell from the saved pages.",
}
ORDER = list(CAUSES)                 # when two pages disagree, the earlier cause is named
MAX_TEXT = 2_000_000                 # bytes of a page a regex from the bot is counted in
MAX_PATHS = 300
MAX_DEPTH = 8
WIDE = 30                            # a JSON object with more keys than this is keyed by data
NO_HEALTHY = "No healthy page is saved, so this is judged against what the bot's code mentions."

_DIGITS = re.compile(r"\d{2,}")
_NAME = re.compile(r"[A-Za-z_][\w:.-]{0,47}")
_FIELD = re.compile(r"[\w$:.\[\]-]{1,60}")
_KEY = re.compile(r"[A-Za-z_@$][\w@$ ./#-]{0,47}")
_DATA = re.compile(r"^\$?\s*[\d,.\-/: ]+$")
_SIGN_IN = re.compile(r"log-?in|sign-?in|/sso\b|/auth\b|/account/", re.I)
_TABLE_WORD = re.compile(r"\b(table|tbody|thead|tr|td|th)\b")


def norm(value: Any) -> str:
    return re.sub(r"\s+", " ", str(value)).strip().casefold()


# ── One page ────────────────────────────────────────────────────────────────


def read(content: bytes) -> Dict[str, Any]:
    """Bytes to something that can be counted in. Holds page text: never written out."""
    head = content.lstrip(b"\xef\xbb\xbf \r\n\t")[:4096]
    page: Dict[str, Any] = {"format": "csv", "bytes": len(content), "barrier": ""}
    if not head:
        page["format"] = "empty"
    elif head.startswith(b"%PDF"):
        page["format"] = "pdf"
    elif head.startswith(b"PK"):
        page["format"] = "zip"
    elif head[:1] in (b"{", b"["):
        try:
            page.update(format="json", data=json.loads(content.decode("utf-8-sig")))
        except ValueError:
            pass
    elif head[:1] == b"<":
        from bs4 import BeautifulSoup

        page.update(format="html", soup=BeautifulSoup(content, "html.parser"), barrier=barrier(content) or "")
    elif b"\x00" in head:
        page["format"] = "binary"
    if page["format"] == "csv":
        page["grid"] = sl._csv_rows(content)
    if page["format"] in ("csv", "html", "json"):
        page["text"] = content[:MAX_TEXT].decode("utf-8", "replace")
    return page


def _mark(value: Any) -> str:
    value = _DIGITS.sub("#", str(value))
    return value if _NAME.fullmatch(value) else "?"


def _label(el: Any) -> str:
    classes = el.get("class") or []
    classes = classes.split() if isinstance(classes, str) else classes
    ident = el.get("id")
    return el.name + (f"#{_mark(ident)}" if ident and isinstance(ident, str) else "") + "".join(
        f".{_mark(c)}" for c in sorted(classes)[:3])


def _where(el: Any) -> str:
    chain = [_label(el)] + [_label(p) for p in islice(el.parents, 2) if p.name != "[document]"]
    return " > ".join(reversed(chain))


def shown(cell: str) -> str:
    """A header cell as it may be written out. Anything shaped like a value is not."""
    cell = sl.text(cell)
    if not cell:
        return ""
    if len(cell) > 60 or _DATA.match(cell) or sl.to_date(cell) or sl.HOUSE_NUMBER.match(cell):
        return "(not shown)"
    return cell


def _header_row(grid: Sequence[Sequence[str]], known: Iterable[str]) -> Optional[int]:
    if not grid or not looks_like_header(grid[0]):
        return None
    known = set(known)
    if any(norm(c) in known for c in grid[0]):
        return 0
    return 0 if len(grid) > 1 and not looks_like_header(grid[1]) else None


def _table(grid: Sequence[Sequence[str]], head: Optional[int]) -> Dict[str, Any]:
    body = list(grid[head + 1:] if head is not None else grid)
    header = list(grid[head]) if head is not None else None
    counts = Counter(len(row) for row in body)
    return {"header": [shown(c) for c in header] if header is not None else None,
            "columns": counts.most_common(1)[0][0] if counts else len(header or []),
            "column_counts": {str(n): rows for n, rows in sorted(counts.items())},
            "rows": len(body), "_header": header}


def _html(soup: Any, known: Iterable[str]) -> Dict[str, Any]:
    paths: Counter = Counter()
    attributes: Counter = Counter()
    elements = 0
    for el in soup.find_all(True):
        elements += 1
        paths[_where(el)] += 1
        attributes.update(a for a in el.attrs if _NAME.fullmatch(a))
    tables = []
    for table in soup.find_all("table"):
        rows = [tr for tr in table.find_all("tr") if tr.find_parent("table") is table]
        cells = [tr.find_all(["td", "th"], recursive=False) for tr in rows]
        keep = [i for i, row in enumerate(cells) if any(c.get_text(strip=True) for c in row)]
        grid = [[sl.text(c.get_text(" ", strip=True)) for c in cells[i]] for i in keep]
        marked = next((n for n, i in enumerate(keep[:5])
                       if rows[i].find_parent("thead") or all(c.name == "th" for c in cells[i])), None)
        tables.append({"where": _where(table), **_table(grid, marked if marked is not None else _header_row(grid, known))})
    fields = sorted({f"{name}:{_mark(el.get('type') or el.name)}" for el in soup.find_all(["input", "select", "textarea", "button"])
                     if isinstance(name := el.get("name"), str) and _FIELD.fullmatch(name)})
    return {"elements": elements, "tables": tables, "forms": len(soup.find_all("form")), "fields": fields[:200],
            "password_fields": sum(1 for el in soup.find_all("input") if str(el.get("type") or "").lower() == "password"),
            "attributes": dict(sorted(attributes.items())), "_paths": dict(paths)}


def _type(node: Any) -> str:
    return {dict: "object", list: "list", str: "text", bool: "bool", int: "number", float: "number", type(None): "null"}.get(type(node), "other")


def _json(data: Any) -> Dict[str, Any]:
    types: Dict[str, set] = {}
    lists: Dict[str, int] = {}
    records: Dict[str, int] = {}

    def walk(node: Any, path: str, depth: int) -> None:
        types.setdefault(path, set()).add(_type(node))
        if depth >= MAX_DEPTH:
            return
        if isinstance(node, dict):
            children = list(node.values())
            # Keys that are data (an id or a name per entry), not field names.
            keyed = len(node) > WIDE or (len(node) >= 4 and all(isinstance(c, dict) for c in children)
                                         and len({tuple(sorted(map(str, c))) for c in children}) == 1)
            for key, value in node.items():
                key = str(key)
                safe = not keyed and _KEY.fullmatch(key) and not re.search(r"\d{3,}", key)
                walk(value, f"{path}.{key if safe else '*'}", depth + 1)
        elif isinstance(node, list):
            lists[path + "[]"] = max(lists.get(path + "[]", 0), len(node))
            if any(isinstance(item, dict) for item in node) or not node:
                records[path + "[]"] = max(records.get(path + "[]", 0), len(node))
            for item in node[:200]:
                walk(item, path + "[]", depth + 1)

    walk(data, "$", 0)
    main = max(records, key=lambda p: (records[p], -len(p)), default="")
    return {"paths": {p: "|".join(sorted(t)) for p, t in sorted(types.items())}, "lists": dict(sorted(lists.items())),
            "records": main, "rows": records.get(main, 0)}


def shape(page: Dict[str, Any], known: Iterable[str] = (), status: Optional[int] = None, final_url: str = "") -> Dict[str, Any]:
    out: Dict[str, Any] = {"format": page["format"], "bytes": page["bytes"], "status": status, "barrier": page["barrier"],
                           "_sign_in": bool(_SIGN_IN.search(urlsplit(final_url).path))}
    if page["format"] == "html":
        out.update(_html(page["soup"], known))
    elif page["format"] == "json":
        out.update(_json(page["data"]))
    elif page["format"] == "csv":
        out["table"] = _table(page["grid"], _header_row(page["grid"], known))
    return out


def public(value: Any) -> Any:
    """`value` without the raw cells kept for comparing."""
    if isinstance(value, dict):
        return {k: public(v) for k, v in value.items() if not str(k).startswith("_")}
    return [public(v) for v in value] if isinstance(value, list) else value


def page_label(method: str, url: str) -> str:
    """Which request a page answered: host, path and parameter names. Values
    and any path part with a digit are left out, since they can be a record id."""
    parts = urlsplit(url)
    path = "/".join("*" if re.search(r"\d", part) else part for part in parts.path.split("/"))
    names = sorted({name for name, _ in parse_qsl(parts.query, keep_blank_values=True) if _FIELD.fullmatch(name)})
    return f"{method} {parts.hostname or ''}{path}" + (f"?{'&'.join(names)}" if names else "")


# ── Two pages ───────────────────────────────────────────────────────────────


def _tables(page: Dict[str, Any]) -> List[Dict[str, Any]]:
    return page.get("tables") or ([page["table"]] if page.get("table") else [])


def _main(tables: Sequence[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    return max(tables, key=lambda t: (t["rows"], len(t["_header"] or [])), default=None)


def _names(table: Dict[str, Any]) -> List[str]:
    return [norm(c) for c in table["_header"] or []]


def header_names(page: Optional[Dict[str, Any]]) -> set:
    """Header cells already recognised in a page. A first row in a later copy
    of the same page that shares one is a header too, even with no rows under it."""
    return {name for table in _tables(page or {}) for name in _names(table) if name}


def _match(table: Dict[str, Any], others: Sequence[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """The table in the other page that is most likely the same one."""
    mine = set(_names(table))
    return max(others, key=lambda t: (len(mine & set(_names(t))), t.get("where") == table.get("where"), t["rows"]), default=None)


def _table_diff(old: Dict[str, Any], new: Dict[str, Any]) -> Dict[str, Any]:
    out: Dict[str, Any] = {}
    a, b = _names(old), _names(new)
    gone = [shown(c) for c in old["_header"] or [] if norm(c) not in b]
    added = [shown(c) for c in new["_header"] or [] if norm(c) not in a]
    if (old["_header"] is None) != (new["_header"] is None):
        out["header_row"] = [old["_header"] is not None, new["_header"] is not None]
    if gone:
        out["header_gone"] = gone
    if added:
        out["header_new"] = added
    if a != b and sorted(a) == sorted(b):
        out["header_order_changed"] = True
    for name in ("columns", "rows"):
        if old[name] != new[name]:
            out[name] = [old[name], new[name]]
    return out


def _gone_new(old: Dict[str, Any], new: Dict[str, Any]) -> Dict[str, Any]:
    gone = {k: old[k] for k in sorted(old.keys() - new.keys())}
    added = {k: new[k] for k in sorted(new.keys() - old.keys())}
    return {"gone": dict(islice(gone.items(), MAX_PATHS)), "new": dict(islice(added.items(), MAX_PATHS))} if gone or added else {}


def _empty_lists(page: Dict[str, Any]) -> List[str]:
    return [path for path, n in page.get("lists", {}).items() if n == 0]


def json_gone(old: Dict[str, Any], new: Dict[str, Any]) -> List[str]:
    """Key paths the old answer had and the new one lacks. Keys under a list
    that is empty on either side are unknown, not gone."""
    hidden = _empty_lists(new) + _empty_lists(old)
    return [p for p in old["paths"] if p not in new["paths"] and not any(p.startswith(h) for h in hidden)]


def diff(old: Dict[str, Any], new: Dict[str, Any]) -> Dict[str, Any]:
    """What differs in shape. Names and counts only."""
    out: Dict[str, Any] = {k: [old.get(k), new.get(k)] for k in ("format", "status", "barrier") if old.get(k) != new.get(k)}
    if old["format"] != new["format"]:
        return out
    if old["format"] == "html":
        out["elements"] = _gone_new(old["_paths"], new["_paths"])
        out["attributes"] = _gone_new(old["attributes"], new["attributes"])
        fields = {"gone": sorted(set(old["fields"]) - set(new["fields"])), "new": sorted(set(new["fields"]) - set(old["fields"]))}
        out["fields"] = fields if fields["gone"] or fields["new"] else {}
        for name in ("forms", "password_fields"):
            if old[name] != new[name]:
                out[name] = [old[name], new[name]]
        if len(old["tables"]) != len(new["tables"]):
            out["table_count"] = [len(old["tables"]), len(new["tables"])]
    if old["format"] in ("html", "csv"):
        main = _main(_tables(old))
        other = _match(main, _tables(new)) if main else None
        if main and other:
            out["table"] = _table_diff(main, other)
    if old["format"] == "json":
        gone = json_gone(old, new)
        hidden = _empty_lists(new) + _empty_lists(old)
        added = [p for p in new["paths"] if p not in old["paths"] and not any(p.startswith(h) for h in hidden)]
        out["keys"] = {"gone": gone[:MAX_PATHS], "new": added[:MAX_PATHS]} if gone or added else {}
        out["types"] = {p: [old["paths"][p], new["paths"][p]] for p in old["paths"]
                        if p in new["paths"] and old["paths"][p] != new["paths"][p]}
        if old["rows"] != new["rows"]:
            out["rows"] = [old["rows"], new["rows"]]
    return {k: v for k, v in out.items() if v}


def layout_changed(change: Dict[str, Any]) -> bool:
    """Whether a diff says more than "a different number of rows"."""
    table = {k: v for k, v in (change.get("table") or {}).items() if k != "rows"}
    return bool(table or any(k not in ("table", "rows", "types") for k in change))


# ── What the bot's code mentions ────────────────────────────────────────────

_SELECT = {"select", "select_one", "css", "xpath"}
_FIND = {"find", "find_all", "findAll", "find_next", "find_parent", "find_next_sibling"}
_GET = {"get", "pop", "getlist"}
_REGEX = {"compile", "search", "match", "fullmatch", "findall", "finditer", "sub", "subn", "split"}
_COLUMN_NAME = re.compile(r"column|header|head|field|mapping", re.I)
_FLAGS = {"I": re.I, "IGNORECASE": re.I, "S": re.S, "DOTALL": re.S, "M": re.M, "MULTILINE": re.M, "X": re.X, "VERBOSE": re.X}


def _columns(name: str, value: Any) -> bool:
    """A name that holds column names. Request headers are not columns."""
    return bool(_COLUMN_NAME.search(name)) and not (name.lower().endswith("headers") and isinstance(value, ast.Dict))


def _strings(node: Any) -> List[str]:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return [node.value]
    if isinstance(node, (ast.Tuple, ast.List, ast.Set)):
        return [s for item in node.elts for s in _strings(item)]
    if isinstance(node, ast.Dict):
        return [s for item in [*node.keys, *node.values] if item is not None for s in _strings(item)]
    return []


def mentions(source: str) -> List[Dict[str, Any]]:
    """Selectors, tags, keys, columns and regexes a bot's code names, by simple
    static reading: string literals handed to select/find/get, subscripts,
    re calls and column lists. Best effort. A key the bot reads from its own
    dicts is listed too, and anything built at run time is missed."""
    found: Dict[Tuple[str, str], Dict[str, Any]] = {}

    def add(how: str, text: str, line: int, flags: int = 0) -> None:
        if text and len(text) <= 200:
            item = found.setdefault((how, text), {"how": how, "text": text, "lines": [], "_flags": flags})
            if line not in item["lines"]:
                item["lines"].append(line)

    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            attr, owner = node.func.attr, node.func.value
            first = node.args[0] if node.args else None
            if attr in _REGEX and isinstance(owner, ast.Name) and owner.id in ("re", "regex"):
                flags = 0
                for extra in [*node.args[1:], *(k.value for k in node.keywords)]:
                    for part in ast.walk(extra):
                        flags |= _FLAGS.get(getattr(part, "attr", ""), 0)
                for text in _strings(first) if isinstance(first, ast.Constant) else []:
                    add("regex", text, node.lineno, flags)
            elif attr in _SELECT:
                for text in _strings(first):
                    add("selector", text, node.lineno)
            elif attr in _FIND:
                for text in _strings(first):
                    add("tag", text, node.lineno)
                for key in node.keywords:
                    if key.arg in ("class_", "id"):
                        for text in _strings(key.value):
                            add(key.arg.strip("_"), text, node.lineno)
            elif attr in _GET and not (isinstance(owner, ast.Attribute) and owner.attr == "environ"):
                for text in _strings(first) if isinstance(first, ast.Constant) else []:
                    add("key", text, node.lineno)
        if isinstance(node, ast.Call):
            for key in node.keywords:
                if key.arg and _columns(key.arg, key.value):
                    for text in _strings(key.value):
                        add("column", text, node.lineno)
        elif isinstance(node, ast.Subscript):
            for text in _strings(node.slice) if isinstance(node.slice, ast.Constant) else []:
                add("key", text, node.lineno)
        elif isinstance(node, (ast.Assign, ast.AnnAssign)) and node.value is not None:
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            if any(isinstance(t, ast.Name) and _columns(t.id, node.value) for t in targets) and not isinstance(node.value, ast.Constant):
                for text in _strings(node.value):
                    add("column", text, node.lineno)
    return sorted(found.values(), key=lambda m: (m["lines"][0], m["how"], m["text"]))


def known_names(found: Sequence[Dict[str, Any]]) -> set:
    return {norm(m["text"]) for m in found if m["how"] in ("column", "key")}


def _key_count(node: Any, key: str, depth: int = 0) -> int:
    if depth > 40:
        return 0
    if isinstance(node, dict):
        return (key in node) + sum(_key_count(v, key, depth + 1) for v in node.values())
    return sum(_key_count(v, key, depth + 1) for v in node) if isinstance(node, list) else 0


def _in_header(page: Dict[str, Any], view: Dict[str, Any], text: str) -> int:
    return sum(norm(text) in _names(t) for t in _tables(view))


def count(mention: Dict[str, Any], page: Dict[str, Any], view: Dict[str, Any]) -> Optional[int]:
    """How many times a page has what the code names. None when the question
    does not apply to this kind of page."""
    how, text, fmt = mention["how"], mention["text"], page["format"]
    try:
        if how == "regex":
            if "text" not in page or re.compile(text, mention.get("_flags", 0)).match(""):
                return None
            return sum(1 for _ in re.compile(text, mention.get("_flags", 0)).finditer(page["text"]))
        if fmt == "html":
            soup = page["soup"]
            if how == "selector":
                return len(soup.select(text))
            if how == "tag":
                return len(soup.find_all(text)) if _NAME.fullmatch(text) else None
            if how == "class":
                return len(soup.find_all(class_=text))
            if how == "id":
                return len(soup.find_all(id=text))
            return _in_header(page, view, text) + (len(soup.find_all(attrs={text: True})) if how == "key" and _NAME.fullmatch(text) else 0)
        if fmt == "json" and how in ("key", "column"):
            return _key_count(page["data"], text)
        if fmt == "csv" and how in ("key", "column"):
            return _in_header(page, view, text)
    except Exception:  # noqa: BLE001  a selector or pattern this reader cannot run is not a finding
        return None
    return None


# ── The likely cause ────────────────────────────────────────────────────────


def _list(cells: Sequence[str]) -> str:
    return ", ".join(c or "(blank)" for c in cells[:12]) + (f" and {len(cells) - 12} more" if len(cells) > 12 else "")


def _judge(old: Optional[Dict[str, Any]], new: Dict[str, Any]) -> Optional[Tuple[str, List[str]]]:
    if new.get("status") in (401, 403, 407):
        return "login", [f"the answer is now HTTP {new['status']}"]
    if new.get("barrier") and not (old or {}).get("barrier"):
        return "login", [new["barrier"]]
    if new.get("_sign_in") and not (old or {}).get("_sign_in"):
        return "login", ["the request now ends at a sign-in address"]
    if old is None:
        return None
    if old["format"] != new["format"]:
        return "unknown", [f"the answer was {old['format']} and is now {new['format']}"]
    if old["format"] in ("html", "csv"):
        before, now = _tables(old), _tables(new)
        main = _main(before)
        if main is None or not (main["rows"] or main["_header"]):
            return None
        if not now:
            return "table_missing", [f"tables on the page: {len(before)} before, 0 now"]
        other = _match(main, now)
        change = _table_diff(main, other)
        if main["_header"] and other["_header"] is None and other["rows"]:
            return "no_header", ["the first row was a header before and is data now",
                                 f"columns per row: {main['columns']} before, {other['columns']} now"]
        notes = ([f"header no longer there: {_list(change['header_gone'])}"] if change.get("header_gone") else []) + (
            [f"new header: {_list(change['header_new'])}"] if change.get("header_new") else [])
        if main["columns"] and other["columns"] and main["columns"] != other["columns"]:
            return "columns", [f"columns per row: {main['columns']} before, {other['columns']} now"] + notes
        if main["_header"] and other["_header"] and len(main["_header"]) != len(other["_header"]):
            return "columns", [f"header cells: {len(main['_header'])} before, {len(other['_header'])} now"] + notes
        if notes:
            return "renamed", notes
        if change.get("header_order_changed"):
            return "renamed", ["the same headers are in a different order"]
        if main["rows"] and not other["rows"]:
            return "empty", [f"same header; rows: {main['rows']} before, 0 now"]
    if old["format"] == "json":
        gone = json_gone(old, new)
        if gone:
            leaves = {p.rsplit(".", 1)[-1]: p for p in new["paths"] if p not in old["paths"]}
            moved = [f"{p} is now {leaves[p.rsplit('.', 1)[-1]]}" for p in gone if p.rsplit(".", 1)[-1] in leaves and "*" not in p.rsplit(".", 1)[-1]]
            return "json_moved", [f"key paths no longer there: {_list(gone)}"] + ([f"moved: {_list(moved)}"] if moved else [])
        if old["rows"] and not new["rows"]:
            return "empty", [f"same keys; records: {old['rows']} before, 0 now"]
    return None


def _judge_from_code(new: Dict[str, Any], found: Sequence[Dict[str, Any]], counts: Sequence[Optional[int]]) -> Optional[Tuple[str, List[str]]]:
    """Without a healthy page, the only yardstick is what the code names."""
    columns = [m for m in found if m["how"] == "column"] or [m for m in found if m["how"] == "key"]
    strict = any(m["how"] == "column" for m in found)
    if new["format"] in ("html", "csv"):
        tables = _tables(new)
        if new["format"] == "html" and not tables:
            if any(m["how"] in ("selector", "tag") and _TABLE_WORD.search(m["text"]) for m in found):
                return "table_missing", ["the code reads a table and the page has none"]
            return None
        main = _main(tables)
        if main is None:
            return None
        if main["_header"] is None:
            if new["format"] == "csv" and main["rows"] and strict:
                return "no_header", ["the first row is data, and the code names columns"]
            return None
        header = _names(main)
        here = [m["text"] for m in columns if norm(m["text"]) in header]
        absent = [m["text"] for m in columns if norm(m["text"]) not in header]
        named = {norm(m["text"]) for m in columns}
        extra = [shown(c) for c in main["_header"] if norm(c) not in named]
        if here and absent and (extra or strict):
            notes = [f"named in the code, not in the header: {_list(absent)}"] + ([f"in the header, not in the code: {_list(extra)}"] if extra else [])
            return ("renamed" if extra else "columns"), notes
        if not main["rows"] and not absent:
            return "empty", ["the header the code names is there and no rows are under it"]
    if new["format"] == "json":
        keys = [(m["text"], n) for m, n in zip(found, counts) if m["how"] in ("key", "column")]
        absent = [text for text, n in keys if n == 0]
        if absent and any(n for _, n in keys):
            return "json_moved", [f"keys the code reads that are not in the answer: {_list(absent)}"]
        if not new["rows"] and not absent:
            return "empty", ["the answer has no records"]
    return None


def likely_cause(pages: Sequence[Dict[str, Any]], parsed_new: Dict[str, Any], found: Sequence[Dict[str, Any]] = (),
                 healthy: bool = True) -> Tuple[str, List[str]]:
    """(key in CAUSES, evidence lines). `pages` are {"label", "before", "now",
    "counts"}; `before` is None when there is no healthy page for that request,
    and `counts` is count() for each of `found`, in order."""
    verdicts: List[Tuple[int, str, List[str]]] = []
    for page in pages:
        got = _judge(page.get("before"), page["now"])
        # Code alone can only explain a read that came back empty or failed.
        if got is None and not healthy and (parsed_new.get("error") or not parsed_new.get("rows")):
            got = _judge_from_code(page["now"], found, page.get("counts") or [])
            got = got and (got[0], [NO_HEALTHY] + got[1])
        if got:
            verdicts.append((ORDER.index(got[0]), got[0], [f"{page['label']}: {line}" for line in got[1]]))
    if verdicts:
        _, key, evidence = min(verdicts, key=lambda v: v[0])
        return key, evidence
    evidence = ["the saved pages have the same layout" if healthy else NO_HEALTHY]
    if parsed_new.get("error"):
        evidence.append(f"the parser stopped with {parsed_new['error']}")
    elif parsed_new.get("rows"):
        evidence.append(f"the newest saved pages read {parsed_new['rows']} rows with no error; "
                        "if the alert is newer than these pages, save the page again")
    if parsed_new.get("gaps"):
        evidence.append(f"the bot asked for {parsed_new['gaps']} pages that were not saved")
    return "unknown", evidence
