"""
Illumina sample sheet parser (v1 / IEM and v2 / BCL Convert, and anything newer
that keeps the same layout).

Every Illumina sample sheet is a CSV split into `[Section]` blocks, and every
block is one of:

    key-value   [Header], [Settings], [BCLConvert_Settings], v2 [Reads], ...
    table       [Data], [BCLConvert_Data], [Cloud_Data], ...  (a header row, then rows)
    list        v1 [Reads]: one cycle count per line

Parsing works at that level, so new applications (a new `<App>_Settings` /
`<App>_Data` pair) and unknown sections are captured without code changes.
Only `normalize()` knows which column means what, through COLUMN_ALIASES.

    parsed = parse(text)          # lossless: every section, as written
    sheet  = normalize(parsed)    # run-level header/reads/settings + one record per sample
"""
from __future__ import annotations

import csv
import io
import re
from typing import Any, Dict, List, Optional

PARSER_VERSION = "1"

# Normalized field -> column names that mean it (compared case-insensitively,
# ignoring "_", "-" and spaces). Extend here when a lab uses another spelling.
COLUMN_ALIASES: Dict[str, List[str]] = {
    "id": ["Sample_ID", "SampleID", "Sample", "Sample_Id"],
    "sample_name": ["Sample_Name", "SampleName"],
    "project": ["Sample_Project", "Project", "ProjectName", "Project_Name"],
    "lane": ["Lane"],
    "index": ["index", "Index", "Index1", "I7_Index", "I7_Index_Sequence"],
    "index2": ["index2", "Index2", "I5_Index", "I5_Index_Sequence"],
    "description": ["Description"],
}

_SECTION_RX = re.compile(r"^\[(?P<name>[^\]]+)\]$")


def _norm(name: str) -> str:
    return re.sub(r"[\s_\-]", "", str(name)).lower()


_ALIAS_LOOKUP = {_norm(a): field for field, names in COLUMN_ALIASES.items() for a in names}


# ---------------------------------------------------------------------------
# Parsing
# ---------------------------------------------------------------------------
def _rows(text: str) -> List[List[str]]:
    """CSV rows with surrounding blanks and trailing empty cells removed."""
    if isinstance(text, (bytes, bytearray)):
        text = text.decode("utf-8-sig", "replace")
    text = text.lstrip("\ufeff").replace("\r\n", "\n").replace("\r", "\n")
    out = []
    for row in csv.reader(io.StringIO(text)):
        cells = [c.strip() for c in row]
        while cells and cells[-1] == "":
            cells.pop()
        out.append(cells)
    return out


def _is_table_section(name: str) -> bool:
    return _norm(name).endswith("data")


def _is_number(s: str) -> bool:
    return bool(re.fullmatch(r"\d+", s or ""))


def parse(text: str) -> Dict[str, Any]:
    """Split a sample sheet into its sections.

    Returns {"version": "1"|"2", "sections": {name: section}, "order": [names]}
    where a section is one of
        {"kind": "kv",    "values": {key: value}}       (extra cells -> list value)
        {"kind": "table", "columns": [...], "rows": [{col: value}]}
        {"kind": "list",  "values": [...]}
    Lines before the first section header are kept as section "_preamble".
    Repeated section names get a numeric suffix ("Data_2").
    """
    raw: Dict[str, List[List[str]]] = {}
    base_of: Dict[str, str] = {"_preamble": "_preamble"}
    order: List[str] = []
    current = "_preamble"
    for cells in _rows(text):
        if not cells:
            continue
        m = _SECTION_RX.match(cells[0]) if len(cells) == 1 or all(c == "" for c in cells[1:]) else None
        if m:
            name = m.group("name").strip()
            base, n = name, 2
            while name in raw:
                name, n = f"{base}_{n}", n + 1
            current = name
            base_of[current] = base
            raw[current] = []
            order.append(current)
            continue
        if current not in raw:
            raw[current] = []
            order.insert(0, current)
        raw[current].append(cells)

    sections: Dict[str, Dict[str, Any]] = {}
    for name in order:
        rows = raw[name]
        if _is_table_section(base_of[name]):
            if not rows:
                sections[name] = {"kind": "table", "columns": [], "rows": [], "base": base_of[name]}
                continue
            cols = rows[0]
            recs = []
            for r in rows[1:]:
                if not any(r):
                    continue
                rec = {c: (r[i] if i < len(r) else "") for i, c in enumerate(cols) if c}
                # Cells past the header row are kept rather than dropped.
                for j in range(len(cols), len(r)):
                    if r[j]:
                        rec[f"_extra_{j}"] = r[j]
                recs.append(rec)
            sections[name] = {"kind": "table", "columns": [c for c in cols if c], "rows": recs,
                              "base": base_of[name]}
        elif rows and all(len(r) == 1 and _is_number(r[0]) for r in rows):
            sections[name] = {"kind": "list", "values": [r[0] for r in rows], "base": base_of[name]}
        else:
            values: Dict[str, Any] = {}
            for r in rows:
                key = r[0]
                if not key:
                    continue
                val: Any = r[1:] if len(r) > 2 else (r[1] if len(r) == 2 else "")
                values[key] = val
            sections[name] = {"kind": "kv", "values": values, "base": base_of[name]}

    return {"version": detect_version(sections), "sections": sections, "order": order}


def detect_version(sections: Dict[str, Dict[str, Any]]) -> str:
    header = sections.get("Header", {}).get("values", {}) if sections.get("Header", {}).get("kind") == "kv" else {}
    for k, v in header.items():
        if _norm(k) == "fileformatversion" and str(v).strip():
            return str(v).strip()
    if any(re.search(r"_(settings|data)$", n, re.IGNORECASE) for n in sections):
        return "2"
    return "1"


# ---------------------------------------------------------------------------
# Normalizing
# ---------------------------------------------------------------------------
def _app_name(section: str, suffix: str) -> str:
    """'BCLConvert_Data' -> 'BCLConvert'; 'Data' -> 'default'."""
    base = re.sub(rf"_?{suffix}$", "", section, flags=re.IGNORECASE)
    return base or "default"


def _int_or_str(v: Any) -> Any:
    return int(v) if isinstance(v, str) and _is_number(v) else v


def _reads(sections, version) -> Dict[str, Any]:
    sec = sections.get("Reads")
    if not sec:
        return {}
    if sec["kind"] == "list":   # v1: one cycle count per read line
        return {f"Read{i + 1}Cycles": int(v) for i, v in enumerate(sec["values"])}
    if sec["kind"] == "kv":
        return {k: _int_or_str(v) for k, v in sec["values"].items()}
    return {}


def normalize(parsed: Dict[str, Any]) -> Dict[str, Any]:
    """Run-level fields plus one record per sample.

    {
      "version", "parser_version",
      "header":   {key: value},
      "reads":    {"Read1Cycles": 151, "Index1Cycles": 10, ...},
      "settings": {app or section: {key: value}},
      "samples":  [{"id", "sample_name", "project", "lanes", "index", "index2",
                    "description", "applications", "extras": {app: {col: value}}}],
      "warnings": [str],
    }
    A sample in several lanes or several *_Data sections becomes one record:
    lanes are collected, and per-application columns go into `extras[app]`.
    A column whose value differs between a sample's rows keeps every value (list).
    """
    sections = parsed["sections"]
    version = parsed["version"]
    warnings: List[str] = []

    header = dict(sections.get("Header", {}).get("values", {})) if sections.get("Header", {}).get("kind") == "kv" else {}
    reads = _reads(sections, version)

    settings: Dict[str, Dict[str, Any]] = {}
    for name in parsed["order"]:
        sec = sections[name]
        if name in ("Header", "Reads") or sec["kind"] != "kv":
            continue
        base = sec.get("base", name)
        key = _app_name(base, "settings") if re.search(r"settings$", base, re.IGNORECASE) else name
        settings[key] = dict(sec["values"])

    samples: Dict[str, Dict[str, Any]] = {}
    table_sections = [n for n in parsed["order"] if sections[n]["kind"] == "table"]
    if not table_sections:
        warnings.append("no [Data] / [<App>_Data] section found")

    for name in table_sections:
        sec = sections[name]
        app = _app_name(sec.get("base", name), "data")
        mapping = {c: _ALIAS_LOOKUP.get(_norm(c)) for c in sec["columns"]}
        if "id" not in mapping.values():
            warnings.append(f"[{name}] has no Sample_ID column; its rows were skipped")
            continue
        seen_lane_ids = set()
        for row in sec["rows"]:
            core = {mapping[c]: v for c, v in row.items() if mapping.get(c)}
            sid = (core.get("id") or "").strip()
            if not sid:
                warnings.append(f"[{name}] row without a Sample_ID was skipped")
                continue
            lane = (core.get("lane") or "").strip()
            if (sid, lane) in seen_lane_ids:
                warnings.append(f"[{name}] {sid} appears more than once" + (f" in lane {lane}" if lane else ""))
            seen_lane_ids.add((sid, lane))

            rec = samples.setdefault(sid, {
                "id": sid, "sample_name": None, "project": None, "lanes": [], "index": None,
                "index2": None, "description": None, "applications": [], "extras": {},
            })
            if app != "default" and app not in rec["applications"]:
                rec["applications"].append(app)
            if lane and lane not in rec["lanes"]:
                rec["lanes"].append(lane)
            for field in ("sample_name", "project", "index", "index2", "description"):
                v = (core.get(field) or "").strip()
                if v and not rec[field]:
                    rec[field] = v
            extras = rec["extras"].setdefault(app, {})
            for col, v in row.items():
                if mapping.get(col) in ("id", "lane") or v == "":
                    continue
                if col in extras and extras[col] != v:
                    prev = extras[col] if isinstance(extras[col], list) else [extras[col]]
                    if v not in prev:
                        prev.append(v)
                    extras[col] = prev
                else:
                    extras.setdefault(col, v)

    # Index length vs. read structure (v2 sheets state the index cycles).
    for key, field in (("Index1Cycles", "index"), ("Index2Cycles", "index2")):
        cycles = reads.get(key)
        if not isinstance(cycles, int):
            continue
        for rec in samples.values():
            idx = rec.get(field)
            if idx and len(idx) > cycles:
                warnings.append(f"{rec['id']}: {field} is {len(idx)} bases but {key} is {cycles}")

    for rec in samples.values():
        rec["lanes"].sort(key=lambda x: (len(x), x))

    return {
        "version": version,
        "parser_version": PARSER_VERSION,
        "header": header,
        "reads": reads,
        "settings": settings,
        "samples": list(samples.values()),
        "warnings": warnings,
    }


def parse_and_normalize(text: str) -> Dict[str, Any]:
    return normalize(parse(text))


def find_sample(sheet: Dict[str, Any], name: str) -> Optional[Dict[str, Any]]:
    """Sample record whose id or sample_name is `name` (exact, then case-insensitive)."""
    for rec in sheet.get("samples", []):
        if name in (rec["id"], rec.get("sample_name")):
            return rec
    low = name.lower()
    for rec in sheet.get("samples", []):
        if low in (rec["id"].lower(), (rec.get("sample_name") or "").lower()):
            return rec
    return None
