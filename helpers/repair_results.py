#!/usr/bin/env python3
"""
Find and fill gaps in the results table, using each workflow's scheme.

For every results row, the workflow's scheme (schemes/<workflow>.json) says
what should be there:

  files    one column per reportable file type in the scheme (summary,
           assembly, log, ...) plus raw_reads
  values   every summary column the scheme maps (qc_status, species, ...)

A gap is a file column that is empty or a mapped summary value that is null.
Each gap is looked for, in order:

  1. the metadata table: files of the same workflow and run, for the same
     sample (id_alt) -- or, for file types a run can share (summary, log),
     the run's shared files. A row counts if its type is the gap's type, or
     its file name matches the scheme's patterns for that type (rows typed
     "other" by an older scheme). The newest copy of each file is used and the
     object must exist. A metadata row that gets used is marked reportable,
     inspected (by "repair_results") and given the right type.
  2. the data dir: data/id=<sample>/workflow=<w>/run=<run>/... (and the run's
     shared files under data/id=/...), for files matching the scheme's
     patterns for the type. Files found here are also ADDED to the metadata
     table (origin "recovered:<path>", since where they first came from is no
     longer known).

  values   once a row has a summary file, the summary is opened and missing
           values are read from the sample's line, mapped and typed the way the
           Inspect page does it (same column aliases, "_T<n>" replicate suffix
           dropped from ids, VAPER matched on sample and reference). Values
           already present are never changed. A missing run_timestamp is filled
           from the summary file's timestamp.

Only empty cells are filled; nothing in the results table is overwritten. A
summary gap with more than one candidate file is left alone and reported
(ambiguous) rather than guessed.

Dry run by default: writes the report (--out, default repair_report.csv) and
prints a summary. --apply writes the metadata additions/updates first, then
the results, and prints each table's version before writing (to undo:
DeltaTable(uri).restore(version)). Run it when no one is reviewing results,
since it rewrites the result rows it fills.

Usage (repo root; AWS credentials for the results bucket):
  PYTHONPATH=src python helpers/repair_results.py --bucket <res-bucket>
  PYTHONPATH=src python helpers/repair_results.py --bucket <res-bucket> --workflow-alt phoenix --run <run>
  PYTHONPATH=src python helpers/repair_results.py --bucket <res-bucket> --overview
  PYTHONPATH=src python helpers/repair_results.py --bucket <res-bucket> --accepted-only
  PYTHONPATH=src python helpers/repair_results.py --bucket <res-bucket> --apply

--overview lists the rows that need addressing before anything is attempted:
one line per row with its missing files and values (--out, default
repair_overview.csv) and counts by workflow, item and run. It reads only the
results table and the schemes: no metadata lookups, no data-dir listing, no
summaries opened, nothing written.

--accepted-only repairs accepted results only (status=accept): rejected rows
are neither checked, reported nor written.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
for p in (Path.cwd() / "src", HERE.parent / "src"):
    if p.is_dir() and str(p) not in sys.path:
        sys.path.insert(0, str(p))

from shared import data_processing as dp, file_typing, io_ops, schemas  # noqa: E402

SAMPLE_SCOPED_TYPES = {"assembly", "raw_reads"}
REPAIRER = "repair_results"
VAPER_NO_REF = "no reference"
_UNSAFE_RX = re.compile(r"[^A-Za-z0-9._-]+")
_TIDY_RX = re.compile(r"\.tidy$", re.IGNORECASE)
_REPLICATE_RX = re.compile(r"_T\d+$")
_KEY_RX = re.compile(r"(?:^|/)data/id=(?P<id>[^/]*)/workflow=(?P<workflow>[^/]*)/run=(?P<run>[^/]*)/"
                     r"file=(?P<file>[^/]*)/timestamp=(?P<ts>\d+)/(?P<name>[^/]+)$")
SUMMARY_FIELDS = {f.name: f for f in schemas.RESULTS_SUMMARY_FIELDS}


# ---------------------------------------------------------------------------
# Storage: S3 or a local folder (tests)
# ---------------------------------------------------------------------------
class Store:
    def __init__(self, bucket: str):
        b = bucket.rstrip("/")
        self.local = b.startswith("/") or b.startswith(".")
        self.base = os.path.abspath(b) if self.local else (b if b.startswith("s3://") else f"s3://{b}")
        self.bucket = None if self.local else self.base[5:].split("/", 1)[0]
        self._s3 = None
        self._exists: Dict[str, bool] = {}
        self._lists: Dict[str, List[str]] = {}

    def uri(self, key: str) -> str:
        return f"{self.base}/{key}"

    @property
    def s3(self):
        if self._s3 is None:
            import boto3
            self._s3 = boto3.client("s3")
        return self._s3

    def exists(self, path: str) -> bool:
        if path not in self._exists:
            if self.local or not str(path).startswith("s3://"):
                self._exists[path] = os.path.exists(path)
            else:
                bucket, _, key = path[5:].partition("/")
                try:
                    self.s3.head_object(Bucket=bucket, Key=key)
                    self._exists[path] = True
                except Exception:
                    self._exists[path] = False
        return self._exists[path]

    def list(self, prefix: str) -> List[str]:
        """Full paths (s3:// or local) of every object under prefix (a key prefix)."""
        if prefix not in self._lists:
            out = []
            if self.local:
                root = os.path.join(self.base, prefix)
                for d, _, files in os.walk(root):
                    out.extend(os.path.join(d, f) for f in files)
            else:
                pag = self.s3.get_paginator("list_objects_v2")
                for page in pag.paginate(Bucket=self.bucket, Prefix=prefix):
                    out.extend(f"s3://{self.bucket}/{o['Key']}" for o in page.get("Contents", []))
            self._lists[prefix] = out
        return self._lists[prefix]


# ---------------------------------------------------------------------------
# Schemes
# ---------------------------------------------------------------------------
class Scheme:
    """What a workflow's results rows should hold, from schemes/<workflow>.json."""

    def __init__(self, data: Dict[str, Any]):
        self.workflow = data["workflow"]
        defs = data.get("reportable_files") or []
        self.file_types = list(dict.fromkeys(str(d.get("type", "")).strip() for d in defs
                                             if isinstance(d, dict) and d.get("type")))
        if file_typing.READS_TYPE not in self.file_types:
            self.file_types.append(file_typing.READS_TYPE)
        self.patterns: Dict[str, List[re.Pattern]] = defaultdict(list)
        for d in defs:
            if isinstance(d, dict) and d.get("type"):
                self.patterns[d["type"]].extend(file_typing.compile_glob(p) for p in file_typing.iter_patterns(d))
        # summary field -> summary column aliases (lowercase), as the Inspect page reads them
        self.columns: Dict[str, List[str]] = {}
        for k, v in (data.get("summary_columns") or {}).items():
            aliases = [v] if isinstance(v, str) else list(v)
            self.columns[str(k).lower()] = [str(a).lower() for a in aliases]
        self.value_fields = [f for f in self.columns if f != "id" and f in SUMMARY_FIELDS]

    def matches(self, ftype: str, filename: str) -> bool:
        if ftype == file_typing.READS_TYPE and not self.patterns.get(ftype):
            return bool(file_typing.READS_RX.search(filename))
        return any(rx.match(filename) for rx in self.patterns.get(ftype, []))

    def searchable(self, ftype: str) -> bool:
        return bool(self.patterns.get(ftype)) or ftype == file_typing.READS_TYPE


def load_schemes(scheme_dir: str = "schemes") -> Dict[str, Scheme]:
    out = {}
    for f in sorted(Path(scheme_dir).glob("*.json")):
        try:
            data = json.loads(f.read_text())
        except (OSError, ValueError) as e:
            print(f"WARNING: skipping {f}: {e}")
            continue
        if data.get("workflow") and data.get("inspect", True) is not False:
            out[data["workflow"]] = Scheme(data)
    return out


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def is_empty(v) -> bool:
    if isinstance(v, (list, tuple, np.ndarray)):
        return len([x for x in v if not schemas.is_missing(x) and str(x).strip()]) == 0
    return schemas.is_missing(v) or (isinstance(v, str) and not v.strip())


def as_list(v) -> List[str]:
    if isinstance(v, (list, tuple, np.ndarray)):
        return [str(x) for x in v if not schemas.is_missing(x) and str(x).strip()]
    if is_empty(v):
        return []
    return [str(v)]


def safe(s: str) -> str:
    return _UNSAFE_RX.sub("_", str(s))


def assembly_stem(path: str) -> str:
    stem = dp.extract_stem(path) if path else ""
    return safe(_TIDY_RX.sub("", stem)) if stem else ""


def basename(path: str) -> str:
    return str(path).rstrip("/").rsplit("/", 1)[-1]


def cast_value(field: str, value):
    """Typed value for a results summary field, or BAD."""
    f = SUMMARY_FIELDS[field]
    if schemas.is_missing(value) or (isinstance(value, str) and not value.strip()):
        return None
    return schemas._CASTERS[f.type](value)


# ---------------------------------------------------------------------------
# Repair
# ---------------------------------------------------------------------------
class Repairer:
    def __init__(self, store: Store, schemes: Dict[str, Scheme], meta: pd.DataFrame, results: pd.DataFrame,
                 now: Optional[pd.Timestamp] = None):
        self.store, self.schemes = store, schemes
        self.meta = meta.copy()
        for c in ("id", "id_alt", "workflow", "workflow_alt", "run", "type", "origin", "current", "file"):
            if c in self.meta.columns:
                self.meta[c] = self.meta[c].where(self.meta[c].notna(), "").astype(str).str.strip()
        self.meta["timestamp"] = pd.to_numeric(self.meta.get("timestamp"), errors="coerce").fillna(0).astype("int64")
        self.results = results.copy().reset_index(drop=True)
        self.now = now or pd.Timestamp.now(tz="UTC")
        self.known_currents = set(self.meta["current"])
        self.by_run = {k: g for k, g in self.meta.groupby(["workflow_alt", "run"])}
        self.raw_workflows = self.meta.groupby("workflow_alt")["workflow"].agg(lambda s: sorted(set(s) - {""})).to_dict()
        self.summary_cache: Dict[str, pd.DataFrame] = {}
        self.report: List[dict] = []
        self.meta_updates: Dict[str, dict] = {}      # current -> updated existing metadata row
        self.meta_new: Dict[str, dict] = {}          # current -> new metadata row
        self.result_changes: Dict[int, Dict[str, Any]] = defaultdict(dict)

    # ----- reporting -----
    def note(self, row, item, status, detail="", value=None):
        self.report.append({"workflow_alt": row["workflow_alt"], "run": row["run"], "id": row["id"],
                            "id_alt": row["id_alt"], "reference": row.get("reference", ""), "item": item,
                            "status": status, "detail": detail,
                            "value": json.dumps(value) if isinstance(value, list) else value})

    # ----- files -----
    def _vaper_stems(self, row) -> Optional[set]:
        ref = str(row.get("reference") or "")
        if row["workflow_alt"] != "vaper" or not ref or ref == VAPER_NO_REF:
            return None
        ids = {str(row["id"])}
        summ = self.summary_frame(self.current_summary(row), row["workflow_alt"])
        if summ is not None and "id" in summ.columns and "_id_raw" in summ.columns:
            ids |= set(summ.loc[summ["id"] == str(row["id"]), "_id_raw"].astype(str))
        return {safe(f"{i}_{ref}") for i in ids}

    def _meta_candidates(self, row, ftype, scheme) -> Tuple[List[dict], List[dict]]:
        """(own sample's rows, run's shared rows) that could fill ftype."""
        g = self.by_run.get((row["workflow_alt"], row["run"]))
        if g is None or g.empty:
            return [], []
        ok = (g["type"] == ftype) | g["file"].map(lambda f: scheme.matches(ftype, f))
        g = g[ok].sort_values("timestamp").drop_duplicates("origin", keep="last")
        own = g[g["id_alt"] == row["id_alt"]] if row["id_alt"] else g.iloc[0:0]
        shared = g[g["id_alt"] == ""] if ftype not in SAMPLE_SCOPED_TYPES else g.iloc[0:0]
        rank = lambda d: d.assign(_exact=(d["type"] == ftype)).sort_values(["_exact", "timestamp"], ascending=False)  # noqa: E731
        return rank(own).to_dict("records"), rank(shared).to_dict("records")

    def _data_candidates(self, row, ftype, scheme) -> List[dict]:
        wf_names = self.raw_workflows.get(row["workflow_alt"]) or [row["workflow_alt"]]
        ids = [""] if ftype not in SAMPLE_SCOPED_TYPES else []
        ids = list(dict.fromkeys([str(row["id"]), str(row["id_alt"])] + ids))
        found = {}
        for sid in ids:
            for w in wf_names:
                for path in self.store.list(f"{io_ops.RAW_PREFIX}/id={sid}/workflow={w}/run={row['run']}/"):
                    m = _KEY_RX.search(path.replace(os.sep, "/"))
                    if not m or m.group("name") != m.group("file") or not scheme.matches(ftype, m.group("file")):
                        continue
                    if dp.assign_alt_workflow(m.group("workflow")) != row["workflow_alt"]:
                        continue
                    if sid and (dp.assign_alt_id(m.group("id"), row["run"]) or "") != row["id_alt"]:
                        continue
                    rec = {"id": m.group("id"), "workflow": m.group("workflow"), "run": m.group("run"),
                           "file": m.group("file"), "timestamp": int(m.group("ts")), "current": path,
                           "shared": sid == ""}
                    prev = found.get((rec["file"], rec["shared"]))
                    if prev is None or rec["timestamp"] > prev["timestamp"]:
                        found[(rec["file"], rec["shared"])] = rec
        recs = sorted(found.values(), key=lambda r: (r["shared"], -r["timestamp"]))
        own = [r for r in recs if not r["shared"]]
        return own or [r for r in recs if r["shared"]]

    def fill_file(self, i, row, ftype, scheme) -> Optional[List[str]]:
        stems = self._vaper_stems(row) if ftype == "assembly" else None
        keep = (lambda paths: [p for p in paths if assembly_stem(p) in stems]) if stems else (lambda paths: paths)

        own, shared = self._meta_candidates(row, ftype, scheme)
        for group in (own, shared):
            paths = keep([r["current"] for r in group])
            if not paths:
                continue
            present = [p for p in dict.fromkeys(paths) if self.store.exists(p)]
            if not present:
                self.note(row, ftype, "recorded_object_missing",
                          "in the metadata table but not in the bucket; run helpers/recopy_missing.py", paths[0])
                return None
            if ftype == "summary" and len(present) > 1:
                self.note(row, ftype, "ambiguous", f"{len(present)} candidate summary files in the metadata table",
                          present)
                return None
            chosen = present[:1] if ftype == "summary" else present
            for r in group:
                if r["current"] in chosen:
                    self._mark_used(r, ftype)
            self.note(row, ftype, "filled_from_metadata", "", chosen if ftype != "summary" else chosen[0])
            return chosen

        if not scheme.searchable(ftype):
            self.note(row, ftype, "not_found", "no file pattern in the scheme to search the data dir with")
            return None
        found = self._data_candidates(row, ftype, scheme)
        paths = keep([r["current"] for r in found])
        found = [r for r in found if r["current"] in paths]
        if not found:
            self.note(row, ftype, "not_found", "not in the metadata table or the data dir")
            return None
        if ftype == "summary" and len(found) > 1:
            self.note(row, ftype, "ambiguous", f"{len(found)} candidate summary files in the data dir",
                      [r["current"] for r in found])
            return None
        chosen = found[:1] if ftype == "summary" else found
        for r in chosen:
            if r["current"] in self.known_currents:
                self.note(row, ftype, "in_metadata_elsewhere",
                          "found in the data dir but recorded in the metadata table under another run/workflow",
                          r["current"])
                return None
        for r in chosen:
            self._add_meta(r, ftype)
        self.note(row, ftype, "filled_from_data_dir", "added to the metadata table",
                  [r["current"] for r in chosen] if ftype != "summary" else chosen[0]["current"])
        return [r["current"] for r in chosen]

    def _mark_used(self, r: dict, ftype: str):
        if r["type"] == ftype and bool(r.get("reportable")) and bool(r.get("inspected")):
            return
        upd = {k: v for k, v in r.items() if not str(k).startswith("_")}
        upd.update(type=ftype, reportable=True, inspected=True, inspected_by=REPAIRER, inspected_at=self.now)
        self.meta_updates[r["current"]] = upd

    def _add_meta(self, r: dict, ftype: str):
        row = dp.standardize_data({
            "id": "" if r["shared"] else r["id"], "workflow": r["workflow"], "run": r["run"], "file": r["file"],
            "timestamp": r["timestamp"], "reportable": True, "type": ftype,
            "origin": f"recovered:{r['current']}", "current": r["current"],
        }, default_columns=dp.FILES_TABLE_KEYS)
        row.update(inspected=True, inspected_by=REPAIRER, inspected_at=self.now)
        self.meta_new[r["current"]] = row
        self.known_currents.add(r["current"])

    # ----- summary values -----
    def current_summary(self, row) -> Optional[str]:
        i = row.get("_i")
        v = self.result_changes.get(i, {}).get("summary", row.get("summary"))
        paths = as_list(v)
        return paths[0] if paths else None

    def summary_frame(self, uri: Optional[str], workflow_alt: str) -> Optional[pd.DataFrame]:
        if not uri:
            return None
        if uri not in self.summary_cache:
            df = dp.read_table(uri)
            if not df.empty:
                df.columns = [str(c).lower() for c in df.columns]
                scheme = self.schemes[workflow_alt]
                for field, aliases in scheme.columns.items():
                    if field in df.columns:
                        continue
                    for a in aliases:
                        if a in df.columns:
                            df[field] = df[a]
                            break
                if "id" in df.columns:
                    df["_id_raw"] = df["id"].astype(str)
                    df["id"] = df["id"].astype(str).str.replace(_REPLICATE_RX, "", regex=True)
            self.summary_cache[uri] = df
        df = self.summary_cache[uri]
        return None if df is None or df.empty else df

    def fill_values(self, i, row, scheme, missing: List[str]):
        uri = self.current_summary(row)
        if not uri:
            for f in missing:
                self.note(row, f, "no_summary", "the row has no summary file")
            return
        df = self.summary_frame(uri, row["workflow_alt"])
        if df is None:
            for f in missing:
                self.note(row, f, "summary_unreadable", "couldn't read the summary file", uri)
            return
        if "id" not in df.columns:
            for f in missing:
                self.note(row, f, "no_matching_row", "the summary has no mapped id column", uri)
            return
        hit = df[df["id"] == str(row["id"])]
        if hit.empty and row["id_alt"]:
            hit = df[df["id"].map(lambda x: dp.assign_alt_id(x, row["run"]) or "") == row["id_alt"]]
        if row["workflow_alt"] == "vaper" and "reference" in df.columns:
            hit = hit[hit["reference"].fillna("").astype(str) == str(row.get("reference") or "")]
        if len(hit) != 1:
            status = "no_matching_row" if hit.empty else "multiple_rows"
            for f in missing:
                self.note(row, f, status, f"{len(hit)} line(s) for this sample in the summary", uri)
            return
        line = hit.iloc[0]
        for f in missing:
            if f not in df.columns:
                self.note(row, f, "not_in_summary", f"none of {scheme.columns[f]} is a column of the summary", uri)
                continue
            v = cast_value(f, line[f])
            if v is None:
                self.note(row, f, "empty_in_summary", "", uri)
            elif v is schemas.BAD:
                self.note(row, f, "uncastable", f"{line[f]!r} isn't a valid {SUMMARY_FIELDS[f].type}", uri)
            else:
                self.result_changes[i][f] = v
                self.note(row, f, "filled", "", v if not hasattr(v, "item") else v.item())

    def summary_timestamp(self, uri: str) -> Optional[int]:
        hit = self.meta[self.meta["current"] == uri]["timestamp"]
        if len(hit):
            return int(hit.max())
        if uri in self.meta_new:
            return int(self.meta_new[uri]["timestamp"])
        m = re.search(r"/timestamp=(\d+)/", uri)
        return int(m.group(1)) if m else None

    # ----- main -----
    def _rows(self):
        """(index, row dict, scheme) for each results row with a scheme."""
        for i, row in self.results.iterrows():
            row = row.to_dict()
            row["_i"] = i
            for c in ("id", "id_alt", "run", "workflow_alt", "reference"):
                row[c] = "" if schemas.is_missing(row.get(c)) else str(row.get(c))
            scheme = self.schemes.get(row["workflow_alt"])
            if scheme is not None:
                yield i, row, scheme

    @staticmethod
    def gaps(row, scheme) -> Tuple[List[str], List[str], bool]:
        """(missing file columns, missing summary values, run_timestamp missing) for one row."""
        files = []
        for ftype in scheme.file_types:
            if ftype not in row or not is_empty(row.get(ftype)):
                continue
            if (ftype == "assembly" and row["workflow_alt"] == "vaper"
                    and row.get("reference") in ("", VAPER_NO_REF)):
                continue                                              # VAPER found no reference: no assembly
            files.append(ftype)
        values = [f for f in scheme.value_fields if f in row and is_empty(row.get(f))]
        return files, values, ("run_timestamp" in row and is_empty(row.get("run_timestamp")))

    def overview(self) -> pd.DataFrame:
        """One line per results row with gaps; nothing is looked up, opened or changed."""
        out = []
        for i, row, scheme in self._rows():
            files, values, no_ts = self.gaps(row, scheme)
            if not (files or values or no_ts):
                continue
            out.append({c: row[c] for c in ("workflow_alt", "run", "id", "id_alt", "reference")} | {
                "status": "" if schemas.is_missing(row.get("status")) else str(row.get("status")),
                "missing_files": ";".join(files), "missing_values": ";".join(values),
                "missing_run_timestamp": no_ts, "n_missing": len(files) + len(values) + int(no_ts)})
        cols = ["workflow_alt", "run", "id", "id_alt", "reference", "status", "missing_files", "missing_values",
                "missing_run_timestamp", "n_missing"]
        return pd.DataFrame(out, columns=cols)

    def run(self) -> pd.DataFrame:
        for i, row, scheme in self._rows():
            files, missing, no_ts = self.gaps(row, scheme)
            for ftype in files:
                paths = self.fill_file(i, row, ftype, scheme)
                if paths:
                    self.result_changes[i][ftype] = paths[0] if ftype == "summary" else paths
            if missing:
                self.fill_values(i, row, scheme, missing)
            if no_ts:
                uri = self.current_summary(row)
                ts = self.summary_timestamp(uri) if uri else None
                if ts:
                    self.result_changes[i]["run_timestamp"] = pd.Timestamp(ts, unit="s", tz="UTC")
                    self.note(row, "run_timestamp", "filled", "from the summary file's timestamp", ts)
        return pd.DataFrame(self.report, columns=["workflow_alt", "run", "id", "id_alt", "reference", "item",
                                                  "status", "detail", "value"])

    # ----- output tables -----
    def results_update(self) -> Tuple[pd.DataFrame, List[str]]:
        idx = sorted(self.result_changes)
        if not idx:
            return self.results.iloc[0:0], []
        out = self.results.loc[idx].copy()
        cols = sorted({c for i in idx for c in self.result_changes[i]})
        for c in cols:
            out[c] = out[c].astype(object)
        for i in idx:
            for c, v in self.result_changes[i].items():
                out.at[i, c] = v
        return out, cols


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def _table_version(uri: str) -> Optional[int]:
    try:
        from deltalake import DeltaTable
        return DeltaTable(uri).version()
    except Exception:
        return None


def apply(store: Store, rep: Repairer) -> None:
    meta_uri, res_uri = store.uri(io_ops.FILES_PREFIX), store.uri(io_ops.RESULTS_PREFIX)
    if rep.meta_new or rep.meta_updates:
        print(f"metadata table version before writing: {_table_version(meta_uri)}")
    if rep.meta_new:
        df = dp.clean_dataframe(pd.DataFrame(list(rep.meta_new.values())))
        io_ops.write_delta(df, meta_uri, key_cols=dp.FILES_TABLE_MERGE_KEYS, partition_by=dp.FILES_TABLE_PARTITIONS,
                           table="metadata", update_cols=dp.FILES_TABLE_INGEST_UPDATE_COLS)
        print(f"  added {len(df)} metadata row(s)")
    if rep.meta_updates:
        cols = [f.name for f in schemas.METADATA_FIELDS]
        df = pd.DataFrame(list(rep.meta_updates.values()))
        df = df[[c for c in cols if c in df.columns]]
        io_ops.write_delta(df, meta_uri, key_cols=dp.FILES_TABLE_MERGE_KEYS, partition_by=dp.FILES_TABLE_PARTITIONS,
                           table="metadata", update_cols=dp.FILES_TABLE_DASHBOARD_UPDATE_COLS)
        print(f"  updated {len(df)} metadata row(s) (type/reportable/inspected)")
    res, cols = rep.results_update()
    if len(res):
        print(f"results table version before writing: {_table_version(res_uri)}")
        fields = [f.name for f in schemas.RESULTS_FIELDS]
        io_ops.write_delta(res[[c for c in fields if c in res.columns]], res_uri,
                           key_cols=dp.RESULTS_TABLE_MERGE_KEYS, partition_by=dp.RESULTS_TABLE_PARTITIONS,
                           table="results", update_cols=cols)
        print(f"  updated {len(res)} results row(s): {', '.join(cols)}")


def print_overview(ov: pd.DataFrame, n_rows: int, out: str) -> int:
    ov.to_csv(out, index=False)
    if ov.empty:
        print(f"No gaps in {n_rows} results row(s).")
        return 0
    print(f"{len(ov)} of {n_rows} results row(s) have gaps.\n")
    print("Rows by workflow and status:")
    print(ov.groupby(["workflow_alt", "status"]).size().rename("rows").to_string())
    items = pd.concat([ov["missing_files"].str.split(";").explode(), ov["missing_values"].str.split(";").explode(),
                       pd.Series(["run_timestamp"] * int(ov["missing_run_timestamp"].sum()), dtype=object)])
    items = items[items.astype(bool)]
    print("\nRows missing each item:")
    print(items.value_counts().rename("rows").to_string())
    runs = ov.groupby(["workflow_alt", "run"]).agg(rows=("id", "size"), gaps=("n_missing", "sum"))
    print(f"\nRuns with the most gaps (of {len(runs)}):")
    print(runs.sort_values("gaps", ascending=False).head(15).to_string())
    print(f"\nOne line per row: {out}. Nothing was looked up or changed; run without --overview for a dry run.")
    return 1


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bucket", required=True, help="results bucket (or a local folder)")
    ap.add_argument("--workflow-alt", nargs="+", help="only these workflows")
    ap.add_argument("--run", nargs="+", help="only these runs")
    ap.add_argument("--accepted-only", action="store_true",
                    help="only repair accepted results (status=accept); rejected rows are left alone")
    ap.add_argument("--schemes", default="schemes", help="scheme folder (default ./schemes)")
    ap.add_argument("--out", help="report CSV (default repair_report.csv, or repair_overview.csv with --overview)")
    ap.add_argument("--overview", action="store_true",
                    help="only list the rows with gaps and what each is missing: reads the results table and "
                         "schemes, looks nothing up, opens no files and writes nothing (not even a dry run)")
    ap.add_argument("--apply", action="store_true", help="write the fixes (default: dry run)")
    a = ap.parse_args(argv)
    if a.overview and a.apply:
        ap.error("--overview only reports; run again without it to --apply")
    a.out = a.out or ("repair_overview.csv" if a.overview else "repair_report.csv")

    store = Store(a.bucket)
    schemes = load_schemes(a.schemes)
    if not schemes:
        ap.error(f"no workflow schemes found in {os.path.abspath(a.schemes)} (run from the repo root or set --schemes)")
    wfs = a.workflow_alt or sorted(schemes)
    filters = [("workflow_alt", "in", wfs)]
    # status is a partition column of the results table, so this only reads the accepted partitions.
    res_filters = filters + ([("status", "=", "accept")] if a.accepted_only else [])
    results = io_ops.read_delta_as_pandas(store.uri(io_ops.RESULTS_PREFIX), filters=res_filters)
    if a.run:
        results = results[results["run"].isin(a.run)]
    if a.overview:
        no_meta = pd.DataFrame(columns=["id", "id_alt", "workflow", "workflow_alt", "run", "type", "origin",
                                        "current", "file", "timestamp"])               # nothing to look things up in
        return print_overview(Repairer(store, schemes, no_meta, results).overview(), len(results), a.out)
    meta = io_ops.read_delta_as_pandas(store.uri(io_ops.FILES_PREFIX), filters=filters)
    print(f"{len(results)} {'accepted ' if a.accepted_only else ''}results row(s), {len(meta)} metadata row(s), "
          f"schemes: {', '.join(wfs)}")

    rep = Repairer(store, schemes, meta, results)
    report = rep.run()
    report.to_csv(a.out, index=False)

    if report.empty:
        print("No gaps found.")
        return 0
    print("\nBy item and status:")
    print(report.groupby(["item", "status"]).size().rename("count").to_string())
    res, cols = rep.results_update()
    print(f"\nWould fill {len(res)} results row(s) ({', '.join(cols) or 'nothing'}); "
          f"add {len(rep.meta_new)} and update {len(rep.meta_updates)} metadata row(s). Report: {a.out}")
    if a.apply:
        apply(store, rep)
    else:
        print("Dry run: add --apply to write.")
    unresolved = report[~report["status"].isin(["filled", "filled_from_metadata", "filled_from_data_dir"])]
    return 1 if len(unresolved) else 0


if __name__ == "__main__":
    sys.exit(main())
