#!/usr/bin/env python3
"""
Check that the results bucket's three layers agree, and that both tables match
their schemas (shared/schemas.py):

    data/              transferred objects
    tables/metadata/   one row per file; `current` points into data/
    tables/results/    one row per reviewed result

Checks
------
Schema (both tables)
  T1 schema_mismatch       live Delta schema differs from shared/schemas.py
  T2 null_required         null/blank in a column that must have a value
  T3 bad_status            results status not accept/reject, accept == reject,
                           or status disagreeing with accept
Metadata <-> data
  M1 missing_object        `current` has no object under data/
  M2 untracked_object      object under data/ with no metadata row (unfiltered runs only)
  M3 path_mismatch         id/workflow/run/file/timestamp in the key disagree with the row
                           (reference rows are exempt: see below)
  M4 duplicate_current     same `current` on more than one metadata row (reference rows
                           pointing at another row's object are allowed)
  M5 duplicate_file_row    more than one metadata row per merge key
Results <-> metadata
  R1 unknown_path          results path isn't a metadata `current`
  R2 wrong_sample          path belongs to another id/id_alt/run (run-level files may be shared in a run;
                           a path is fine if any metadata row for it matches the result)
  R3 wrong_type            path's metadata `type` differs from its results column
  R4 not_marked_inspected  path in results but metadata `inspected` is False
  R5 inspected_not_in_results  reportable, inspected sample file in no results row
  R6 duplicate_result_row  more than one results row per merge key
  R7 missing_type          empty results cell while metadata has a reportable file of that type
Results <-> data
  D1 results_path_missing  results path with no object under data/
Schemes (schemes/*.json, matched on "workflow" == workflow_alt)
  S1 no_scheme             workflow_alt with no scheme
  S2 type_not_in_scheme    reportable metadata file with a type the scheme doesn't define
  S3 qc_disagrees          status differs from the scheme's qc_criteria (overrides allowed)

Usage
-----
  python -m validate --bucket my-res-bucket --out s3://my-res-bucket/reports/validation/2026-12-21
  python -m validate --bucket my-res-bucket --workflow-alt vaper --skip-data --out report/
  python -m validate --bucket my-res-bucket --notify          # email summary (VALIDATION_TOPIC_ARN)

--bucket also accepts a local directory laid out like the bucket (for tests).
Exit code 1 if any error-level finding, else 0.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import warnings
from datetime import datetime, timezone
from pathlib import Path

import fsspec
import numpy as np
import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable

from shared import config, notify, schemas
from shared.data_processing import FILES_TABLE_MERGE_KEYS, RESULTS_TABLE_MERGE_KEYS

DATA_PREFIX = "data"
FILES_PREFIX = "tables/metadata"
RESULTS_PREFIX = "tables/results"

CHECKS = {
    # code: (name, severity)
    "T1": ("schema_mismatch", "error"),
    "T2": ("null_required", "error"),
    "T3": ("bad_status", "error"),
    "M1": ("missing_object", "error"),
    "M2": ("untracked_object", "warning"),
    "M3": ("path_mismatch", "error"),
    "M4": ("duplicate_current", "error"),
    "M5": ("duplicate_file_row", "error"),
    "R1": ("unknown_path", "error"),
    "R2": ("wrong_sample", "error"),
    "R3": ("wrong_type", "warning"),
    "R4": ("not_marked_inspected", "error"),
    "R5": ("inspected_not_in_results", "error"),
    "R6": ("duplicate_result_row", "error"),
    "R7": ("missing_type", "warning"),
    "D1": ("results_path_missing", "error"),
    "S1": ("no_scheme", "warning"),
    "S2": ("type_not_in_scheme", "warning"),
    "S3": ("qc_disagrees", "warning"),
}
ORDER = "TMRDS"


# ---------- helpers ----------
def base_uri(bucket: str) -> str:
    b = bucket.rstrip("/")
    if "://" in b or b.startswith("/") or b.startswith("."):
        return b
    return f"s3://{b}"


def to_key(path: str) -> str:
    """'s3://bucket/data/…' -> 'data/…' (bucket-relative key)."""
    p = str(path).strip()
    i = p.find(f"/{DATA_PREFIX}/")
    return p[i + 1:] if i >= 0 else p.split("://", 1)[-1]


def parse_paths(cell) -> list:
    if isinstance(cell, (list, tuple, np.ndarray)):
        return [str(x) for x in cell if x is not None and str(x).strip()]
    if schemas.is_missing(cell):
        return []
    v = schemas.parse_path_list(cell)
    return [] if v is None or v is schemas.BAD else v


def as_str(s: pd.Series) -> pd.Series:
    return s.astype("string").fillna("").str.strip()


def truthy(s: pd.Series) -> pd.Series:
    return s.astype("string").str.strip().str.lower().isin(["true", "1", "t", "yes"])


def is_reference(meta: pd.DataFrame) -> pd.Series:
    """Reference rows point at an object another row already stored.

    prod2res writes one when a run's manifest names reads that are already in
    the results bucket (e.g. synced from BaseSpace): nothing is copied, and
    origin == current. Their key belongs to the row that stored the object.
    """
    if "origin" not in meta.columns:
        return pd.Series(False, index=meta.index)
    return as_str(meta["origin"]).eq(as_str(meta["current"]))


def read_delta(uri: str, workflow_alt):
    dt = DeltaTable(uri)
    parts = set(dt.metadata().partition_columns)
    filt = [("workflow_alt", "=", workflow_alt)] if workflow_alt and "workflow_alt" in parts else None
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        df = dt.to_pandas(filters=filt)
    return dt, df.reset_index(drop=True)


def list_data_keys(base: str, listing) -> set:
    if listing:
        lst = pd.read_csv(listing, header=None, dtype=str)
        col = 1 if lst.shape[1] > 1 else 0  # S3 Inventory CSV: bucket,key,...
        return {to_key(k) for k in lst[col].dropna()}
    fs, root = fsspec.core.url_to_fs(f"{base}/{DATA_PREFIX}")
    root = root.rstrip("/")
    return {f"{DATA_PREFIX}/{p[len(root):].lstrip('/')}" for p in fs.find(root)}


def load_schemes(scheme_dir: Path) -> dict:
    out = {}
    for f in sorted(Path(scheme_dir).glob("*.json")):
        sc = json.loads(f.read_text())
        wf = sc.get("workflow")
        if not wf:
            continue
        types = list(dict.fromkeys(r["type"] for r in sc.get("reportable_files", []) if r.get("type")))
        if "raw_reads" not in types:
            types.append("raw_reads")  # the dashboard always adds it
        raw_to_new = {}
        for new, old in (sc.get("summary_columns") or {}).items():
            for o in ([old] if isinstance(old, str) else old):
                raw_to_new[str(o).lower()] = str(new).lower()
        out[wf] = {"types": types, "qc": sc.get("qc_criteria") or [], "raw_to_new": raw_to_new,
                   "summary_cols": [str(k).lower() for k in (sc.get("summary_columns") or {})]}
    if not out:
        raise SystemExit(f"No schemes found in {scheme_dir}")
    return out


# ---------- schema checks ----------
def check_schema(table: str, dt: DeltaTable, df: pd.DataFrame, findings: dict):
    expected = {f.name: f.type for f in schemas.FIELDS_BY_TABLE[table]}
    sch = dt.schema()
    live_schema = pa.schema(sch.to_arrow()) if hasattr(sch, "to_arrow") else sch.to_pyarrow()
    live = {f.name: f.type for f in live_schema}

    def norm(t):
        s = str(t)
        return s.replace("large_", "").replace("string_view", "string").replace("item: string", "element: string")

    rows = []
    for name, t in expected.items():
        if name not in live:
            rows.append({"table": table, "column": name, "expected": str(t), "found": "missing"})
        elif norm(live[name]) != norm(t):
            rows.append({"table": table, "column": name, "expected": str(t), "found": str(live[name])})
    for name in live:
        if name not in expected:
            rows.append({"table": table, "column": name, "expected": "not in schema", "found": str(live[name])})
    findings.setdefault("T1", []).append(pd.DataFrame(rows, columns=["table", "column", "expected", "found"]))

    rows = []
    for f in schemas.FIELDS_BY_TABLE[table]:
        if f.nullable or f.name not in df.columns:
            continue
        col = df[f.name]
        blank = col.isna()
        if f.default is None and f.type == schemas.STRING:
            blank |= as_str(col).eq("")
        for i in df.index[blank]:
            rows.append({"table": table, "column": f.name, "row": i,
                         "id": df.at[i, "id"] if "id" in df.columns else "",
                         "run": df.at[i, "run"] if "run" in df.columns else ""})
    findings.setdefault("T2", []).append(pd.DataFrame(rows, columns=["table", "column", "row", "id", "run"]))


def check_status(res: pd.DataFrame, findings: dict):
    if res.empty or "status" not in res.columns:
        findings["T3"] = pd.DataFrame()
        return
    status = as_str(res["status"]).str.lower()
    acc, rej = truthy(res["accept"]), truthy(res["reject"])
    bad = ~status.isin(schemas.RESULTS_STATUS_VALUES) | (acc == rej) | (acc != status.eq("accept"))
    cols = [c for c in ("id", "id_alt", "run", "workflow_alt", "reference", "status", "accept", "reject")
            if c in res.columns]
    findings["T3"] = res.loc[bad, cols]


# ---------- metadata vs data ----------
def check_metadata_vs_data(meta, data_keys, findings, scoped):
    meta = meta.assign(_key=meta["current"].map(to_key))
    findings["M1"] = meta.loc[~meta["_key"].isin(data_keys), ["id", "id_alt", "run", "type", "current"]]
    if not scoped:
        tracked = set(meta["_key"])
        findings["M2"] = pd.DataFrame({"key": sorted(k for k in data_keys if k not in tracked)})
    frames = []
    own = meta[~is_reference(meta)]
    for col in ("id", "workflow", "run", "file", "timestamp"):
        if col not in own.columns:
            continue
        kv = own["_key"].str.extract(rf"(?:^|/){col}=([^/]*)", expand=False)
        rv = own[col].astype("string").fillna("")
        bad = kv.notna() & (kv != rv)
        frames.append(pd.DataFrame({"current": own.loc[bad, "current"], "field": col,
                                    "row_value": rv[bad], "key_value": kv[bad]}))
    findings["M3"] = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def check_metadata_dupes(meta, findings):
    # Only rows that own their object count: any number of reference rows may
    # point at it, but two owning rows for one object is a duplicate.
    own = meta[~is_reference(meta)]
    dup_currents = set(own.loc[own.duplicated("current", keep=False), "current"])
    dup = meta[meta["current"].isin(dup_currents)]
    findings["M4"] = dup[["current", "id", "id_alt", "run", "type", "inspected"]].sort_values("current")
    keys = [k for k in FILES_TABLE_MERGE_KEYS if k in meta.columns]
    d2 = meta[meta.duplicated(keys, keep=False)]
    findings["M5"] = d2[keys + ["inspected"]].sort_values(keys)


# ---------- results vs metadata ----------
def explode_results(res, schemes):
    all_types = list(dict.fromkeys(t for sc in schemes.values() for t in sc["types"]))
    rows, cols_by_row = [], {}
    for i, r in res.iterrows():
        sc = schemes.get(r.get("workflow_alt", ""))
        types = sc["types"] if sc else all_types
        cols_by_row[i] = [c for c in types if c in res.columns]
        for c in cols_by_row[i]:
            for p in parse_paths(r[c]):
                rows.append({"_row": i, "id": r["id"], "id_alt": r["id_alt"], "run": r["run"],
                             "column": c, "path": p, "_key": to_key(p)})
    long = pd.DataFrame(rows, columns=["_row", "id", "id_alt", "run", "column", "path", "_key"])
    return long, cols_by_row


def check_results_vs_metadata(res, meta, schemes, findings):
    long, cols_by_row = explode_results(res, schemes)
    meta = meta.assign(_key=meta["current"].map(to_key))

    known = long["_key"].isin(set(meta["_key"]))
    findings["R1"] = long.loc[~known, ["id", "id_alt", "run", "column", "path"]]

    # A path can have several metadata rows (the row that stored it plus
    # reference rows). Each result path is judged against its best row: one
    # for the same sample, else a run-level row of the same run, else any.
    cand = (long[known].reset_index().rename(columns={"index": "_long"})
            .merge(meta[["_key", "id", "id_alt", "run", "type", "inspected"]], on="_key", suffixes=("", "_meta")))
    same_sample = (cand["id"] == cand["id_meta"]) & (cand["id_alt"] == cand["id_alt_meta"]) & (cand["run"] == cand["run_meta"])
    run_level = (cand["id_alt_meta"] == "") & (cand["run"] == cand["run_meta"])
    cand["_rank"] = np.where(same_sample, 0, np.where(run_level, 1, 2))
    j = cand.sort_values(["_long", "_rank"]).drop_duplicates("_long", keep="first")
    findings["R2"] = j.loc[j["_rank"] == 2,
                           ["id", "id_alt", "run", "column", "path", "id_meta", "id_alt_meta", "run_meta"]]
    findings["R3"] = j.loc[j["column"] != j["type"], ["id", "id_alt", "run", "column", "type", "path"]]
    findings["R4"] = j.loc[~truthy(j["inspected"]), ["id", "id_alt", "run", "column", "path"]]

    insp = meta[truthy(meta["reportable"]) & truthy(meta["inspected"]) & (meta["id_alt"] != "")]
    findings["R5"] = insp.loc[~insp["_key"].isin(set(long["_key"])), ["id", "id_alt", "run", "type", "current"]]

    keys = [k for k in RESULTS_TABLE_MERGE_KEYS if k in res.columns]
    dup = res[res.duplicated(keys, keep=False)]
    findings["R6"] = dup[keys + [c for c in ("status", "inspected_at") if c in res.columns]].sort_values(keys)

    have = set(zip(long["_row"], long["column"]))
    avail = set(map(tuple, meta.loc[truthy(meta["reportable"]) & (meta["id_alt"] != ""),
                                    ["id", "id_alt", "run", "type"]].itertuples(index=False)))
    rows = [{"id": r["id"], "id_alt": r["id_alt"], "run": r["run"], "column": c}
            for i, r in res.iterrows() for c in cols_by_row[i]
            if (i, c) not in have and (r["id"], r["id_alt"], r["run"], c) in avail]
    findings["R7"] = pd.DataFrame(rows, columns=["id", "id_alt", "run", "column"])
    return long


# ---------- scheme checks ----------
def qc_pass(row, sc):
    for rule in sc["qc"]:
        col = sc["raw_to_new"].get(str(rule.get("column", "")).lower().strip())
        if not col or col not in row.index:
            return None
        val = row[col]
        if schemas.is_missing(val):
            return False
        if rule.get("equals") is not None and str(val) != str(rule["equals"]):
            return False
        for bound, worse in (("min_value", lambda v, b: v < b), ("max_value", lambda v, b: v > b)):
            if rule.get(bound) is not None:
                try:
                    if worse(float(val), float(rule[bound])):
                        return False
                except (TypeError, ValueError):
                    return False
    return True


def check_schemes(res, meta, schemes, findings):
    wfs = set(res.get("workflow_alt", pd.Series(dtype=str))) | set(meta.get("workflow_alt", pd.Series(dtype=str)))
    findings["S1"] = pd.DataFrame({"workflow_alt": sorted(w for w in wfs if w and w not in schemes)})

    rep = meta[truthy(meta["reportable"])]
    bad = [w in schemes and t not in schemes[w]["types"] for w, t in zip(rep["workflow_alt"], rep["type"])]
    findings["S2"] = rep.loc[bad, ["workflow_alt", "id", "id_alt", "run", "type", "current"]]

    rows = []
    for _, r in res.iterrows():
        sc = schemes.get(r.get("workflow_alt", ""))
        if not sc or not sc["qc"]:
            continue
        p = qc_pass(r, sc)
        if p is None:
            continue
        expected = "accept" if p else "reject"
        if str(r["status"]).strip().lower() != expected:
            rows.append({"id": r["id"], "id_alt": r["id_alt"], "run": r["run"],
                         "workflow_alt": r["workflow_alt"], "reference": r.get("reference", ""),
                         "status": r["status"], "qc_says": expected})
    findings["S3"] = pd.DataFrame(rows)


# ---------- report ----------
def summarize(findings: dict) -> list:
    out = []
    for code in sorted(findings, key=lambda c: (ORDER.index(c[0]), c)):
        name, sev = CHECKS[code]
        out.append((code, name, sev, len(findings[code])))
    return out


def summary_text(base, summary, counts, out_dir, findings, examples=10) -> str:
    errors = sum(n for _, _, sev, n in summary if sev == "error")
    warns = sum(n for _, _, sev, n in summary if sev == "warning")
    lines = [
        f"Results bucket validation: {base}",
        f"Run at: {datetime.now(timezone.utc):%Y-%m-%d %H:%M UTC}",
        f"Rows: metadata {counts['metadata']:,}, results {counts['results']:,}"
        + (f", data objects {counts['data']:,}" if counts.get("data") is not None else ""),
        f"Findings: {errors:,} error(s), {warns:,} warning(s)",
        f"Full report: {out_dir}",
        "",
        f"{'check':<6}{'name':<27}{'severity':<10}{'count':>9}",
    ]
    lines += [f"{c:<6}{n:<27}{s:<10}{k:>9,}" for c, n, s, k in summary]
    for code, name, sev, n in summary:
        if n and sev == "error":
            lines += ["", f"{code} {name}: first {min(n, examples)} of {n:,}",
                      findings[code].head(examples).to_string(index=False, max_colwidth=90)]
    return "\n".join(lines)


def run(bucket, workflow_alt=None, skip_data=False, data_listing=None, schemes_dir=None, out=None,
        notify_email=False, tables_root=None):
    base = base_uri(bucket)
    troot = base_uri(tables_root) if tables_root else base
    schemes_dir = Path(schemes_dir or config.env("SCHEMES_DIR", "schemes"))
    schemes_ = load_schemes(schemes_dir)

    mdt, meta = read_delta(f"{troot}/{FILES_PREFIX}", workflow_alt)
    rdt, res = read_delta(f"{troot}/{RESULTS_PREFIX}", workflow_alt)
    for df in (meta, res):
        for c in ("id", "id_alt", "run", "workflow_alt", "type", "reference"):
            if c in df.columns:
                df[c] = as_str(df[c])
    counts = {"metadata": len(meta), "results": len(res), "data": None}

    findings: dict = {}
    check_schema("metadata", mdt, meta, findings)
    check_schema("results", rdt, res, findings)
    findings["T1"] = pd.concat(findings["T1"], ignore_index=True)
    findings["T2"] = pd.concat(findings["T2"], ignore_index=True)
    check_status(res, findings)
    check_metadata_dupes(meta, findings)
    long = check_results_vs_metadata(res, meta, schemes_, findings)
    check_schemes(res, meta, schemes_, findings)
    if not skip_data:
        keys = list_data_keys(base, data_listing)
        counts["data"] = len(keys)
        check_metadata_vs_data(meta, keys, findings, scoped=bool(workflow_alt))
        findings["D1"] = long.loc[~long["_key"].isin(keys), ["id", "id_alt", "run", "column", "path"]]

    out = (out or f"{base}/reports/validation/{datetime.now(timezone.utc):%Y-%m-%d}").rstrip("/")
    summary = summarize(findings)
    for code, name, _, n in summary:
        if n:
            with fsspec.open(f"{out}/{code}_{name}.csv", "w", auto_mkdir=True) as fh:
                findings[code].to_csv(fh, index=False)
    text = summary_text(troot if troot != base else base, summary, counts, out, findings)
    with fsspec.open(f"{out}/summary.txt", "w", auto_mkdir=True) as fh:
        fh.write(text)
    print(text)

    errors = sum(n for _, _, sev, n in summary if sev == "error")
    if notify_email:
        warns = sum(n for _, _, sev, n in summary if sev == "warning")
        notify.publish(f"validation {datetime.now(timezone.utc):%Y-%m-%d}: {errors} errors, {warns} warnings",
                       text, topic_env="VALIDATION_TOPIC_ARN")
    return errors, findings


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bucket", default=config.env("DEST_BUCKET"),
                    help="results bucket name, s3:// URI or local directory (default: $DEST_BUCKET)")
    ap.add_argument("--workflow-alt", help="limit to one workflow_alt")
    ap.add_argument("--data-listing", help="S3 Inventory CSV or key list instead of listing data/")
    ap.add_argument("--skip-data", action="store_true", help="skip data/ checks (M1-M3, D1)")
    ap.add_argument("--schemes", help="scheme directory (default: $SCHEMES_DIR or ./schemes)")
    ap.add_argument("--out", help="report location (default: <bucket>/reports/validation/<date>)")
    ap.add_argument("--tables-root", help="read tables/ from here instead of the bucket (e.g. a rebuild dry run)")
    ap.add_argument("--notify", action="store_true", help="email the summary to $VALIDATION_TOPIC_ARN")
    ap.add_argument("--exit-zero", action="store_true",
                    help="exit 0 even with findings (scheduled runs: only a crash should fail the job)")
    a = ap.parse_args(argv)
    if not a.bucket:
        ap.error("--bucket or $DEST_BUCKET is required")
    errors, _ = run(a.bucket, a.workflow_alt, a.skip_data, a.data_listing, a.schemes, a.out, a.notify,
                    a.tables_root)
    return 1 if errors and not a.exit_zero else 0


if __name__ == "__main__":
    sys.exit(main())
