#!/usr/bin/env python3
"""
One-time rebuild of the metadata and results Delta tables with enforced types
(v2.2.0). Run it in the maintenance window, with ingest paused, right before
deploying v2.2.0. See claude/plan-typed-tables-v2.2.md section 5.

What it does
------------
1. Reads tables/metadata and tables/results and records their Delta versions.
2. Metadata
   - blank keys -> "" ; blank `type` -> "other" ; ISO `inspected_at` -> timestamp
   - drops MycoSNP rows (none expected)
   - collapses rows that repeat a merge key (FILES_TABLE_MERGE_KEYS, which no
     longer includes `type`), keeping an inspected row if any is inspected
3. Results
   - file columns: Python list text / JSON text -> list<string>;
     `summary` unwrapped to a single path
   - "True"/"False" -> bool; status/accept/reject made consistent
   - `reference` = "" where missing
   - repairs rows damaged by v2.0's summary merge (Mar-Jul 2026), which matched
     summary rows by substring and copied the summary's `id` over the row's:
       * no match  -> `id` was nulled: restored from the metadata table
         (same workflow_alt/run/id_alt), else id_alt
       * several matches -> every summary column held ';'-joined values (with
         repeats removed, so positions don't line up): `id` is restored the same
         way and the summary values are re-read from the row's summary file by
         exact id, as the current dashboard does; left empty if that fails
   - drops MycoSNP rows
   - de-duplicates on the new merge key (id, id_alt, run, workflow_alt, reference):
       * exact repeats (same key, same files) - the old append-on-every-submit bug -
         keep the newest
       * VAPER rows from v2.0 with no reference that still collide get the
         assembly's file stem as `reference`, so distinct results stay distinct
       * any other collision keeps the newest decision; the dropped rows are
         listed in the report
4. Casts both to shared/schemas.py. Any value that can't be cast stops the run
   before anything is written (unless --coerce-summary, which nulls uncastable
   *summary* values and lists every one in the report).
5. Writes:
   --dry-run   to <bucket>/rebuild-dryrun/<timestamp>/tables/... (live tables untouched)
   otherwise   backs up tables/metadata and tables/results to
               <bucket>/backups/<timestamp>/tables/, checks the live versions haven't
               moved since step 1, then overwrites both tables in place.
6. Writes a report (summary.json + CSVs) to <bucket>/reports/rebuild/<timestamp>/.

Usage (from the repo root, with AWS credentials for the results bucket)
-----
  PYTHONPATH=src python helpers/rebuild_tables.py --bucket my-res-bucket --dry-run
  PYTHONPATH=src python -m validate --bucket my-res-bucket \\
      --tables-root s3://my-res-bucket/rebuild-dryrun/<timestamp> --out <report dir>
  PYTHONPATH=src python helpers/rebuild_tables.py --bucket my-res-bucket --yes

--bucket also accepts a local directory laid out like the bucket (for rehearsal).
"""
from __future__ import annotations

import argparse
import json
import re
import shutil
from concurrent.futures import ThreadPoolExecutor
import sys
from datetime import datetime, timezone
from pathlib import Path

import fsspec
import numpy as np
import pandas as pd
from deltalake import DeltaTable, write_deltalake

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
from shared import schemas  # noqa: E402
from shared.data_processing import (  # noqa: E402
    FILES_TABLE_MERGE_KEYS,
    FILES_TABLE_PARTITIONS,
    RESULTS_TABLE_MERGE_KEYS,
    RESULTS_TABLE_PARTITIONS,
    assign_alt_id,
    extract_stem,
    read_table as read_summary_file,
)

FILES_PREFIX = "tables/metadata"
RESULTS_PREFIX = "tables/results"
REMOVED_WORKFLOWS = {"mycosnp"}
RESULT_FILE_COLS = [f.name for f in schemas.RESULTS_FILE_FIELDS if f.type == schemas.STRING_LIST]
DEFAULT_SCHEMES = Path(__file__).resolve().parent.parent / "schemes"
REPLICATE_RX = re.compile(r"_T\d+$")


def base_uri(bucket: str) -> str:
    b = bucket.rstrip("/")
    return b if ("://" in b or b.startswith("/") or b.startswith(".")) else f"s3://{b}"


def read_table(uri: str):
    dt = DeltaTable(uri)
    return dt.version(), dt.to_pandas()


def blank(s: pd.Series) -> pd.Series:
    return s.map(schemas.is_missing)


def sort_ts(df: pd.DataFrame, col: str) -> pd.Series:
    return pd.to_datetime(df[col], utc=True, errors="coerce") if col in df.columns else pd.Series(pd.NaT, index=df.index)


def path_tuple(v) -> tuple:
    r = schemas.parse_path_list(v) if not schemas.is_missing(v) or isinstance(v, (list, np.ndarray)) else None
    return tuple(sorted(r)) if isinstance(r, list) else ()


# ---------------------------------------------------------------------------
# Metadata
# ---------------------------------------------------------------------------
def transform_metadata(df: pd.DataFrame, report: dict) -> pd.DataFrame:
    df = df.copy()
    report["metadata_rows_in"] = len(df)

    known = {f.name for f in schemas.METADATA_FIELDS}
    extra = [c for c in df.columns if c not in known]
    report["metadata_dropped_columns"] = extra
    df = df.drop(columns=extra)

    wf = df["workflow_alt"].astype("string").fillna("").str.strip().str.lower()
    removed = wf.isin(REMOVED_WORKFLOWS)
    report["metadata_removed_workflow_rows"] = int(removed.sum())
    df = df[~removed]

    # Key columns: "" not null. type: "other" when blank.
    for c in ("id", "id_alt", "workflow", "workflow_alt"):
        df[c] = df[c].where(~blank(df[c]), "").astype(str).str.strip()
    df["type"] = df["type"].where(~blank(df["type"]), "other").astype(str).str.strip()
    for c in ("run", "file", "origin", "current"):
        df[c] = df[c].astype("string").str.strip()

    # Terra re-copy check (plan section 2): same origin stored under several paths.
    per_origin = df.groupby("origin")["current"].nunique()
    multi = per_origin[per_origin > 1]
    report["metadata_origins_with_multiple_copies"] = int(len(multi))
    report["_metadata_multi_origin"] = (
        df[df["origin"].isin(multi.index)][["workflow_alt", "run", "id", "origin", "current", "timestamp"]]
        .sort_values(["origin", "timestamp"])
    )

    # Collapse repeated merge keys; prefer an inspected row, then the newest decision.
    df["_insp"] = schemas_truthy(df["inspected"])
    df["_ts"] = sort_ts(df, "inspected_at")
    df = df.sort_values(["_insp", "_ts"], ascending=[False, False], na_position="last", kind="stable")
    dup = df.duplicated(FILES_TABLE_MERGE_KEYS, keep="first")
    report["metadata_duplicate_rows_removed"] = int(dup.sum())
    report["_metadata_duplicates"] = df[dup].drop(columns=["_insp", "_ts"])
    df = df[~dup].drop(columns=["_insp", "_ts"])

    report["metadata_rows_out"] = len(df)
    return df.reset_index(drop=True)


def schemas_truthy(s: pd.Series) -> pd.Series:
    return s.astype("string").str.strip().str.lower().isin(["true", "1", "t", "yes"])


# ---------------------------------------------------------------------------
# Results
# ---------------------------------------------------------------------------
def transform_results(df: pd.DataFrame, report: dict, drop_unknown: bool,
                      unknown_audit_time: str | None, meta: pd.DataFrame | None = None,
                      summary_maps: dict | None = None) -> pd.DataFrame:
    df = df.copy()
    report["results_rows_in"] = len(df)

    # Column names: summary keys are lower-case in the schema.
    lower = {c: c.lower() for c in df.columns}
    clashes = [c for c in set(lower.values()) if list(lower.values()).count(c) > 1]
    if clashes:
        raise SystemExit(f"Results columns differ only by case: {clashes}. Resolve before rebuilding.")
    df = df.rename(columns=lower)

    known = {f.name for f in schemas.RESULTS_FIELDS}
    extra = [c for c in df.columns if c not in known]
    nonempty_extra = [c for c in extra if not blank(df[c]).all()]
    report["results_unknown_columns"] = {c: int((~blank(df[c])).sum()) for c in extra}
    if nonempty_extra and not drop_unknown:
        raise SystemExit(
            f"Results has columns that aren't in shared/schemas.py and hold data: {nonempty_extra}. "
            "Add them to the schema, or rerun with --drop-unknown-columns (the values stay in the backup)."
        )
    df = df.drop(columns=extra)

    wf = df["workflow_alt"].astype("string").fillna("").str.strip().str.lower()
    removed = wf.isin(REMOVED_WORKFLOWS)
    report["results_removed_workflow_rows"] = int(removed.sum())
    df = df[~removed].copy()

    for c in ("id", "id_alt", "run", "workflow_alt"):
        df[c] = df[c].where(~blank(df[c]), "").astype(str).str.strip()
    if "reference" not in df.columns:
        df["reference"] = ""
    df["reference"] = df["reference"].where(~blank(df["reference"]), "").astype(str).str.strip()
    for c in schemas.summary_field_names():
        if c not in df.columns:
            df[c] = None


    # summary: one path. v2.0 stored it as a one-element JSON list.
    if "summary" in df.columns:
        def one_path(v):
            if not isinstance(v, (list, np.ndarray)) and schemas.is_missing(v):
                return None
            p = schemas.parse_path_list(v)
            if p is schemas.BAD or not p:
                return v if isinstance(v, str) else None
            return p[0] if len(p) == 1 else "|".join(p)  # >1 reported below
        parsed = df["summary"].map(one_path)
        multi = parsed.astype("string").str.contains(r"\|", na=False)
        report["results_summary_with_multiple_paths"] = int(multi.sum())
        df["summary"] = parsed.where(~multi, parsed.str.split("|").str[0])

    # Needs `summary` unwrapped to a single path (above).
    if meta is not None:
        df = repair_v20_summary_merge(df, meta, summary_maps or {}, report)

    # Decision columns
    status = df.get("status", pd.Series(pd.NA, index=df.index)).astype("string").str.strip().str.lower()
    acc_raw = df.get("accept", pd.Series(pd.NA, index=df.index))
    acc = acc_raw.map(lambda v: None if schemas.is_missing(v) else schemas._to_bool(v))
    acc = acc.where(acc.isin([True, False]), status.eq("accept").where(status.isin(["accept", "reject"])))
    df["accept"] = acc
    df["reject"] = acc.map(lambda v: None if v is None or pd.isna(v) else (not v))
    df["status"] = acc.map(lambda v: None if v is None or pd.isna(v) else ("accept" if v else "reject"))
    report["results_status_disagreed_with_accept"] = int(
        (status.isin(["accept", "reject"]) & (status != df["status"].astype("string"))).sum()
    )

    # Audit columns (non-nullable going forward)
    missing_by = blank(df.get("inspected_by", pd.Series(pd.NA, index=df.index)))
    missing_at = sort_ts(df, "inspected_at").isna()
    report["results_missing_inspected_by"] = int(missing_by.sum())
    report["results_missing_inspected_at"] = int(missing_at.sum())
    if (missing_by.any() or missing_at.any()):
        if not unknown_audit_time:
            raise SystemExit(
                f"{int(missing_by.sum())} results row(s) lack inspected_by and {int(missing_at.sum())} lack "
                "inspected_at, which are now required. Rerun with --unknown-audit-time <ISO time> to fill "
                "them (inspected_by becomes 'unknown')."
            )
        df["inspected_by"] = df.get("inspected_by", pd.Series(pd.NA, index=df.index)).where(~missing_by, "unknown")
        df["inspected_at"] = df.get("inspected_at", pd.Series(pd.NA, index=df.index)).where(~missing_at, unknown_audit_time)

    # ---- de-duplicate on the new merge key ----
    df["_ts"] = sort_ts(df, "inspected_at")
    df["_files"] = df[[c for c in RESULT_FILE_COLS + ["summary"] if c in df.columns]].apply(
        lambda r: tuple(path_tuple(v) for v in r), axis=1)
    df = df.sort_values("_ts", ascending=False, na_position="last", kind="stable")

    exact = df.duplicated(RESULTS_TABLE_MERGE_KEYS + ["_files"], keep="first")
    report["results_exact_repeats_removed"] = int(exact.sum())
    report["_results_exact_repeats"] = df[exact].drop(columns=["_ts", "_files"])
    df = df[~exact]

    # VAPER v2.0 rows had no `reference`; distinct results per reference collide.
    collide = df.duplicated(RESULTS_TABLE_MERGE_KEYS, keep=False)
    vaper_fix = collide & df["workflow_alt"].eq("vaper") & df["reference"].eq("")
    if vaper_fix.any() and "assembly" in df.columns:
        def stem(v):
            p = path_tuple(v)
            return extract_stem(p[0]) if p else ""
        df.loc[vaper_fix, "reference"] = df.loc[vaper_fix, "assembly"].map(stem)
    report["results_vaper_reference_from_assembly"] = int(vaper_fix.sum())

    conflict = df.duplicated(RESULTS_TABLE_MERGE_KEYS, keep="first")
    report["results_conflicts_kept_newest"] = int(conflict.sum())
    report["_results_conflicts_dropped"] = df[conflict].drop(columns=["_ts", "_files"])
    df = df[~conflict].drop(columns=["_ts", "_files"])

    report["results_rows_out"] = len(df)
    return df.reset_index(drop=True)


# ---------------------------------------------------------------------------
# v2.0 summary-merge damage
# ---------------------------------------------------------------------------
def load_summary_maps(scheme_dir: Path) -> dict:
    """workflow -> {new_col: [raw cols, lower-case, in scheme order]}."""
    out = {}
    for f in sorted(Path(scheme_dir).glob("*.json")):
        sc = json.loads(f.read_text())
        if sc.get("workflow"):
            out[sc["workflow"]] = {
                str(new).lower(): [str(o).lower() for o in ([old] if isinstance(old, str) else old)]
                for new, old in (sc.get("summary_columns") or {}).items()
            }
    return out


def sample_ids_from_metadata(meta: pd.DataFrame) -> dict:
    """(workflow_alt, run, id_alt) -> the sample's id when the metadata table has exactly one."""
    m = meta[meta["id_alt"] != ""]
    ids = m.groupby(["workflow_alt", "run", "id_alt"])["id"].agg(lambda s: sorted(set(x for x in s if x)))
    return {k: v[0] for k, v in ids.items() if len(v) == 1}


def repair_v20_summary_merge(df: pd.DataFrame, meta: pd.DataFrame, summary_maps: dict, report: dict) -> pd.DataFrame:
    df = df.copy()
    lookup = sample_ids_from_metadata(meta)
    summary_cols = [c for c in schemas.summary_field_names() if c in df.columns]
    # Plain object columns: re-read values may be numbers (cast later by conform).
    df[summary_cols + ["id"]] = df[summary_cols + ["id"]].astype(object)
    joined = df["id"].astype(str).str.contains(";", regex=False)
    missing = df["id"].eq("")
    rows, cache = [], {}

    def true_id(r, candidates):
        hit = lookup.get((r["workflow_alt"], r["run"], r["id_alt"]))
        if hit:
            return hit, "metadata"
        own = [c for c in candidates if assign_alt_id(c, r["run"]) == r["id_alt"]]
        if len(own) == 1:
            return own[0], "joined id"
        return r["id_alt"], "id_alt"

    def summary_row(path, sample_id, workflow):
        cmap = summary_maps.get(workflow)
        if not cmap or not path:
            return None, "no scheme or no summary path"
        if path not in cache:
            t = read_summary_file(path)
            t.columns = [str(c).lower() for c in t.columns]
            cache[path] = t
        t = cache[path]
        if t.empty:
            return None, "summary file unreadable"
        src = next((c for c in cmap.get("id", []) if c in t.columns), None)
        if src is None:
            return None, "summary has no id column"
        hits = t[t[src].astype(str).str.replace(REPLICATE_RX, "", regex=True) == sample_id]
        if len(hits) != 1:
            return None, f"{len(hits)} exact summary rows for {sample_id}"
        h = hits.iloc[0]
        vals = {}
        for new, olds in cmap.items():
            if new == "id" or new not in summary_cols:
                continue
            src_col = next((o for o in olds if o in t.columns), None)
            vals[new] = h[src_col] if src_col is not None else None
        return vals, "re-read from summary file"

    for i in df.index[missing | joined]:
        r = df.loc[i]
        before_id = r["id"]
        new_id, id_source = true_id(r, before_id.split(";") if before_id else [])
        df.at[i, "id"] = new_id
        rec = {"workflow_alt": r["workflow_alt"], "run": r["run"], "id_alt": r["id_alt"],
               "id_before": before_id, "id_after": new_id, "id_source": id_source}
        if joined[i]:
            vals, how = summary_row(r.get("summary"), new_id, r["workflow_alt"])
            rec["summary_values"] = how
            for c in summary_cols:
                rec[f"{c}_before"] = r[c]
                new_v = vals.get(c) if vals is not None else None
                df.at[i, c] = None if new_v is None or schemas.is_missing(new_v) else new_v
                rec[f"{c}_after"] = df.at[i, c]
        rows.append(rec)

    rep = pd.DataFrame(rows)
    report["results_ids_restored"] = int(missing.sum())
    report["results_joined_rows_repaired"] = int(joined.sum())
    if len(rep):
        report["results_id_sources"] = rep["id_source"].value_counts().to_dict()
        if "summary_values" in rep:
            report["results_joined_summary_outcome"] = rep["summary_values"].dropna().value_counts().to_dict()
    report["_results_v20_repairs"] = rep
    return df


def coerce_summary(df: pd.DataFrame, report: dict) -> pd.DataFrame:
    """Null summary values that can't be cast, recording each one."""
    df = df.copy()
    rows = []
    for f in schemas.RESULTS_SUMMARY_FIELDS:
        if f.name not in df.columns or f.type == schemas.STRING:
            continue
        caster = schemas._CASTERS[f.type]
        for i, v in df[f.name].items():
            if schemas.is_missing(v):
                continue
            if caster(v) is schemas.BAD:
                rows.append({"column": f.name, "value": v, "id": df.at[i, "id"], "id_alt": df.at[i, "id_alt"],
                             "run": df.at[i, "run"], "workflow_alt": df.at[i, "workflow_alt"],
                             "reference": df.at[i, "reference"]})
                df.at[i, f.name] = None
    report["results_summary_values_nulled"] = len(rows)
    report["_results_summary_values_nulled"] = pd.DataFrame(rows)
    return df


# ---------------------------------------------------------------------------
# Backup
# ---------------------------------------------------------------------------
def backup_table(base: str, prefix: str, backup: str) -> int:
    """Copy every object of one Delta table (log + data files) to the backup.

    S3: list with boto3 and copy server-side (managed copy, so any size works).
    Doesn't depend on s3fs, whose older versions can't copy a prefix
    recursively. Local paths (rehearsals) use shutil. Returns objects copied.
    """
    if not base.startswith("s3://"):
        src, dst = Path(f"{base}/{prefix}"), Path(f"{backup}/{prefix}")
        shutil.copytree(src, dst)
        return sum(1 for f in dst.rglob("*") if f.is_file())

    import boto3
    s3 = boto3.client("s3")
    bucket = base[len("s3://"):].split("/", 1)[0]
    root = base[len("s3://"):].split("/", 1)[1] + "/" if "/" in base[len("s3://"):] else ""
    src_prefix = f"{root}{prefix.strip('/')}/"
    dst_prefix = f"{backup[len('s3://') + len(bucket) + 1:].strip('/')}/{prefix.strip('/')}/"

    keys = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=src_prefix):
        keys += [o["Key"] for o in page.get("Contents", [])]
    if not keys:
        raise SystemExit(f"Backup found no objects under s3://{bucket}/{src_prefix}; nothing written.")

    def copy(key):
        s3.copy({"Bucket": bucket, "Key": key}, bucket, dst_prefix + key[len(src_prefix):])

    with ThreadPoolExecutor(max_workers=32) as pool:
        list(pool.map(copy, keys))  # re-raises the first failure

    copied = sum(1 for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=dst_prefix)
                 for _ in page.get("Contents", []))
    if copied != len(keys):
        raise SystemExit(f"Backup of {prefix} incomplete: {copied} of {len(keys)} objects; nothing written.")
    return copied


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def write_report(report: dict, out: str):
    fs, root = fsspec.core.url_to_fs(out)
    fs.makedirs(root, exist_ok=True)
    plain = {}
    for k, v in report.items():
        if k.startswith("_"):
            if isinstance(v, pd.DataFrame) and len(v):
                with fsspec.open(f"{out}/{k.lstrip('_')}.csv", "w") as fh:
                    v.to_csv(fh, index=False)
        else:
            plain[k] = v
    with fsspec.open(f"{out}/summary.json", "w") as fh:
        json.dump(plain, fh, indent=2, default=str)
    return plain


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bucket", required=True, help="results bucket (name, s3:// URI or local directory)")
    ap.add_argument("--dry-run", action="store_true", help="write to <bucket>/rebuild-dryrun/<ts>/ instead of in place")
    ap.add_argument("--yes", action="store_true", help="required for the live (in-place) rebuild")
    ap.add_argument("--coerce-summary", action="store_true",
                    help="null summary values that can't be cast (all listed in the report)")
    ap.add_argument("--drop-unknown-columns", action="store_true",
                    help="drop results columns not in the schema (values remain in the backup)")
    ap.add_argument("--unknown-audit-time", help="ISO time for results rows missing inspected_at")
    ap.add_argument("--schemes", default=str(DEFAULT_SCHEMES), help="scheme directory (default: repo schemes/)")
    a = ap.parse_args(argv)

    if not a.dry_run and not a.yes:
        ap.error("the live rebuild overwrites both tables; pass --yes (or use --dry-run)")

    base = base_uri(a.bucket)
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    report_dir = f"{base}/reports/rebuild/{ts}{'-dryrun' if a.dry_run else ''}"
    report: dict = {"started": ts, "bucket": base, "dry_run": a.dry_run}

    m_uri, r_uri = f"{base}/{FILES_PREFIX}", f"{base}/{RESULTS_PREFIX}"
    m_ver, meta = read_table(m_uri)
    r_ver, res = read_table(r_uri)
    report.update(metadata_version_before=m_ver, results_version_before=r_ver)
    print(f"read metadata v{m_ver} ({len(meta):,} rows), results v{r_ver} ({len(res):,} rows)")

    meta2 = transform_metadata(meta, report)
    res2 = transform_results(res, report, a.drop_unknown_columns, a.unknown_audit_time,
                             meta=meta2, summary_maps=load_summary_maps(Path(a.schemes)))
    if a.coerce_summary:
        res2 = coerce_summary(res2, report)

    try:
        meta_at = schemas.conform(meta2, "metadata")
        res_at = schemas.conform(res2, "results")
    except schemas.SchemaError as e:
        report["schema_error"] = str(e)
        bad = []
        frame = meta2 if e.table == "metadata" else res2
        for col, info in e.report.items():
            for i in info.get("rows", [])[:1000]:
                rec = {"table": e.table, "column": col, "problem": info["problem"]}
                for k in ("id", "id_alt", "run", "workflow_alt", "reference", "current"):
                    if k in frame.columns:
                        rec[k] = frame.at[i, k]
                c = col.replace(" (null)", "")
                rec["value"] = frame.at[i, c] if c in frame.columns else None
                bad.append(rec)
        report["_cast_failures"] = pd.DataFrame(bad)
        write_report(report, report_dir)
        print(e)
        print(f"\nNothing written. Details: {report_dir}/cast_failures.csv")
        return 2

    if a.dry_run:
        target = f"{base}/rebuild-dryrun/{ts}"
    else:
        # Back up, then make sure nothing wrote to the tables since we read them.
        target = base
        backup = f"{base}/backups/{ts}"
        for prefix in (FILES_PREFIX, RESULTS_PREFIX):
            n = backup_table(base, prefix, backup)
            report[f"backup_objects_{prefix.split('/')[-1]}"] = n
            print(f"backed up {prefix} ({n:,} objects) to {backup}/{prefix}")
        report["backup"] = backup
        if DeltaTable(m_uri).version() != m_ver or DeltaTable(r_uri).version() != r_ver:
            report["aborted"] = "tables changed after they were read; is ingest paused?"
            write_report(report, report_dir)
            print("ABORTED: tables changed after they were read. Pause ingest and dashboard submissions, then rerun.")
            return 3

    for uri, at, parts in ((f"{target}/{FILES_PREFIX}", meta_at, FILES_TABLE_PARTITIONS),
                           (f"{target}/{RESULTS_PREFIX}", res_at, RESULTS_TABLE_PARTITIONS)):
        write_deltalake(uri, at, mode="overwrite", schema_mode="overwrite", partition_by=parts)
        print(f"wrote {at.num_rows:,} rows to {uri}")
    report["written_to"] = target
    if not a.dry_run:
        report.update(metadata_version_after=DeltaTable(m_uri).version(),
                      results_version_after=DeltaTable(r_uri).version())

    plain = write_report(report, report_dir)
    print(json.dumps({k: v for k, v in plain.items() if not isinstance(v, (dict, list))}, indent=2, default=str))
    print(f"\nreport: {report_dir}")
    if a.dry_run:
        print(f"validate with: python -m validate --bucket {a.bucket} --tables-root {target} --out {report_dir}/validation")
    return 0


if __name__ == "__main__":
    sys.exit(main())