#!/usr/bin/env python3
"""
One-time backfill of results.run_timestamp: when each result's run was made.

For every results row without a run_timestamp (all rows with --overwrite):
  1. the timestamp of the row's summary file in tables/metadata (AWS: the
     trigger file's S3 time, i.e. when the run finished; Terra: the
     submission time) -> source "metadata";
  2. else the timestamp=<epoch> folder in the summary path, which every
     transfer writes into the destination key -> "summary_path";
  3. else the same in the first assembly path -> "assembly_path".
Rows where none of these works stay blank and are listed.

The column is added to the table in place if it's missing (no rewrite), then
only run_timestamp is updated: a MERGE on the results keys that touches no
other column. The table version before the write is printed; to undo,
restore it (DeltaTable(uri).restore(version)).

Dry run by default: prints counts by source and writes the plan to --out.

Usage (repo root; AWS credentials for the results bucket):
  PYTHONPATH=src python helpers/backfill_run_timestamp.py --bucket <res-bucket>
  PYTHONPATH=src python helpers/backfill_run_timestamp.py --bucket <res-bucket> --apply
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent
for p in (Path.cwd() / "src", HERE.parent / "src"):
    if p.is_dir() and str(p) not in sys.path:
        sys.path.insert(0, str(p))

from deltalake import DeltaTable  # noqa: E402

from shared import data_processing, io_ops  # noqa: E402

RESULTS_PREFIX = "tables/results"
FILES_PREFIX = "tables/metadata"


def base_uri(bucket: str) -> str:
    b = bucket.rstrip("/")
    return b if ("://" in b or b.startswith("/") or b.startswith(".")) else f"s3://{b}"


def plan(results: pd.DataFrame, ts_map: dict, overwrite: bool = False) -> pd.DataFrame:
    """One row per results row to fill: keys, summary, the new run_timestamp and its source."""
    df = results.copy()
    if "run_timestamp" not in df.columns:
        df["run_timestamp"] = pd.NaT
    todo = df if overwrite else df[df["run_timestamp"].isna()]
    found = [data_processing.run_timestamp(s, a, ts_map) for s, a in
             zip(todo.get("summary", [None] * len(todo)), todo.get("assembly", [None] * len(todo)))]
    out = todo.copy()
    out["new_run_timestamp"] = [t for t, _ in found]
    out["source"] = [src or "not_found" for _, src in found]
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bucket", required=True, help="results bucket (name or s3:// URI)")
    ap.add_argument("--overwrite", action="store_true", help="recompute rows that already have a run_timestamp")
    ap.add_argument("--out", default="run_timestamp_backfill.csv", help="plan CSV (default ./run_timestamp_backfill.csv)")
    ap.add_argument("--apply", action="store_true", help="write the values (default: dry run)")
    a = ap.parse_args(argv)

    base = base_uri(a.bucket)
    res_uri, files_uri = f"{base}/{RESULTS_PREFIX}", f"{base}/{FILES_PREFIX}"
    results = DeltaTable(res_uri).to_pandas()
    files = io_ops.read_delta_as_pandas(files_uri, filters=[("type", "=", "summary")],
                                        columns=["current", "timestamp", "type"])
    ts_map = data_processing.summary_timestamps(files)
    print(f"results rows: {len(results):,}; summary files in metadata: {len(ts_map):,}")

    p = plan(results, ts_map, a.overwrite)
    keys = [c for c in data_processing.RESULTS_TABLE_MERGE_KEYS if c in p.columns]
    show = p[keys + ["summary", "source", "new_run_timestamp"]].copy()
    show["summary"] = show["summary"].astype(str)
    show.to_csv(a.out, index=False)
    already = len(results) - len(p)
    print(f"to fill: {len(p):,}" + (f" ({already:,} already set)" if already else ""))
    for k, v in p["source"].value_counts().items():
        print(f"  {k:<15}{v:>7,}")
    if "workflow_alt" in p.columns and (p["source"] == "not_found").any():
        nf = p[p["source"] == "not_found"]["workflow_alt"].value_counts()
        print("  not_found by workflow_alt: " + ", ".join(f"{k} {v:,}" for k, v in nf.items()))

    fill = p[p["source"] != "not_found"]
    if not a.apply:
        print(f"\nDry run. Plan: {a.out}. Add --apply to write {len(fill):,} value(s).")
        return 0
    if fill.empty:
        print("Nothing to write.")
        return 0

    version = DeltaTable(res_uri).version()
    rows = fill.drop(columns=["new_run_timestamp", "source"]).assign(run_timestamp=fill["new_run_timestamp"])
    io_ops.write_delta(rows, res_uri, key_cols=data_processing.RESULTS_TABLE_MERGE_KEYS,
                       partition_by=data_processing.RESULTS_TABLE_PARTITIONS, table="results",
                       update_cols=["run_timestamp"])
    after = DeltaTable(res_uri)
    n = after.to_pandas(columns=["run_timestamp"])["run_timestamp"].notna().sum()
    print(f"\nWrote run_timestamp for {len(rows):,} row(s); {n:,} of {len(results):,} rows now have one.")
    print(f"Table version before the write: {version} (now {after.version()}). "
          f"To undo: DeltaTable('{res_uri}').restore({version})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
