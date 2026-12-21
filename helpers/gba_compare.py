#!/usr/bin/env python3
"""
Build gba.csv the way the interim GBA export does, and compare it with the
gba.csv currently in the bucket.

The new file comes from src/interim_gba (build_from_tables), so it's exactly
what the export would write now: the legacy columns (id, workflow, timestamp,
qc, ..., fastq_1, fastq_2, assembly), filled from the results table, for
--workflow-alts (default: the export's WORKFLOW_ALT_VALUE setting,
phoenix,theiaprok).

Rows are matched on id. The report covers:
  missing      ids in the current gba.csv that aren't in the new one.
  new_only     ids only in the new file.
  duplicates   ids that appear more than once in either file (left out of the
               value comparison).
  values       for matched ids, every non-path column. Blanks (''/nan/None/null)
               are equal; numbers are compared with a small tolerance;
               timestamps to the second; true/false ignoring case; and
               ';'/','-separated lists ignoring order and spacing.
  paths        fastq_1, fastq_2 and assembly are expected to differ, so they're
               only counted: identical, relocated (same file name, different
               location) or different file names. Only the last are listed.

Outputs (prefix --out, default ./gba_compare):
  <out>_new_gba.csv       the new gba.csv
  <out>_missing.csv       current rows with no match, with the reason (what the export
                          did with the id's results rows, or whether its files exist)
  <out>_new_only.csv      new rows with no match
  <out>_duplicates.csv    duplicated ids
  <out>_value_diffs.csv   one row per (id, column) that differs: id, column, current, new
  <out>_path_diffs.csv    path columns whose file names differ
and prints a summary. Nothing in the bucket changes unless --upload is given:
then the current file is copied to tables/gba_backup_<UTC time>.csv and the new
one is written to tables/gba.csv.

Usage (repo root; AWS credentials for the results bucket):
  PYTHONPATH=src python helpers/gba_compare.py --bucket <res-bucket>
  PYTHONPATH=src python helpers/gba_compare.py --bucket <res-bucket> --current ./gba_old.csv
  PYTHONPATH=src python helpers/gba_compare.py --bucket <res-bucket> --upload
"""
from __future__ import annotations

import argparse
import ast
import io
import math
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent
for p in (Path.cwd() / "src", HERE.parent / "src"):
    if p.is_dir() and str(p) not in sys.path:
        sys.path.insert(0, str(p))

KEY_COLS = ["id", "id_alt", "run", "workflow_alt", "reference"]  # RESULTS_TABLE_MERGE_KEYS
PATH_COLS = ["fastq_1", "fastq_2", "assembly",
             "summary", "raw_reads", "log", "files_reportable", "files_supplementary"]
BLANK = {"", "nan", "none", "null", "<na>", "nat", "[]"}
GBA_KEY = "tables/gba.csv"


# ---------- reading ----------
def base_uri(bucket: str) -> str:
    b = bucket.rstrip("/")
    return b if ("://" in b or b.startswith("/") or b.startswith(".")) else f"s3://{b}"


def read_csv_any(path: str) -> pd.DataFrame:
    if path.startswith("s3://"):
        import boto3
        b, k = path[5:].split("/", 1)
        body = boto3.client("s3").get_object(Bucket=b, Key=k)["Body"].read()
        return pd.read_csv(io.BytesIO(body), dtype=str, keep_default_na=False)
    return pd.read_csv(path, dtype=str, keep_default_na=False)


def build_new(base: str, workflow_alts=None) -> pd.DataFrame:
    """The interim export's gba.csv, as text (exactly what it would write)."""
    if base.startswith("s3://"):
        os.environ.setdefault("RES_BUCKET", base[5:].split("/")[0])
    else:
        os.environ.setdefault("RES_BUCKET", "local")
    from interim_gba import lambda_function as gba
    if not hasattr(gba, "build_from_tables"):
        raise SystemExit("src/interim_gba is the older version: apply the legacy-format interim GBA patch.")
    from shared import config
    alts = workflow_alts or config.settings().interim_gba.workflows
    if not hasattr(gba, "RESULTS_COLUMNS"):
        raise SystemExit("src/interim_gba is an older version: apply the results-table interim GBA patch.")
    new, trace = gba.build_from_tables(f"{base}/{gba.RESULTS_PREFIX}", alts, return_trace=True)
    return pd.read_csv(io.StringIO(gba.to_csv_text(new)), dtype=str, keep_default_na=False), trace


OUTCOME_TEXT = {
    "rejected": "result rejected in review",
    "qc_fail": "newest result has qc FAIL",
    "gba": "in the new file",
}


def explain_missing(missing: pd.DataFrame, trace: pd.DataFrame, base: str) -> pd.DataFrame:
    """Why each id in the current file isn't in the new one: what the export did
    with its results rows; with none, whether its files are in the metadata table."""
    from interim_gba.lambda_function import legacy_id, legacy_value
    if missing.empty:
        return missing.assign(reason=[], results_rows=[], detail=[])
    by_id = {k: g for k, g in trace.groupby("id")}
    need_meta = [i for i in missing["id"] if i not in by_id]
    meta_by_id = {}
    if need_meta:
        try:
            from deltalake import DeltaTable
            m = DeltaTable(f"{base}/tables/metadata").to_pandas(columns=["id", "id_alt", "run", "inspected"])
            m["lid"] = [legacy_value(legacy_id(a or b)) for a, b in zip(m["id_alt"].fillna(""), m["id"].fillna(""))]
            m = m[m["lid"].isin(set(need_meta))]
            meta_by_id = {k: g for k, g in m.groupby("lid")}
        except Exception as e:
            print(f"WARNING: could not read the metadata table: {e}")
    reasons, nrows, details = [], [], []
    for i in missing["id"]:
        g = by_id.get(i)
        if g is not None:
            final = g[g["outcome"] != "older_duplicate"]
            out = final["outcome"].iloc[0] if len(final) else "older_duplicate"
            reasons.append(OUTCOME_TEXT.get(out, out))
            nrows.append(len(g))
            details.append("; ".join(f"{r.workflow_alt}/{r.run}: {r.outcome}" for r in g.itertuples()))
        elif i in meta_by_id:
            mg = meta_by_id[i]
            unins = int((~mg["inspected"].fillna(False).astype(bool)).sum())
            reasons.append("files transferred, no result yet" + (" (in the inspect queue)" if unins else ""))
            nrows.append(0)
            details.append(f"{len(mg)} file(s) in runs {', '.join(sorted(set(mg['run'].astype(str)))[:3])}; "
                           f"{unins} uninspected")
        else:
            reasons.append("not in the results or metadata tables")
            nrows.append(0)
            details.append("")
    out = missing.copy()
    out.insert(1, "reason", reasons)
    out.insert(2, "results_rows", nrows)
    out.insert(3, "detail", details)
    return out


# ---------- normalizing ----------
def clean(v) -> str:
    s = "" if v is None else str(v).strip()
    return "" if s.lower() in BLANK else s


def _num(s: str):
    try:
        x = float(s)
        return None if math.isnan(x) else x
    except ValueError:
        return None


def _ts(s: str):
    if not re.match(r"^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}", s):
        return None
    try:
        return pd.Timestamp(s).tz_localize("UTC") if pd.Timestamp(s).tzinfo is None else pd.Timestamp(s).tz_convert("UTC")
    except Exception:
        return None


def same_value(a, b) -> bool:
    a, b = clean(a), clean(b)
    if a == b:
        return True
    if not a or not b:
        return False
    x, y = _num(a), _num(b)
    if x is not None and y is not None:
        return math.isclose(x, y, rel_tol=1e-6, abs_tol=1e-9)
    if a.lower() in ("true", "false") and b.lower() in ("true", "false"):
        return a.lower() == b.lower()
    ta, tb = _ts(a), _ts(b)
    if ta is not None and tb is not None:
        return ta.floor("s") == tb.floor("s")
    split = lambda s: sorted(t.strip().lower() for t in re.split(r"[;,]", s) if t.strip())
    return split(a) == split(b)


def paths(v) -> list:
    s = clean(v)
    if not s:
        return []
    if s.startswith("["):
        try:
            return [str(x).strip() for x in ast.literal_eval(s) if clean(x)]
        except Exception:
            s = s.strip("[]")
            return [t.strip().strip("'\"") for t in s.split(",") if clean(t.strip().strip("'\""))]
    return [t.strip() for t in re.split(r"[;,]", s) if t.strip()]


def path_state(a, b) -> str:
    pa, pb = paths(a), paths(b)
    if sorted(pa) == sorted(pb):
        return "identical"
    name = lambda p: p.rstrip("/").rsplit("/", 1)[-1]
    if sorted(map(name, pa)) == sorted(map(name, pb)):
        return "relocated"
    return "names_differ"


# ---------- comparing ----------
def compare(cur: pd.DataFrame, new: pd.DataFrame) -> dict:
    keys = [k for k in KEY_COLS if k in cur.columns and k in new.columns]
    if not keys:
        raise SystemExit(f"No key columns in both files (looked for {KEY_COLS}).")
    cur, new = cur.copy(), new.copy()
    for d in (cur, new):
        d["_key"] = d[keys].apply(lambda r: "|".join(clean(v).upper() for v in r), axis=1)
        sid = d["id_alt"] if "id_alt" in d else d.get("id", "")
        d["_sample"] = [clean(a).upper() or clean(b).upper() for a, b in
                        zip(sid, d["id"] if "id" in d else sid)]

    dup_keys = set(cur.loc[cur["_key"].duplicated(keep=False), "_key"]) | \
        set(new.loc[new["_key"].duplicated(keep=False), "_key"])
    dups = pd.concat([cur[cur["_key"].duplicated(keep=False)].assign(file="current"),
                      new[new["_key"].duplicated(keep=False)].assign(file="new")], ignore_index=True)

    in_new, in_cur = set(new["_key"]), set(cur["_key"])
    missing = cur[~cur["_key"].isin(in_new)].copy()
    new_only = new[~new["_key"].isin(in_cur)].copy()

    # Same sample under other keys?
    by_sample = new_only.groupby("_sample")
    status, changed = [], []
    for _, r in missing.iterrows():
        if r["_sample"] and r["_sample"] in by_sample.groups:
            other = by_sample.get_group(r["_sample"]).iloc[0]
            diff = [f"{k}: {clean(r[k])!r} -> {clean(other[k])!r}" for k in keys
                    if clean(r[k]).upper() != clean(other[k]).upper()]
            status.append("key_changed")
            changed.append("; ".join(diff))
        else:
            status.append("missing")
            changed.append("")
    missing.insert(0, "compare_status", status)
    missing.insert(1, "key_changes", changed)
    moved = set(missing.loc[missing["compare_status"] == "key_changed", "_sample"])
    new_only.insert(0, "compare_status", ["key_changed" if s in moved else "new_only" for s in new_only["_sample"]])

    # Matched rows (unique keys only).
    a = cur[~cur["_key"].isin(dup_keys)].set_index("_key")
    b = new[~new["_key"].isin(dup_keys)].set_index("_key")
    both = a.index.intersection(b.index)
    shared = [c for c in cur.columns if c in new.columns and c not in keys and not c.startswith("_")]
    value_cols = [c for c in shared if c not in PATH_COLS]
    path_cols = [c for c in shared if c in PATH_COLS]

    vdiffs, pdiffs, vcount, pcount = [], [], {}, {}
    for c in value_cols:
        n = 0
        for k in both:
            x, y = a.at[k, c], b.at[k, c]
            if not same_value(x, y):
                n += 1
                vdiffs.append({**{kk: a.at[k, kk] for kk in keys}, "column": c, "current": x, "new": y})
        vcount[c] = n
    for c in path_cols:
        counts = {"identical": 0, "relocated": 0, "names_differ": 0}
        for k in both:
            st = path_state(a.at[k, c], b.at[k, c])
            counts[st] += 1
            if st == "names_differ":
                pdiffs.append({**{kk: a.at[k, kk] for kk in keys}, "column": c,
                               "current": a.at[k, c], "new": b.at[k, c]})
        pcount[c] = counts
    only_cur = [c for c in cur.columns if c not in new.columns and not c.startswith("_")]
    only_new = [c for c in new.columns if c not in cur.columns and not c.startswith("_")]

    vd = pd.DataFrame(vdiffs, columns=keys + ["column", "current", "new"])
    rows_with_diff = vd[keys].drop_duplicates().shape[0] if len(vd) else 0
    drop = ["_key", "_sample"]
    return {"keys": keys, "missing": missing.drop(columns=drop), "new_only": new_only.drop(columns=drop),
            "duplicates": dups.drop(columns=drop), "value_diffs": vd,
            "path_diffs": pd.DataFrame(pdiffs, columns=keys + ["column", "current", "new"]),
            "value_counts": vcount, "path_counts": pcount, "matched": len(both),
            "rows_with_value_diff": rows_with_diff, "cols_only_current": only_cur, "cols_only_new": only_new,
            "n_current": len(cur), "n_new": len(new),
            "missing_samples": missing.loc[missing["compare_status"] == "missing", "_sample"].nunique()}


def summary(r: dict, cur: pd.DataFrame, new: pd.DataFrame) -> str:
    out = [f"Keys: {', '.join(r['keys'])}",
           f"Rows: current {r['n_current']:,}, new {r['n_new']:,}, matched {r['matched']:,}"]
    if "workflow_alt" in cur.columns:
        wc = lambda d: ", ".join(f"{k or '(blank)'} {v:,}" for k, v in d["workflow_alt"].value_counts().items())
        out.append(f"  by workflow_alt: current [{wc(cur)}]; new [{wc(new)}]")
    m = r["missing"]
    out.append(f"\nMissing from the new file: {int((m['compare_status'] == 'missing').sum()):,} rows "
               f"({r['missing_samples']:,} samples)")
    if len(m) and "workflow_alt" in m:
        mm = m[m["compare_status"] == "missing"]
        if len(mm):
            out.append("  by workflow_alt: " + ", ".join(f"{k or '(blank)'} {v:,}"
                                                         for k, v in mm["workflow_alt"].value_counts().items()))
    kc = m[m["compare_status"] == "key_changed"]
    if len(kc) or len(r["keys"]) > 1:
        out.append(f"Same sample, different keys: {len(kc):,}")
    if len(kc):
        what = kc["key_changes"].str.findall(r"(\w+): ").map(lambda x: ", ".join(x))
        out.append("  " + ", ".join(f"{k} {v:,}" for k, v in what.value_counts().head(6).items()))
    n = r["new_only"]
    out.append(f"Only in the new file: {int((n['compare_status'] == 'new_only').sum()):,}")
    if len(n) and "workflow_alt" in n:
        nn = n[n["compare_status"] == "new_only"]
        if len(nn):
            out.append("  by workflow_alt: " + ", ".join(f"{k or '(blank)'} {v:,}"
                                                         for k, v in nn["workflow_alt"].value_counts().items()))
    if len(r["duplicates"]):
        d = r["duplicates"]
        out.append("Duplicated keys (left out of the value comparison): " + ", ".join(
            f"{f} {g['_key' if '_key' in g else r['keys'][0]].nunique():,} keys / {len(g):,} rows"
            for f, g in d.groupby("file")))

    out.append(f"\nValue differences (matched rows): {r['rows_with_value_diff']:,} of {r['matched']:,} rows")
    diff_cols = {c: v for c, v in r["value_counts"].items() if v}
    if diff_cols:
        vd = r["value_diffs"]
        for c, v in sorted(diff_cols.items(), key=lambda x: -x[1]):
            ex = vd[vd["column"] == c].iloc[0]
            out.append(f"  {c:<24}{v:>7,}   e.g. {str(ex['current'])[:40]!r} -> {str(ex['new'])[:40]!r}")
    else:
        out.append("  none")
    out.append("\nPath columns (identical / relocated / file names differ):")
    for c, v in r["path_counts"].items():
        out.append(f"  {c:<24}{v['identical']:>7,} /{v['relocated']:>7,} /{v['names_differ']:>7,}")
    if r["cols_only_current"] or r["cols_only_new"]:
        out.append(f"\nColumns only in current: {r['cols_only_current'] or '-'}; only in new: {r['cols_only_new'] or '-'}")
    return "\n".join(out)


def upload(new_csv: str, base: str) -> None:
    import boto3
    s3 = boto3.client("s3")
    bucket = base[5:].split("/")[0]
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backup = f"tables/gba_backup_{stamp}.csv"
    try:
        s3.copy_object(Bucket=bucket, Key=backup, CopySource={"Bucket": bucket, "Key": GBA_KEY})
        print(f"backed up s3://{bucket}/{GBA_KEY} -> s3://{bucket}/{backup}")
    except s3.exceptions.ClientError as e:
        if e.response.get("Error", {}).get("Code") not in ("NoSuchKey", "404"):
            raise
    s3.upload_file(new_csv, bucket, GBA_KEY, ExtraArgs={"ContentType": "text/csv"})
    print(f"wrote s3://{bucket}/{GBA_KEY}")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bucket", required=True, help="results bucket (name or s3:// URI)")
    ap.add_argument("--current", help="current gba.csv (default <bucket>/tables/gba.csv)")
    ap.add_argument("--workflow-alts", help="comma-separated workflow_alt values (default: the export's setting)")
    ap.add_argument("--out", default="gba_compare", help="output prefix (default ./gba_compare)")
    ap.add_argument("--upload", action="store_true",
                    help="back up the current tables/gba.csv and replace it with the new one")
    a = ap.parse_args(argv)

    base = base_uri(a.bucket)
    alts = [w.strip() for w in a.workflow_alts.split(",") if w.strip()] if a.workflow_alts else None
    new, trace = build_new(base, alts)
    cur_path = a.current or f"{base}/{GBA_KEY}"
    cur = read_csv_any(cur_path)
    print(f"current: {cur_path}\n")

    r = compare(cur, new)
    r["missing"] = explain_missing(r["missing"], trace, base)
    text = summary(r, cur, new)
    m = r["missing"]
    if len(m):
        text += "\n\nWhy ids are missing from the new file:\n" + "\n".join(
            f"  {v:>6,}  {k}" for k, v in m["reason"].value_counts().items())
    print(text)

    new_csv = f"{a.out}_new_gba.csv"
    new.to_csv(new_csv, index=False)
    for name in ("missing", "new_only", "duplicates", "value_diffs", "path_diffs"):
        r[name].to_csv(f"{a.out}_{name}.csv", index=False)
    Path(f"{a.out}_summary.txt").write_text(text + "\n")
    print(f"\nFiles: {a.out}_*.csv, {a.out}_summary.txt")

    if a.upload:
        if not base.startswith("s3://"):
            raise SystemExit("--upload needs an S3 bucket")
        upload(new_csv, base)
    return 0


if __name__ == "__main__":
    sys.exit(main())
