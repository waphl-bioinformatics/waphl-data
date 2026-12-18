#!/usr/bin/env python3
"""
Check that every sample in the GBA export (tables/gba.csv) is in the results table.

IDs don't always line up between the two (v2.0 rows with blank or ';'-joined
ids, replicate suffixes, run suffixes, case/whitespace), so each GBA row is
matched in tiers, stopping at the first tier that finds the sample:

  1 exact        id / id_alt equal (either column on either side)
  2 normalized   upper-cased, whitespace and _T<n> replicate suffix removed,
                 run suffix and "-WA..." tail removed (assign_alt_id)
  3 accession    same lab accession found inside both ids
                 (####JQ-#####, WA#######)

The GBA row's run comes from the run column if there is one; otherwise (or
when it is blank) it is taken from the "run=<name>" segment of the assembly,
fastq_1 or fastq_2 path. It is reported as gba_run (with gba_run_source).

A match in the same run is "matched"; the sample found only under another run
is "other_run" (it exists, but not for that run). Rows matching nothing are
"unmatched" and get up to 3 close-but-not-equal suggestions for review; those
are never counted as matches.

Usage (repo root, AWS credentials for the results bucket):
  PYTHONPATH=src python helpers/check_gba_coverage.py --bucket <res-bucket>
  PYTHONPATH=src python helpers/check_gba_coverage.py --bucket <res-bucket> \\
      --gba ./gba.csv --workflow-alt phoenix --out gba_coverage.csv

Writes one row per GBA row to --out (default ./gba_coverage.csv) and prints a
summary. Exit code 1 if any GBA sample is unmatched.
"""
from __future__ import annotations

import argparse
import difflib
import io
import re
import sys
from collections import defaultdict
from pathlib import Path

import pandas as pd
from deltalake import DeltaTable

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
from shared.data_processing import assign_alt_id  # noqa: E402

RESULTS_PREFIX = "tables/results"
GBA_KEY = "tables/gba.csv"
ID_COL_CANDIDATES = ["id_alt", "id", "sample", "sample_id", "wgs_id", "seq_id"]
RUN_COL_CANDIDATES = ["run", "run_id", "sequencing_run"]
PATH_COL_CANDIDATES = ["assembly", "fastq_1", "fastq_2"]
RUN_IN_PATH_RX = re.compile(r"(?:^|/)run=([^/]+)", re.I)
ACCESSION_RX = [re.compile(r"\d{4}JQ-\d{5}", re.I), re.compile(r"WA\d{7}", re.I)]
REPLICATE_RX = re.compile(r"_T\d+$", re.I)
BLANK = {"", "nan", "none", "null", "<na>", "na"}


# ---------- id helpers ----------
def clean(v) -> str:
    s = "" if v is None else str(v).strip()
    return "" if s.lower() in BLANK else s


def parts(v) -> list:
    """'A;B' -> ['A', 'B'] (v2.0 joined ids); blanks dropped."""
    return [p for p in (clean(x) for x in clean(v).split(";")) if p]


def normalized(v: str, run: str = "") -> set:
    base = REPLICATE_RX.sub("", re.sub(r"\s+", "", v)).upper()
    out = {base}
    alt = assign_alt_id(base, run.upper() if run else "")
    if alt:
        out.add(alt.upper())
    return {x for x in out if x}


def accessions(v: str) -> set:
    return {m.group(0).upper() for rx in ACCESSION_RX for m in rx.finditer(v)}


def run_from_paths(row, path_cols) -> str:
    """First 'run=<name>' found in the assembly / fastq_1 / fastq_2 paths."""
    for c in path_cols:
        m = RUN_IN_PATH_RX.search(clean(row.get(c)))
        if m:
            return m.group(1)
    return ""


# ---------- inputs ----------
def base_uri(bucket: str) -> str:
    b = bucket.rstrip("/")
    return b if ("://" in b or b.startswith("/") or b.startswith(".")) else f"s3://{b}"


def read_gba(path: str) -> pd.DataFrame:
    if path.startswith("s3://"):
        import boto3
        bucket, key = path[5:].split("/", 1)
        body = boto3.client("s3").get_object(Bucket=bucket, Key=key)["Body"].read()
        return pd.read_csv(io.BytesIO(body), dtype=str, keep_default_na=False)
    return pd.read_csv(path, dtype=str, keep_default_na=False)


def pick_cols(df: pd.DataFrame, wanted, candidates) -> list:
    lower = {c.lower(): c for c in df.columns}
    if wanted:
        missing = [c for c in wanted if c.lower() not in lower]
        if missing:
            raise SystemExit(f"GBA file has no column(s) {missing}; columns are: {list(df.columns)}")
        return [lower[c.lower()] for c in wanted]
    return [lower[c] for c in candidates if c in lower]


# ---------- results index ----------
class ResultsIndex:
    def __init__(self, res: pd.DataFrame):
        self.rows = res.reset_index(drop=True)
        self.by = {t: defaultdict(set) for t in ("exact", "normalized", "accession")}
        for i, r in self.rows.iterrows():
            run = clean(r.get("run"))
            for v in parts(r.get("id")) + parts(r.get("id_alt")):
                self.by["exact"][v].add(i)
                for n in normalized(v, run):
                    self.by["normalized"][n].add(i)
                for a in accessions(v):
                    self.by["accession"][a].add(i)
        self.norm_keys = sorted(self.by["normalized"])

    def find(self, candidates, run):
        for tier, keyfn in (("exact", lambda v: {v}),
                            ("normalized", lambda v: normalized(v, run)),
                            ("accession", accessions)):
            hits = set()
            for v in candidates:
                for k in keyfn(v):
                    hits |= self.by[tier].get(k, set())
            if hits:
                return tier, sorted(hits)
        return None, []

    def suggest(self, candidates, run, n=3):
        out = []
        for v in candidates:
            for key in normalized(v, run):
                out += difflib.get_close_matches(key, self.norm_keys, n=n, cutoff=0.8)
        return list(dict.fromkeys(out))[:n]


# ---------- main ----------
def check(gba: pd.DataFrame, res: pd.DataFrame, id_cols, run_col, path_cols=()) -> pd.DataFrame:
    idx = ResultsIndex(res)
    out = []
    for _, g in gba.iterrows():
        run = clean(g.get(run_col)) if run_col else ""
        run_source = "column" if run else ""
        if not run:
            run = run_from_paths(g, path_cols)
            run_source = "path" if run else ""
        # Prefer id_alt-style columns first; split v2.0 ';'-joined ids. When a
        # row has both, keep only joined parts that belong to the same sample,
        # so a joined id can't "match" via another sample's part.
        values = [parts(g.get(c)) for c in id_cols]
        primary = next((v for v in values if len(v) == 1), [])
        candidates = []
        for v in values:
            if len(v) > 1 and primary:
                own = normalized(primary[0], run)
                v = [p for p in v if normalized(p, run) & own]
            candidates += v
        candidates = list(dict.fromkeys(candidates))

        rec = {f"gba_{c}": g.get(c, "") for c in id_cols}
        rec["gba_run"] = run
        rec["gba_run_source"] = run_source
        if not candidates:
            out.append({**rec, "status": "no_id_in_gba", "tier": ""})
            continue

        tier, hits = idx.find(candidates, run)
        if not hits:
            out.append({**rec, "status": "unmatched", "tier": "",
                        "suggestions": "; ".join(idx.suggest(candidates, run))})
            continue

        hit_rows = idx.rows.loc[hits]
        same_run = hit_rows[hit_rows["run"].astype(str) == run] if run else hit_rows
        chosen = same_run if len(same_run) else hit_rows
        rec.update({
            "status": "matched" if (len(same_run) or not run) else "other_run",
            "tier": tier,
            "results_rows": len(chosen),
            "results_id": "; ".join(dict.fromkeys(chosen["id"].astype(str))),
            "results_id_alt": "; ".join(dict.fromkeys(chosen["id_alt"].astype(str))),
            "results_run": "; ".join(dict.fromkeys(chosen["run"].astype(str))),
            "results_status": "; ".join(dict.fromkeys(chosen.get("status", pd.Series(dtype=str)).astype(str))),
        })
        out.append(rec)
    return pd.DataFrame(out)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bucket", required=True, help="results bucket (name, s3:// URI or local directory)")
    ap.add_argument("--gba", help="GBA CSV (local path or s3://); default <bucket>/tables/gba.csv")
    ap.add_argument("--workflow-alt", default="phoenix",
                    help="results to compare against (default phoenix, what the GBA export holds; 'all' for every workflow)")
    ap.add_argument("--id-cols", nargs="+", help="GBA id columns, in priority order (default: auto-detect)")
    ap.add_argument("--run-col", help="GBA run column (default: auto-detect; 'none' to ignore runs)")
    ap.add_argument("--out", default="gba_coverage.csv", help="per-row report (default ./gba_coverage.csv)")
    a = ap.parse_args(argv)

    base = base_uri(a.bucket)
    gba = read_gba(a.gba or f"{base}/{GBA_KEY}")
    id_cols = pick_cols(gba, a.id_cols, ID_COL_CANDIDATES)
    if not id_cols:
        raise SystemExit(f"No id column found in the GBA file; pass --id-cols. Columns: {list(gba.columns)}")
    run_col = None if (a.run_col or "").lower() == "none" else (pick_cols(gba, [a.run_col] if a.run_col else None,
                                                                           RUN_COL_CANDIDATES) or [None])[0]

    path_cols = pick_cols(gba, None, PATH_COL_CANDIDATES)

    dt = DeltaTable(f"{base}/{RESULTS_PREFIX}")
    filters = None if a.workflow_alt == "all" else [("workflow_alt", "=", a.workflow_alt)]
    try:
        res = dt.to_pandas(filters=filters)
    except Exception:  # workflow_alt not a partition column
        res = dt.to_pandas()
        if filters:
            res = res[res["workflow_alt"].astype(str) == a.workflow_alt]
    for c in ("id", "id_alt", "run", "status"):
        if c not in res.columns:
            res[c] = ""

    report = check(gba, res, id_cols, run_col, path_cols)
    report.to_csv(a.out, index=False)

    counts = report["status"].value_counts()
    tiers = report.loc[report["status"].isin(["matched", "other_run"]), "tier"].value_counts()
    print(f"GBA rows: {len(gba):,} (id columns: {id_cols}, run column: {run_col}, "
          f"run from paths: {path_cols or 'none'})")
    src = report["gba_run_source"].value_counts()
    print(f"Run found for {int(src.sum()):,} rows "
          f"(column {int(src.get('column', 0)):,}, path {int(src.get('path', 0)):,}); "
          f"no run: {int((report['gba_run_source'] == '').sum()):,}")
    print(f"Results rows compared: {len(res):,} (workflow_alt: {a.workflow_alt})\n")
    for s in ("matched", "other_run", "unmatched", "no_id_in_gba"):
        print(f"  {s:<13}{int(counts.get(s, 0)):>8,}")
    if len(tiers):
        print("\n  matched by: " + ", ".join(f"{t} {n:,}" for t, n in tiers.items()))
    unmatched = report[report["status"] == "unmatched"]
    if len(unmatched):
        cols = [c for c in report.columns if c.startswith("gba_") and c != "gba_run_source"] + ["suggestions"]
        print(f"\nFirst {min(20, len(unmatched))} unmatched:")
        print(unmatched[cols].head(20).to_string(index=False))
    print(f"\nPer-row report: {a.out}")
    return 1 if len(unmatched) else 0


if __name__ == "__main__":
    sys.exit(main())