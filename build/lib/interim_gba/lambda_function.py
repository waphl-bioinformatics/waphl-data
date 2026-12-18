#!/usr/bin/env python3
"""
Interim GBA export: writes tables/gba.csv from the results table, in the
legacy format of the pre-v2.0 builder, with exactly its columns:

  id,workflow,timestamp,qc,qc_reason,read_depth,assembly_len,n_contigs,per_gc,
  species,species_conf,mlst_1,mlst_2,mlst_1_scheme,mlst_2_scheme,beta_amr,
  other_amr,plasmids,vir_genes,fastq_1,fastq_2,assembly

Every value comes from the results table (RESULTS_COLUMNS below); a column
with no results-table equivalent, or a blank value, is written as 'null'.
Formatting follows the old builder: commas become ';', spaces become '_'.

Rows:
  - The results rows for WORKFLOW_ALT_VALUE (default phoenix,theiaprok),
    rejected results left out.
  - id: id_alt (else id) with '-WA...' removed, then WA####### or ####JQ-#####
    extracted when present (old builder rule).
  - workflow: the row's workflow_alt.
  - timestamp: the row's run_timestamp, as epoch seconds (null if unknown).
  - One row per id: the newest run (run_timestamp, then inspected_at). Rows
    whose qc is FAIL are then left out (old builder rule).
  - fastq_1/fastq_2: from raw_reads, an _R1/_R2 .fastq.gz pair when there is
    one, otherwise the first two files in name order (or one). assembly:
    <id>.scaffolds.fa.gz or <id>_contigs.fasta when present, else the first.
"""
import os
import re
import sys
from typing import Any

import boto3
import numpy as np
import pandas as pd

from shared import io_ops, schemas

# ----- Global Setup ----- #
RES_BUCKET = os.environ.get("RES_BUCKET")

SESSION = boto3.session.Session()
S3      = SESSION.client("s3")

RESULTS_PREFIX = io_ops.RESULTS_PREFIX

SOURCE_TABLE_URI   = f"s3://{RES_BUCKET}/{RESULTS_PREFIX}"
# Comma-separated workflow_alt values to export (env WORKFLOW_ALT_VALUE).
WORKFLOW_ALT_VALUES = [w.strip() for w in os.environ.get("WORKFLOW_ALT_VALUE", "phoenix,theiaprok").split(",")
                       if w.strip()]
OUTPUT_KEY         = os.environ.get("OUTPUT_KEY", "tables/gba.csv")

LEGACY_COLUMNS = ["id", "workflow", "timestamp", "qc", "qc_reason", "read_depth", "assembly_len", "n_contigs",
                  "per_gc", "species", "species_conf", "mlst_1", "mlst_2", "mlst_1_scheme", "mlst_2_scheme",
                  "beta_amr", "other_amr", "plasmids", "vir_genes", "fastq_1", "fastq_2", "assembly"]

# Legacy column -> results-table column (None: no equivalent, written as 'null').
RESULTS_COLUMNS = {
    "workflow":      "workflow_alt",
    "timestamp":     "run_timestamp",     # written as epoch seconds
    "qc":            "qc_status",
    "qc_reason":     "qc_reason",
    "read_depth":    "read_depth",
    "assembly_len":  "genome_length",
    "n_contigs":     "number_contigs",
    "per_gc":        "gc_ratio",
    "species":       "species",
    "species_conf":  "species_confidence",
    "mlst_1":        "subtype_1",
    "mlst_2":        "subtype_2",
    "mlst_1_scheme": None,
    "mlst_2_scheme": None,
    "beta_amr":      "amr_genes_beta_lactam",
    "other_amr":     "amr_genes_other",
    "plasmids":      "plasmid_replicons",
    "vir_genes":     "hypervirulence_genes",
}
BLANK = {"", "nan", "none", "null", "<na>", "nat"}


# ----- Utility ----- #
def log_print(msg: Any) -> None:
    print(str(msg), flush=True)


def storage_options() -> dict:
    """Storage options for deltalake S3 access (credentials come from the role)."""
    region = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
    return {"AWS_REGION": region} if region else {}


def _text(v) -> str:
    if v is None or (isinstance(v, float) and np.isnan(v)):
        return ""
    if isinstance(v, (list, tuple, np.ndarray)):
        return ";".join(str(x) for x in v)
    if isinstance(v, (float, np.floating)) and float(v).is_integer():
        return str(int(v))
    s = str(v).strip()
    return "" if s.lower() in BLANK else s


def legacy_value(v) -> str:
    """Old builder: commas -> ';', spaces -> '_', blanks -> 'null'."""
    s = _text(v)
    return s.replace(",", ";").replace(" ", "_") if s else "null"


def legacy_id(raw: str) -> str:
    s = re.sub(r"-WA.*", "", _text(raw))
    for pat in (r"WA\d{7}", r"\d{4}JQ-\d{5}"):
        m = re.search(pat, s)
        if m:
            return m.group()
    return s


def _paths(v) -> list:
    if isinstance(v, (list, tuple, np.ndarray)):
        return [str(x) for x in v if _text(x)]
    s = _text(v)
    if s.startswith("["):
        import ast
        try:
            return [str(x) for x in ast.literal_eval(s) if _text(x)]
        except Exception:
            pass
    return [t.strip().strip("'\"") for t in re.split(r"[;,]", s.strip("[]")) if t.strip().strip("'\"")]


def _name(p: str) -> str:
    return p.rstrip("/").rsplit("/", 1)[-1]


def select_fastqs(paths) -> tuple:
    """An _R1/_R2 .fastq.gz pair (R2 name = R1 name with R1 -> R2), as the old
    builder did; otherwise the first two files by name (or the only one)."""
    by_name = {_name(p): p for p in paths}
    for n, p in sorted(by_name.items()):
        if re.match(r".*_R1.*\.fastq\.gz$", n):
            n2 = n.replace("R1", "R2")
            if n2 in by_name:
                return p, by_name[n2]
    ordered = [by_name[n] for n in sorted(by_name)] + [None, None]
    return ordered[0], ordered[1]


def select_assembly(paths, sample_id: str):
    for p in paths:
        if _name(p) in (f"{sample_id}.scaffolds.fa.gz", f"{sample_id}_contigs.fasta"):
            return p
    return paths[0] if paths else None


# ----- Reading ----- #
def read_table(uri: str, workflow_alts) -> pd.DataFrame:
    """Read a Delta table filtered to the given workflow_alt values."""
    workflow_alts = [workflow_alts] if isinstance(workflow_alts, str) else list(workflow_alts)
    log_print(f"Reading {uri} where workflow_alt in {workflow_alts}")
    df = io_ops.read_delta_as_pandas(
        uri,
        filters=[("workflow_alt", "in", workflow_alts)],
        storage_options=storage_options(),
    )
    counts = df["workflow_alt"].value_counts().to_dict() if "workflow_alt" in df.columns else {}
    log_print(f"Rows read: {len(df)} {counts}")
    return df


# ----- Building ----- #
def build_gba(results: pd.DataFrame, return_trace: bool = False):
    """gba.csv as a frame of text; with return_trace also a frame with one row
    per results row: its id, id_alt, workflow_alt, run and what happened to it
    (`outcome`: gba, rejected, older_duplicate or qc_fail)."""
    trace_cols = ["id", "id_alt", "workflow_alt", "run", "outcome"]
    if results.empty:
        empty = pd.DataFrame(columns=LEGACY_COLUMNS)
        return (empty, pd.DataFrame(columns=trace_cols)) if return_trace else empty
    rows = []
    for _, r in results.iterrows():
        id_alt, id_ = _text(r.get("id_alt")), _text(r.get("id"))
        rec = {"id": legacy_value(legacy_id(id_alt or id_))}
        for col, src in RESULTS_COLUMNS.items():
            rec[col] = legacy_value(r.get(src)) if src else "null"
        run_ts = pd.to_datetime(r.get("run_timestamp"), utc=True, errors="coerce")
        rec["timestamp"] = str(int(run_ts.timestamp())) if pd.notna(run_ts) else "null"
        f1, f2 = select_fastqs(_paths(r.get("raw_reads")))
        rec.update(fastq_1=legacy_value(f1), fastq_2=legacy_value(f2),
                   assembly=legacy_value(select_assembly(_paths(r.get("assembly")), id_)))
        rej = r.get("reject")
        rec.update(_at=pd.to_datetime(r.get("inspected_at"), utc=True, errors="coerce"), _run_ts=run_ts,
                   _reject=bool(rej) if rej is not None and not pd.isna(rej) else False,
                   _id_alt=id_alt, _run=_text(r.get("run")), _wf=_text(r.get("workflow_alt")))
        rows.append(rec)
    df = pd.DataFrame(rows)
    df["outcome"] = ""
    df.loc[df["_reject"], "outcome"] = "rejected"
    live = df[df["outcome"] == ""]
    keep = (live.sort_values(["_run_ts", "_at"], na_position="first", kind="stable")
                .drop_duplicates("id", keep="last").index)
    df.loc[live.index.difference(keep), "outcome"] = "older_duplicate"
    df.loc[keep[df.loc[keep, "qc"].eq("FAIL").to_numpy()], "outcome"] = "qc_fail"
    df.loc[df["outcome"] == "", "outcome"] = "gba"

    gba = df[df["outcome"] == "gba"][LEGACY_COLUMNS].sort_values("id").reset_index(drop=True)
    log_print("results rows by outcome: " + ", ".join(f"{k} {v}" for k, v in df["outcome"].value_counts().items()))
    log_print(f"gba rows: {len(gba)}")
    if return_trace:
        trace = df.rename(columns={"_id_alt": "id_alt", "_wf": "workflow_alt", "_run": "run"})[trace_cols]
        return gba, trace
    return gba


def build_from_tables(results_uri: str, workflow_alts, return_trace: bool = False):
    return build_gba(read_table(results_uri, workflow_alts), return_trace=return_trace)


def to_csv_text(df: pd.DataFrame) -> str:
    """Comma-joined like the old builder (values hold no commas: they became ';')."""
    lines = [",".join(df.columns)] + [",".join(str(v) for v in row) for row in df.itertuples(index=False)]
    return "\n".join(lines) + "\n"


def to_legacy_text(df: pd.DataFrame) -> pd.DataFrame:
    """Results-table rows as text (file lists as Python list text, ISO
    timestamps, integers without '.0'). Kept for other callers."""
    df = df.copy()
    for f in schemas.RESULTS_FIELDS:
        if f.name not in df.columns:
            continue
        col = df[f.name]
        if f.type == schemas.STRING_LIST:
            df[f.name] = col.map(lambda v: str([str(x) for x in v]) if isinstance(v, (list, tuple, np.ndarray)) else v)
        elif f.type == schemas.TIMESTAMP:
            df[f.name] = pd.to_datetime(col, utc=True).map(lambda t: t.isoformat() if pd.notna(t) else None)
        elif f.type == schemas.INT64:
            df[f.name] = pd.to_numeric(col, errors="coerce").astype("Int64")
    return df


def write_text(text: str, bucket: str, key: str) -> str:
    body = text.encode("utf-8")
    S3.put_object(Bucket=bucket, Key=key, Body=body, ContentType="text/csv")
    uri = f"s3://{bucket}/{key}"
    log_print(f"Wrote CSV ({len(body)} bytes, {text.count(chr(10)) - 1} rows) to {uri}")
    return uri


# ----- Lambda Handler ----- #
def handler(event, context):
    try:
        gba = build_from_tables(SOURCE_TABLE_URI, WORKFLOW_ALT_VALUES)
    except Exception as e:
        log_print(f"Build failed: {e}")
        sys.exit(1)

    try:
        write_text(to_csv_text(gba), RES_BUCKET, OUTPUT_KEY)
    except Exception as e:
        log_print(f"CSV write failed: {e}")
        sys.exit(1)


# ----- Optional Local Test ----- #
if __name__ == "__main__":
    handler({}, None)
