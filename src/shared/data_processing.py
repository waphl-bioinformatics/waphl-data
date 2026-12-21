import re
import os
from typing import Any, Dict, Iterable, Optional

import pandas as pd
import fsspec

# =========================
# Table schemas & partitions
# =========================

# ----- All Files Table -----
# Column types live in shared/schemas.py (METADATA_FIELDS).
FILES_TABLE_KEYS = [
    "id",
    "id_alt",
    "workflow",
    "workflow_alt",
    "run",
    "file",
    "timestamp",
    "reportable",
    "type",
    "origin",
    "current",
    "inspected",
]
# Columns the dashboard may change after ingest. `type` is here because the
# dashboard re-derives unclassified types from `origin`; as a merge key, a
# re-typed row would be inserted again instead of updated.
FILES_TABLE_KEYS_MUTABLE = ["reportable", "inspected", "type"]
FILES_TABLE_MERGE_KEYS = [k for k in FILES_TABLE_KEYS if k not in FILES_TABLE_KEYS_MUTABLE]
# What a dashboard decision updates on an existing row. Ingest updates nothing
# (insert-only), so re-ingesting a run never resets `inspected`.
FILES_TABLE_DASHBOARD_UPDATE_COLS = FILES_TABLE_KEYS_MUTABLE + ["inspected_by", "inspected_at"]
FILES_TABLE_INGEST_UPDATE_COLS: list = []
FILES_TABLE_PARTITIONS = ["workflow_alt", "reportable", "inspected", "type"]

# ----- Results Table -----
# Column types live in shared/schemas.py (RESULTS_FIELDS). One row per result:
# a sample in a run, plus `reference` for workflows with one result per
# reference (VAPER; "" for everything else).
RESULTS_TABLE_MERGE_KEYS = ["id", "id_alt", "run", "workflow_alt", "reference"]
RESULTS_TABLE_PARTITIONS = ["workflow_alt", "status"]

# ----- Terra Cache -----
TERRA_CACHE_TABLE_KEYS = [
    "project",
    "workspace",
    "entity_type",
    "workflow_name",
    "submission_id",
    "submission_time",
    "transfer_status",
]
TERRA_CACHE_TABLE_KEYS_MUTABLE = ["transfer_status"]
TERRA_CACHE_TABLE_MERGE_KEYS = [
    k for k in TERRA_CACHE_TABLE_KEYS if k not in TERRA_CACHE_TABLE_KEYS_MUTABLE
]
TERRA_CACHE_TABLE_PARTITIONS = ["project", "workspace"]

# ----- BaseSpace Cache -----
# One row per FASTQ generation of a run. A requeue produces a new generation
# (new fingerprint), so it is picked up again instead of being skipped.
BASESPACE_CACHE_TABLE_KEYS = [
    "env",
    "run_id",
    "run",
    "generation",
    "fingerprint",
    "generation_time",
    "transfer_status",
]
BASESPACE_CACHE_TABLE_KEYS_MUTABLE = ["transfer_status"]
BASESPACE_CACHE_TABLE_MERGE_KEYS = ["env", "run_id", "fingerprint"]
BASESPACE_CACHE_TABLE_PARTITIONS = ["env"]

# ----- Sample sheet / launches / exclusions (types in shared/schemas.py) -----
SAMPLESHEET_TABLE_MERGE_KEYS = ["env", "run_id", "generation", "id"]
SAMPLESHEET_TABLE_PARTITIONS = ["env"]
LAUNCH_TABLE_MERGE_KEYS = ["launch_id", "id", "run", "timestamp"]
LAUNCH_TABLE_PARTITIONS = ["workflow"]
EXCLUSION_TABLE_MERGE_KEYS = ["id_alt", "run", "workflow"]
EXCLUSION_TABLE_PARTITIONS = None


# ==========
# Utilities
# ==========

def assign_alt_id(id_str: Optional[str], run: Optional[str]) -> Optional[str]:
    """
    Derive an alternate ID from `id_str` by matching known patterns.
    Falls back to removing a trailing run suffix and WA-suffixed segments.

    Returns None if `id_str` is falsy.
    """
    if not id_str:
        return None

    patterns = [r"(\d{4}JQ-\d{5})", r"(WA\d{7})"]
    for pattern in patterns:
        match = re.search(pattern, id_str)
        if match:
            return match.group(1)

    cleaned = re.sub(fr"[-_]?{re.escape(run or '')}$", "", id_str)
    cleaned = re.sub(r"-WA.*", "", cleaned)
    cleaned = cleaned.strip()
    return cleaned if cleaned else id_str


def assign_alt_workflow(workflow_str: Optional[str]) -> Optional[str]:
    """
    Map a workflow string to a known short name if it contains one of the
    recognized substrings. Otherwise, return the original string.
    """
    if not workflow_str:
        return None

    mapping = ("phoenix", "vaper", "theiaprok", "recapp", "basespace")
    lowered = workflow_str.lower()
    for wf in mapping:
        if wf in lowered:
            return wf
    return workflow_str


def standardize_data(
    data: Dict[str, Any],
    default_columns: Optional[Iterable[str]] = None,
) -> Dict[str, Any]:
    """
    Enrich a record dict with standardized fields and defaults.

    - Sets id_alt, workflow_alt, inspected
    - Ensures any `default_columns` exist with None values if missing
    """
    data["id_alt"] = assign_alt_id(data.get("id", ""), data.get("run", ""))
    data["workflow_alt"] = assign_alt_workflow(data.get("workflow", ""))
    data["inspected"] = False

    if default_columns:
        for c in default_columns:
            if c not in data:
                data[c] = None

    return data


def clean_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    """
    Normalize dtypes:
      - 'timestamp' -> int (coerce invalid to 0)
      - Fill NaN in object columns with empty strings
    """
    if "timestamp" in df.columns:
        df["timestamp"] = pd.to_numeric(df["timestamp"], errors="coerce").fillna(0).astype(int)

    obj_cols = df.select_dtypes(include="object").columns
    if len(obj_cols) > 0:
        df = df.fillna({col: "" for col in obj_cols})

    return df


def extract_stem(filepath: str) -> str:
    """Strip compound extensions like .fa.gz, .tsv, etc."""
    stem = os.path.basename(filepath)
    # Stop after removing known archive/text extensions so we don't kill dots in names
    for _ in range(3):
        s, ext = os.path.splitext(stem)
        if ext.lower() in {".gz", ".bz2", ".xz", ".zip", ".bz"}:
            stem = s
            continue
        if ext.lower() in {".fa", ".fasta", ".fq", ".fastq", ".tsv", ".csv", ".txt"}:
            stem = s
            continue
        break
    return stem

def read_table(path: str) -> pd.DataFrame:
    """Read local or s3:// TSV/CSV, autodetect sep with a safe fallback."""
    try:
        lower = path.lower()
        sep = "\t" if lower.endswith((".tsv", ".txt")) else ("," if lower.endswith(".csv") else None)
        with fsspec.open(path, "rb") as fh:
            if sep is not None:
                return pd.read_csv(fh, sep=sep)
            # try tsv then csv
            try:
                return pd.read_csv(fh, sep="\t")
            except Exception:
                fh.seek(0)
                return pd.read_csv(fh, sep=",")
    except Exception as e:
        print(f"⚠️ Failed to read table {path}: {e}")
        return pd.DataFrame()


# ---------------------------------------------------------------------------
# Run time of a result
# ---------------------------------------------------------------------------
_TS_IN_PATH = re.compile(r"/timestamp=(\d+)/")


def summary_timestamps(df_files: pd.DataFrame) -> Dict[str, int]:
    """current path -> timestamp (epoch seconds) for the summary files in a
    metadata-table frame."""
    if df_files is None or df_files.empty or not {"current", "timestamp"} <= set(df_files.columns):
        return {}
    d = df_files
    if "type" in d.columns:
        d = d[d["type"].astype(str) == "summary"]
    d = d.dropna(subset=["current", "timestamp"])
    return {str(c).strip(): int(t) for c, t in zip(d["current"], d["timestamp"])}


def _first(v) -> str:
    if isinstance(v, (list, tuple)) or (hasattr(v, "__len__") and not isinstance(v, str) and hasattr(v, "tolist")):
        v = list(v)
        return str(v[0]).strip() if v else ""
    return "" if v is None or (isinstance(v, float) and pd.isna(v)) else str(v).strip()


def run_timestamp(summary, assembly=None, ts_by_current: Optional[Dict[str, int]] = None):
    """(run time as a UTC Timestamp or None, where it came from).

    1. the summary file's timestamp in the metadata table ("metadata");
    2. the timestamp=<epoch> folder in the summary path, which the transfers
       write ("summary_path");
    3. the same in the first assembly path ("assembly_path")."""
    s = _first(summary)
    ts, src = None, ""
    if s and ts_by_current and s in ts_by_current:
        ts, src = ts_by_current[s], "metadata"
    else:
        for path, name in ((s, "summary_path"), (_first(assembly), "assembly_path")):
            m = _TS_IN_PATH.search(path or "")
            if m:
                ts, src = int(m.group(1)), name
                break
    if ts is None:
        return None, ""
    return pd.Timestamp(int(ts), unit="s", tz="UTC"), src
