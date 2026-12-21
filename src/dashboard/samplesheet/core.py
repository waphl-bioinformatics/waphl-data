"""
Samplesheet builder: which BaseSpace read sets are ready to run for a workflow.

A read set is one biosample's merged R1/R2 from one BaseSpace run (newest FASTQ
generation only). For a chosen workflow each read set is:

    excluded   an active exclusion covers it (this run or every run; this
               workflow or every workflow; no end date, or one in the future)
    analyzed   the workflow already has results that used these reads (the
               metadata table has a row of that workflow with the same path),
               or -- optionally -- results for the same sample ID
    launched   a samplesheet with these reads was built and no results came back yet
    ready      none of the above

Pure pandas, no Streamlit, so it can be tested on its own.
"""
from __future__ import annotations

import io
import uuid
from typing import List, Optional

import pandas as pd

from shared import data_processing as dp, io_ops, schemas

SOURCE_WORKFLOW = "basespace"
STATUS_ORDER = ["ready", "launched", "analyzed", "excluded"]

READ_SET_COLS = ["id", "id_alt", "run", "timestamp", "fastq_1", "fastq_2"]


# ---------------------------------------------------------------------------
# Loading
# ---------------------------------------------------------------------------
def _read(uri: str, filters=None, columns=None) -> pd.DataFrame:
    try:
        return io_ops.read_delta_as_pandas(uri, filters=filters, columns=columns)
    except Exception:
        return pd.DataFrame(columns=columns or [])


def load_tables(bucket: str, workflow: str) -> dict:
    """Every table the builder needs, read from the results bucket."""
    base = f"s3://{bucket}"
    meta = _read(f"{base}/{io_ops.FILES_PREFIX}",
                 filters=[("workflow_alt", "in", [SOURCE_WORKFLOW, workflow]), ("type", "=", "raw_reads")],
                 columns=["id", "id_alt", "workflow_alt", "run", "file", "timestamp", "current"])
    return {
        "meta": meta,
        "samplesheet": _read(f"{base}/{io_ops.SAMPLESHEET_PREFIX}",
                             columns=["run", "id", "timestamp", "sample_name", "project", "description"]),
        "launches": _read(f"{base}/{io_ops.LAUNCHES_PREFIX}", filters=[("workflow", "=", workflow)]),
        "exclusions": _read(f"{base}/{io_ops.EXCLUSIONS_PREFIX}"),
    }


# ---------------------------------------------------------------------------
# Read sets and status
# ---------------------------------------------------------------------------
def read_sets(meta: pd.DataFrame, samplesheet: Optional[pd.DataFrame] = None) -> pd.DataFrame:
    """One row per biosample per BaseSpace run, newest generation only."""
    bs = meta[meta["workflow_alt"] == SOURCE_WORKFLOW] if "workflow_alt" in meta.columns else meta.iloc[0:0]
    if bs.empty:
        return pd.DataFrame(columns=READ_SET_COLS + ["sequenced"])
    bs = bs.assign(timestamp=pd.to_numeric(bs["timestamp"], errors="coerce").fillna(0).astype("int64"),
                   read=bs["file"].astype(str).str.extract(r"_(R[12])\.f(?:ast)?q\.gz$", expand=False))
    keys = ["id", "id_alt", "run", "timestamp"]
    wide = (bs.dropna(subset=["read"]).pivot_table(index=keys, columns="read", values="current", aggfunc="last")
            .reset_index().rename(columns={"R1": "fastq_1", "R2": "fastq_2"}))
    for c in ("fastq_1", "fastq_2"):
        if c not in wide.columns:
            wide[c] = None
    wide = wide[wide["fastq_1"].notna()]
    newest = wide.groupby(["id", "run"])["timestamp"].transform("max")
    out = wide[wide["timestamp"] == newest][READ_SET_COLS].copy()
    out["sequenced"] = pd.to_datetime(out["timestamp"], unit="s", utc=True)

    if samplesheet is not None and not samplesheet.empty:
        ss = samplesheet.assign(timestamp=pd.to_numeric(samplesheet["timestamp"], errors="coerce").astype("Int64"))
        ss = ss.drop_duplicates(["run", "id", "timestamp"], keep="last")
        out = out.merge(ss[["run", "id", "timestamp", "project", "sample_name", "description"]],
                        on=["run", "id", "timestamp"], how="left")
    for c in ("project", "sample_name", "description"):
        if c not in out.columns:
            out[c] = None
    return out.sort_values(["sequenced", "run", "id"], ascending=[False, True, True]).reset_index(drop=True)


def active_exclusions(exclusions: pd.DataFrame, now: Optional[pd.Timestamp] = None) -> pd.DataFrame:
    if exclusions is None or exclusions.empty:
        return pd.DataFrame(columns=["id_alt", "run", "workflow", "reason", "until", "excluded_by", "excluded_at"])
    now = now or pd.Timestamp.now(tz="UTC")
    ex = exclusions.copy()
    until = pd.to_datetime(ex["until"], utc=True, errors="coerce")
    keep = ex["active"].astype(bool) & (until.isna() | (until > now))
    return ex[keep].reset_index(drop=True)


def _exclusion_for(row, ex: pd.DataFrame, workflow: str) -> Optional[dict]:
    hit = ex[(ex["id_alt"] == row["id_alt"]) & ex["run"].isin(["", row["run"]]) & ex["workflow"].isin(["", workflow])]
    if hit.empty:
        return None
    h = hit.sort_values("excluded_at").iloc[-1]
    return h.to_dict()


def build_status(sets: pd.DataFrame, meta: pd.DataFrame, launches: pd.DataFrame, exclusions: pd.DataFrame,
                 workflow: str, match_by_id: bool = True, now: Optional[pd.Timestamp] = None) -> pd.DataFrame:
    """`sets` plus status, analyzed_in, launched, exclusion columns."""
    out = sets.copy()
    if out.empty:
        for c in ("status", "analyzed_in", "launched", "exclusion", "exclusion_until"):
            out[c] = pd.Series(dtype=object)
        return out

    wf = meta[(meta["workflow_alt"] == workflow)] if "workflow_alt" in meta.columns else meta.iloc[0:0]
    runs_by_path = wf.groupby("current")["run"].agg(lambda s: sorted(set(s))).to_dict()
    runs_by_id = wf[wf["id_alt"] != ""].groupby("id_alt")["run"].agg(lambda s: sorted(set(s))).to_dict()

    launches = launches if launches is not None else pd.DataFrame()
    launched_by_path = {}
    if not launches.empty:
        for col in ("fastq_1", "fastq_2"):
            for path, grp in launches.dropna(subset=[col]).groupby(col):
                launched_by_path.setdefault(path, set()).update(grp["launch_id"])

    ex = active_exclusions(exclusions, now)

    analyzed, by_id, launched, excl, excl_until, status = [], [], [], [], [], []
    for _, r in out.iterrows():
        paths = [p for p in (r["fastq_1"], r["fastq_2"]) if isinstance(p, str) and p]
        runs = sorted({x for p in paths for x in runs_by_path.get(p, [])})
        id_runs = [x for x in runs_by_id.get(r["id_alt"], []) if x not in runs] if match_by_id else []
        launch_ids = sorted({x for p in paths for x in launched_by_path.get(p, set())})
        e = _exclusion_for(r, ex, workflow) if not ex.empty else None

        analyzed.append(", ".join(runs + [f"{x} (by ID)" for x in id_runs]))
        launched.append(len(launch_ids))
        excl.append(e["reason"] if e else "")
        excl_until.append(e.get("until") if e else None)
        if e:
            status.append("excluded")
        elif runs or id_runs:
            status.append("analyzed")
        elif launch_ids:
            status.append("launched")
        else:
            status.append("ready")

    out["status"] = status
    out["analyzed_in"] = analyzed
    out["launched"] = launched
    out["exclusion"] = excl
    out["exclusion_until"] = excl_until
    return out


# ---------------------------------------------------------------------------
# Samplesheets
# ---------------------------------------------------------------------------
class SamplesheetError(ValueError):
    pass


def manifest_csv(selected: pd.DataFrame) -> str:
    """`sample,fastq_1,fastq_2` (the manifest format prod2res reads)."""
    if selected.empty:
        raise SamplesheetError("No samples selected.")
    dup = selected[selected.duplicated("id", keep=False)]
    if not dup.empty:
        raise SamplesheetError(
            "The same sample is selected from more than one run: "
            + ", ".join(sorted(f"{i} ({r})" for i, r in zip(dup["id"], dup["run"])))
            + ". Pick one run per sample.")
    df = pd.DataFrame({"sample": selected["id"], "fastq_1": selected["fastq_1"],
                       "fastq_2": selected["fastq_2"].fillna("")})
    buf = io.StringIO()
    df.to_csv(buf, index=False)
    return buf.getvalue()


def new_launch_id(workflow: str, now: Optional[pd.Timestamp] = None) -> str:
    now = now or pd.Timestamp.now(tz="UTC")
    return f"{workflow}-{now:%Y%m%d-%H%M%S}-{uuid.uuid4().hex[:6]}"


def launch_rows(selected: pd.DataFrame, workflow: str, user: str, launch_id: str,
                samplesheet: Optional[str] = None, note: Optional[str] = None,
                now: Optional[pd.Timestamp] = None) -> pd.DataFrame:
    now = now or pd.Timestamp.now(tz="UTC")
    return pd.DataFrame({
        "launch_id": launch_id, "workflow": workflow, "id": selected["id"].values,
        "id_alt": selected["id_alt"].values, "run": selected["run"].values,
        "timestamp": selected["timestamp"].astype("int64").values,
        "fastq_1": selected["fastq_1"].values, "fastq_2": selected["fastq_2"].values,
        "launched_by": user, "launched_at": now, "samplesheet": samplesheet or None, "note": note or None,
    })


def exclusion_rows(selected: pd.DataFrame, reason: str, user: str, this_run_only: bool,
                   workflow: str = "", until: Optional[pd.Timestamp] = None,
                   now: Optional[pd.Timestamp] = None) -> pd.DataFrame:
    if not str(reason or "").strip():
        raise ValueError("A reason is required to exclude samples.")
    now = now or pd.Timestamp.now(tz="UTC")
    rows = pd.DataFrame({
        "id_alt": selected["id_alt"].values, "id": selected["id"].values,
        "run": selected["run"].values if this_run_only else "",
        "workflow": workflow or "", "reason": reason.strip(), "active": True,
        "until": until, "excluded_by": user, "excluded_at": now, "lifted_by": None, "lifted_at": None,
    })
    return rows.drop_duplicates(dp.EXCLUSION_TABLE_MERGE_KEYS, keep="last").reset_index(drop=True)


def lift_rows(exclusions: pd.DataFrame, user: str, now: Optional[pd.Timestamp] = None) -> pd.DataFrame:
    now = now or pd.Timestamp.now(tz="UTC")
    out = exclusions.copy()
    out["active"] = False
    out["lifted_by"] = user
    out["lifted_at"] = now
    cols = [f.name for f in schemas.EXCLUSION_FIELDS]
    return out[[c for c in cols if c in out.columns]]


def matching_exclusions(selected: pd.DataFrame, exclusions: pd.DataFrame, workflow: str,
                        now: Optional[pd.Timestamp] = None) -> pd.DataFrame:
    """Active exclusions that cover any of the selected read sets."""
    ex = active_exclusions(exclusions, now)
    if ex.empty or selected.empty:
        return ex.iloc[0:0]
    hits = []
    for _, r in selected.iterrows():
        m = ex[(ex["id_alt"] == r["id_alt"]) & ex["run"].isin(["", r["run"]]) & ex["workflow"].isin(["", workflow])]
        hits.append(m)
    return pd.concat(hits).drop_duplicates(dp.EXCLUSION_TABLE_MERGE_KEYS).reset_index(drop=True)


# ---------------------------------------------------------------------------
# Writes
# ---------------------------------------------------------------------------
def write_launches(bucket: str, rows: pd.DataFrame) -> None:
    io_ops.write_delta(rows, f"s3://{bucket}/{io_ops.LAUNCHES_PREFIX}", key_cols=dp.LAUNCH_TABLE_MERGE_KEYS,
                       partition_by=dp.LAUNCH_TABLE_PARTITIONS, table="launches")


def write_exclusions(bucket: str, rows: pd.DataFrame) -> None:
    io_ops.write_delta(rows, f"s3://{bucket}/{io_ops.EXCLUSIONS_PREFIX}", key_cols=dp.EXCLUSION_TABLE_MERGE_KEYS,
                       partition_by=dp.EXCLUSION_TABLE_PARTITIONS, table="exclusions")


def save_text(uri: str, text: str) -> None:
    import boto3
    from shared.aws_ops import parse_uri
    bucket, key = parse_uri(uri)
    if not (uri.startswith("s3://") and bucket and key):
        raise ValueError(f"Not an S3 URI: {uri}")
    boto3.client("s3").put_object(Bucket=bucket, Key=key, Body=text.encode(), ContentType="text/csv")


def pipeline_workflows(scheme_dir="schemes") -> List[str]:
    """Workflows a samplesheet can be built for: schemes that are inspected."""
    import json
    from pathlib import Path
    out = []
    for f in sorted(Path(scheme_dir).glob("*.json")):
        try:
            sc = json.loads(f.read_text())
        except (OSError, ValueError):
            continue
        if sc.get("workflow") and sc.get("inspect", True) is not False:
            out.append(sc["workflow"])
    return sorted(set(out))
