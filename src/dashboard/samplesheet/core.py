"""
Run queue: BaseSpace read sets waiting to be run, and launching them.

A read set is one biosample's merged R1/R2 from one BaseSpace run (newest
FASTQ generation only). It is either in the queue or not:

    - new read sets are in the queue (no row in tables/queue/ yet);
    - launching a workflow, or writing its manifest, takes them out;
    - anyone can take samples out, or put samples or whole runs back.

The queue is shared: the workflow is chosen when launching. "Workflows run"
lists the workflow_alt values recorded for the sample's ID in the metadata
and results tables, so it is visible what has already been run.

Launching writes the manifest (sample,fastq_1,fastq_2 with results-bucket
paths) to s3://<prod>/workflow/<workflow>/runs/<run>/manifest.csv and starts
the pipeline on Seqera with that folder as its output (shared.seqera).

Pure pandas, no Streamlit, so it can be tested on its own.
"""
from __future__ import annotations

import io
import uuid
from typing import Dict, List, Optional

import pandas as pd

from shared import data_processing as dp, io_ops

SOURCE_WORKFLOW = "basespace"
READ_SET_KEYS = ["id", "run", "timestamp"]
READ_SET_COLS = ["id", "id_alt", "run", "timestamp", "fastq_1", "fastq_2"]


# ---------------------------------------------------------------------------
# Loading
# ---------------------------------------------------------------------------
def _read(uri: str, filters=None, columns=None) -> pd.DataFrame:
    try:
        return io_ops.read_delta_as_pandas(uri, filters=filters, columns=columns)
    except Exception:
        return pd.DataFrame(columns=columns or [])


def load_tables(bucket: str) -> dict:
    base = f"s3://{bucket}"
    return {
        "reads": _read(f"{base}/{io_ops.FILES_PREFIX}",
                       filters=[("workflow_alt", "=", SOURCE_WORKFLOW), ("type", "=", "raw_reads")],
                       columns=["id", "id_alt", "workflow_alt", "run", "file", "timestamp", "current"]),
        "meta_workflows": _read(f"{base}/{io_ops.FILES_PREFIX}", columns=["id_alt", "workflow_alt"]),
        "results_workflows": _read(f"{base}/{io_ops.RESULTS_PREFIX}", columns=["id_alt", "workflow_alt"]),
        "samplesheet": _read(f"{base}/{io_ops.SAMPLESHEET_PREFIX}",
                             columns=["run", "id", "timestamp", "sample_name", "project", "description"]),
        "queue": _read(f"{base}/{io_ops.QUEUE_PREFIX}"),
        "launches": _read(f"{base}/{io_ops.LAUNCHES_PREFIX}"),
    }


# ---------------------------------------------------------------------------
# Read sets, workflows run, queue state
# ---------------------------------------------------------------------------
def read_sets(reads: pd.DataFrame, samplesheet: Optional[pd.DataFrame] = None) -> pd.DataFrame:
    """One row per biosample per BaseSpace run, newest generation only."""
    bs = reads[reads["workflow_alt"] == SOURCE_WORKFLOW] if "workflow_alt" in reads.columns else reads.iloc[0:0]
    if bs.empty:
        return pd.DataFrame(columns=READ_SET_COLS + ["sequenced", "project", "sample_name", "description"])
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


def workflows_by_sample(*tables: pd.DataFrame) -> Dict[str, List[str]]:
    """id_alt -> sorted workflow_alt values found in the given tables (BaseSpace itself left out)."""
    frames = [t[["id_alt", "workflow_alt"]] for t in tables if t is not None and not t.empty
              and {"id_alt", "workflow_alt"} <= set(t.columns)]
    if not frames:
        return {}
    df = pd.concat(frames).dropna()
    df = df[(df["id_alt"] != "") & (df["workflow_alt"] != "") & (df["workflow_alt"] != SOURCE_WORKFLOW)]
    return df.groupby("id_alt")["workflow_alt"].agg(lambda s: sorted(set(s))).to_dict()


def build_status(sets: pd.DataFrame, queue: Optional[pd.DataFrame], workflows: Dict[str, List[str]],
                 launches: Optional[pd.DataFrame] = None) -> pd.DataFrame:
    """`sets` plus queued, workflows_run, last_change, last_launch."""
    out = sets.copy()
    for c in ("queued", "workflows_run", "last_change", "last_launch"):
        out[c] = pd.Series(dtype=object)
    if out.empty:
        return out

    q = queue if queue is not None and not queue.empty else pd.DataFrame(columns=READ_SET_KEYS + ["queued"])
    if not q.empty:
        q = q.assign(timestamp=pd.to_numeric(q["timestamp"], errors="coerce").astype("int64"))
        q = q.sort_values("changed_at").drop_duplicates(READ_SET_KEYS, keep="last")
        q = q.assign(last_change=q.apply(
            lambda r: f"{'added' if r['queued'] else 'removed'} by {r['changed_by']} "
                      f"{pd.Timestamp(r['changed_at']):%Y-%m-%d}" + (f": {r['reason']}" if r.get("reason") else ""),
            axis=1))
        out = out.drop(columns=["queued", "last_change"]).merge(
            q[READ_SET_KEYS + ["queued", "last_change"]], on=READ_SET_KEYS, how="left")
    out["queued"] = out["queued"].map(lambda v: True if pd.isna(v) else bool(v))   # no row: queued
    out["workflows_run"] = out["id_alt"].map(lambda i: ", ".join(workflows.get(i, [])))

    if launches is not None and not launches.empty:
        la = launches.assign(timestamp=pd.to_numeric(launches["timestamp"], errors="coerce").astype("int64"))
        la = la.sort_values("launched_at").drop_duplicates(READ_SET_KEYS, keep="last")
        la = la.assign(last_launch=la["workflow"] + " " + la["workflow_run"])
        out = out.drop(columns=["last_launch"]).merge(la[READ_SET_KEYS + ["last_launch"]], on=READ_SET_KEYS, how="left")
    return out


# ---------------------------------------------------------------------------
# Queue changes
# ---------------------------------------------------------------------------
def queue_rows(selected: pd.DataFrame, queued: bool, user: str, reason: Optional[str] = None,
               launch_id: Optional[str] = None, now: Optional[pd.Timestamp] = None) -> pd.DataFrame:
    now = now or pd.Timestamp.now(tz="UTC")
    rows = pd.DataFrame({
        "id": selected["id"].values, "run": selected["run"].values,
        "timestamp": selected["timestamp"].astype("int64").values, "id_alt": selected["id_alt"].values,
        "queued": queued, "changed_by": user, "changed_at": now,
        "reason": (reason or "").strip() or None, "launch_id": launch_id,
    })
    return rows.drop_duplicates(READ_SET_KEYS, keep="last").reset_index(drop=True)


def runs_rows(sets: pd.DataFrame, runs: List[str]) -> pd.DataFrame:
    """Every read set of the given BaseSpace runs (to put whole runs back)."""
    return sets[sets["run"].isin(runs)]


def write_queue(bucket: str, rows: pd.DataFrame) -> None:
    io_ops.write_delta(rows, f"s3://{bucket}/{io_ops.QUEUE_PREFIX}", key_cols=dp.QUEUE_TABLE_MERGE_KEYS,
                       partition_by=dp.QUEUE_TABLE_PARTITIONS, table="queue")


# ---------------------------------------------------------------------------
# Manifests and launches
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
            "The same sample is selected from more than one BaseSpace run: "
            + ", ".join(sorted(f"{i} ({r})" for i, r in zip(dup["id"], dup["run"])))
            + ". Pick one run per sample.")
    df = pd.DataFrame({"sample": selected["id"], "fastq_1": selected["fastq_1"],
                       "fastq_2": selected["fastq_2"].fillna("")})
    buf = io.StringIO()
    df.to_csv(buf, index=False)
    return buf.getvalue()


def default_run_name(workflow: str, now: Optional[pd.Timestamp] = None) -> str:
    now = now or pd.Timestamp.now(tz="UTC")
    return f"{workflow.lower()}_{now:%Y%m%d-%H%M}"


def new_launch_id() -> str:
    return uuid.uuid4().hex[:12]


def launch_rows(selected: pd.DataFrame, *, workflow: str, workflow_run: str, manifest: str, user: str,
                launch_id: str, seqera_workflow_id: Optional[str] = None, note: Optional[str] = None,
                now: Optional[pd.Timestamp] = None) -> pd.DataFrame:
    now = now or pd.Timestamp.now(tz="UTC")
    return pd.DataFrame({
        "launch_id": launch_id, "workflow": workflow, "workflow_run": workflow_run,
        "id": selected["id"].values, "id_alt": selected["id_alt"].values, "run": selected["run"].values,
        "timestamp": selected["timestamp"].astype("int64").values,
        "fastq_1": selected["fastq_1"].values, "fastq_2": selected["fastq_2"].values,
        "manifest": manifest, "seqera_workflow_id": seqera_workflow_id,
        "launched_by": user, "launched_at": now, "note": (note or "").strip() or None,
    })


def write_launches(bucket: str, rows: pd.DataFrame) -> None:
    io_ops.write_delta(rows, f"s3://{bucket}/{io_ops.LAUNCHES_PREFIX}", key_cols=dp.LAUNCH_TABLE_MERGE_KEYS,
                       partition_by=dp.LAUNCH_TABLE_PARTITIONS, table="launches")


def launch(selected: pd.DataFrame, *, workflow: str, workflow_run: str, prod_bucket: str, res_bucket: str,
           user: str, s3, seqera=None, cfg: Optional[dict] = None, note: Optional[str] = None) -> Dict[str, str]:
    """Write the manifest, start the pipeline (unless seqera is None), record it.

    With `seqera` None only the manifest is written (no pipeline started).
    Nothing is recorded unless the launch succeeds; a failed launch removes the
    manifest it wrote, so a retry can use the same run name.
    """
    from shared import seqera as sq
    sq.check_run_name(workflow_run)
    text = manifest_csv(selected)
    paths = sq.run_paths(prod_bucket, workflow, workflow_run)
    if s3.list_objects_v2(Bucket=prod_bucket, Prefix=paths["prefix"], MaxKeys=1).get("KeyCount", 0):
        raise SamplesheetError(f"{paths['outdir']}/ already exists: choose another run name")

    launch_body = None
    if seqera is not None:
        launch_body = seqera.prepare(cfg, manifest=paths["manifest"], outdir=paths["outdir"], run_name=workflow_run)

    key = paths["prefix"] + "manifest.csv"
    s3.put_object(Bucket=prod_bucket, Key=key, Body=text.encode(), ContentType="text/csv")
    workflow_id = None
    if seqera is not None:
        try:
            workflow_id = seqera.launch(launch_body)
        except Exception:
            s3.delete_object(Bucket=prod_bucket, Key=key)
            raise

    launch_id = new_launch_id()
    what = f"launched {workflow} {workflow_run}" if workflow_id else f"manifest for {workflow} {workflow_run}"
    write_launches(res_bucket, launch_rows(selected, workflow=workflow, workflow_run=workflow_run,
                                           manifest=paths["manifest"], user=user, launch_id=launch_id,
                                           seqera_workflow_id=workflow_id, note=note))
    write_queue(res_bucket, queue_rows(selected, False, user, reason=what, launch_id=launch_id))
    return {"launch_id": launch_id, "manifest": paths["manifest"], "outdir": paths["outdir"],
            "seqera_workflow_id": workflow_id, "manifest_text": text}
