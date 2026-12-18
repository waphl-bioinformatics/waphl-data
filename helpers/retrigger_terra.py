#!/usr/bin/env python3
"""
Get every GBA sample that is missing from the results table back into the
inspect queue: put already-transferred files back in the queue, and re-transfer
from Terra (the whole run) the samples that were never transferred.

Steps
  1. Coverage: GBA rows with status `unmatched` (by default; add `other_run`
     with --statuses) are the missing samples. The report comes from
     gba_coverage.py: pass --coverage <csv>, or leave it out to run the same
     check now against the same GBA file.
  2. Each missing sample is looked up in tables/metadata, in the same run and
     run, in any workflow (--workflow-alt all, the default; name one to restrict),
     matching id / id_alt the way gba_coverage.py does (exact, normalized,
     accession):
       in_queue     the sample has uninspected files: already in the queue
       requeue      the sample's files are all inspected, yet it has no result:
                    its files are set back to uninspected (inspected_by/at
                    cleared), the same write the dashboard makes. The run's
                    shared files (summary, log) come back too when the queue
                    is checked in the dashboard.
       transfer     no files for the sample in that run: the run needs a Terra transfer
  3. Runs with a `transfer` sample are looked up among the Terra submissions:
     those in the workspaces themselves (--terra-project / --workspaces, by
     default the gather job's TERRA_PROJECT / TERRA_WORKSPACES), plus the Terra
     cache (tables/cache/terra). The cache alone isn't enough: the gather job only
     records the newest submission per data table that it handled. A
     submission is used if the gather job would accept it (Done, at least one
     workflow succeeded, its data table still exists). The run is matched to the
     submission's data table (`entity_type`, which the copy job uses as the run
     name), ignoring case. The newest submission whose workflow name matches
     --workflow-regex is used. The default is any workflow the copy job has a scheme
     for (the `workflow` values in schemes/*.json, e.g. phoenix|theiaprok|vaper),
     since that's how it picks a scheme; with --workflow-alt set to one workflow,
     that workflow;
     basespace workflows are always excluded.
       submit                the whole submission is copied again. Ingest is
                             insert-only, so files already in the table keep
                             their review state, and only the new ones are queued.
       terra_missing_sample  that submission was already copied (its files are in
                             the table) and the sample still isn't there: it is not
                             in that Terra submission. Check the workspace.
       not_found             no finished, successful submission on a data table
                             named after that run, in the workspaces or the cache.
                             `other_workflows` lists any found under other workflows.
       in_flight             its copy job is already queued or running.

Dry run by default: prints the plan and writes two CSVs: --out (one row per
run) and <out>_samples.csv (one row per missing sample). --apply writes the
requeue changes, then submits the Terra copy jobs, using the same Batch queue,
job definition and environment as the gather job (each copy updates the
metadata table and the cache status, and sends the usual transfer email).

Pacing (--apply)
  Before each submission the script waits until fewer than --max-running copy
  jobs are queued or running on the job queue (the gather job's own included),
  then waits --delay minutes more. The defaults (1 job, 5 minutes) mean one copy
  at a time with a 5-minute gap after each finishes. --limit caps submissions
  per invocation. The run CSV is rewritten after every submission. Rerunning
  re-derives everything, so samples that have been copied or requeued show up as
  `in_queue`.

Usage (repo root; AWS credentials for the results bucket and batch:SubmitJob/ListJobs/DescribeJobs):
  PYTHONPATH=src python helpers/retrigger_terra.py --bucket <res-bucket>                       # dry run
  PYTHONPATH=src python helpers/retrigger_terra.py --bucket <res-bucket> \\
      --job-queue <terra-copy-queue> --job-definition <terra-copy-jobdef> --apply
  PYTHONPATH=src python helpers/retrigger_terra.py --bucket <res-bucket> --requeue-only --apply

The job queue and definition are the gather job's JOB_QUEUE / JOB_DEFINITION
(env vars of the same names are used when the options are left out). Google
credentials come from the job definition's GOOGLE_CLOUD_CREDENTIALS default;
pass --google-credentials s3://... to override. The Terra search runs on this
machine and needs Google credentials there too: --google-credentials (an s3://
URI, as the gather job uses, or a local key file), or GOOGLE_CLOUD_CREDENTIALS,
or application default credentials (gcloud auth application-default login).
--no-terra-search uses the cache alone.
"""
from __future__ import annotations

import argparse
import os
import re
import sys
import time
from datetime import datetime
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent
# gba_coverage.py is normally next to this script (helpers/); also look in
# ./helpers when the script was saved elsewhere and is run from the repo root.
for p in (Path.cwd() / "src", HERE.parent / "src", Path.cwd() / "helpers", HERE):
    if p.is_dir() and str(p) not in sys.path:
        sys.path.insert(0, str(p))
try:
    import gba_coverage as cov  # noqa: E402
except ModuleNotFoundError as e:
    if e.name != "gba_coverage":
        raise
    raise SystemExit("gba_coverage.py not found. Put retrigger_terra.py in the repo's helpers/ folder "
                     "next to it, or run from the repo root.")

FILES_PREFIX = "tables/metadata"
CACHE_PREFIX = "tables/cache/terra"
EXCLUDE_WORKFLOW_PATTERNS = [r"basespace"]  # same as prod2res_terra.gather
IN_FLIGHT_STATUSES = ("SUBMITTED", "PENDING", "RUNNABLE", "STARTING", "RUNNING")
TERMINAL = {"SUCCEEDED", "FAILED"}
POLL_SECONDS = 60
NOT_ID_COLS = {"gba_run", "gba_run_source"}


def log(msg: str) -> None:
    print(f"[{datetime.now():%H:%M:%S}] {msg}", flush=True)


def key(v) -> str:
    return cov.clean(v).upper()


def batch_job_name(project, workspace, submission_id) -> str:
    """Same name the gather job uses, so each side sees the other's jobs."""
    return f"{project[:10]}_{workspace[:10]}_{submission_id[:8]}"


# ---------- inputs ----------
def coverage_report(a) -> pd.DataFrame:
    if a.coverage:
        rep = cov.read_gba(a.coverage)
    else:
        log("running the GBA coverage check")
        out = a.out.replace(".csv", "") + "_coverage.csv"
        cov.main(["--bucket", a.bucket, "--workflow-alt", a.workflow_alt, "--out", out]
                 + (["--gba", a.gba] if a.gba else []))
        rep = pd.read_csv(out, dtype=str, keep_default_na=False)
    if "gba_run" not in rep.columns:
        raise SystemExit("The coverage report has no gba_run column: rerun gba_coverage.py (it takes the run "
                         "from a run column or from run=<name> in the assembly/fastq paths).")
    return rep


def read_metadata(base: str, workflow_alt: str) -> pd.DataFrame:
    from deltalake import DeltaTable
    dt = DeltaTable(f"{base}/{FILES_PREFIX}")
    if workflow_alt == "all":
        return dt.to_pandas()
    try:
        return dt.to_pandas(filters=[("workflow_alt", "=", workflow_alt)])
    except Exception:
        df = dt.to_pandas()
        return df[df["workflow_alt"].astype(str) == workflow_alt]


def scheme_workflows() -> list:
    """The `workflow` values of the schemes the copy job can use."""
    import json
    for d in (Path.cwd() / "schemes", HERE.parent / "schemes"):
        if d.is_dir():
            out = []
            for f in sorted(d.glob("*.json")):
                try:
                    w = str(json.loads(f.read_text()).get("workflow", "")).strip()
                except Exception:
                    continue
                if w:
                    out.append(w)
            return out
    return []


def default_workflow_regex(workflow_alt: str) -> str | None:
    if workflow_alt != "all":
        return re.escape(workflow_alt)
    names = scheme_workflows()
    return "|".join(re.escape(n) for n in names) if names else None


def terra_cache(base: str) -> pd.DataFrame:
    from deltalake import DeltaTable
    df = DeltaTable(f"{base}/{CACHE_PREFIX}").to_pandas().astype(str)
    return df.assign(found_in="cache")


SUBMISSION_COLS = ["project", "workspace", "entity_type", "workflow_name", "submission_id",
                   "submission_time", "transfer_status", "found_in"]


def set_google_credentials(src: str | None) -> None:
    """Google credentials for the Terra API: an s3:// URI (downloaded, like the
    gather job does), a local JSON key file, or nothing (application default
    credentials, e.g. after `gcloud auth application-default login`)."""
    if not src:
        return
    if src.startswith("s3://"):
        import tempfile
        import boto3
        b, k = src[5:].split("/", 1)
        local = os.path.join(tempfile.mkdtemp(), "google_credentials.json")
        boto3.client("s3").download_file(b, k, local)
        os.chmod(local, 0o600)
        src = local
    os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = src


def parse_submission(project: str, workspace: str, s: dict, entity_types) -> dict:
    """One Terra submission -> a cache-shaped row. `reason` is blank when the
    gather job would accept it (finished, at least one workflow succeeded, its
    data table still exists, not an excluded workflow); otherwise it says why not."""
    from datetime import timezone
    from dateutil import parser
    ent = re.sub("_set$", "", (s.get("submissionEntity") or {}).get("entityType", ""))
    wf = s.get("methodConfigurationName", "")
    if s.get("status") != "Done":
        reason = f"not finished ({s.get('status')})"
    elif "Succeeded" not in (s.get("workflowStatuses") or {}):
        reason = "no workflow succeeded"
    elif ent not in entity_types:
        reason = "data table no longer exists"
    elif re.search("|".join(EXCLUDE_WORKFLOW_PATTERNS), wf, flags=re.I):
        reason = "excluded workflow"
    else:
        reason = ""
    try:
        # Same conversion as the gather job, so the time matches the copied files' timestamp.
        t = str(int(parser.isoparse(s["submissionDate"]).replace(tzinfo=timezone.utc).timestamp()))
    except Exception:
        t, reason = "", reason or "no submission date"
    return {"project": project, "workspace": workspace, "entity_type": ent, "workflow_name": wf,
            "submission_id": s.get("submissionId", ""), "submission_time": t, "transfer_status": "",
            "found_in": "terra", "reason": reason}


def terra_scan(project: str, workspaces, api=None) -> tuple[pd.DataFrame, dict]:
    """Every submission in the workspaces, straight from Terra, with `reason`
    blank for the ones the gather job would accept; plus the data table names
    per workspace. The cache only holds the newest submission per data table
    that the gather job has handled, so older runs are only found this way."""
    if api is None:
        from firecloud import api
    rows, tables = [], {}
    for ws in workspaces:
        r = api.list_entity_types(project, ws)
        if r.status_code != 200:
            raise SystemExit(f"Terra: can't list data tables in {project}/{ws} ({r.status_code}): {r.text[:200]}")
        types = r.json()
        tables[ws] = set(types)
        r = api.list_submissions(project, ws)
        if r.status_code != 200:
            raise SystemExit(f"Terra: can't list submissions in {project}/{ws} ({r.status_code}): {r.text[:200]}")
        subs = r.json()
        found = [parse_submission(project, ws, x, types) for x in subs]
        log(f"Terra {project}/{ws}: {len(subs):,} submissions, {sum(not f['reason'] for f in found):,} eligible, "
            f"{len(types):,} data tables")
        rows += found
    return pd.DataFrame(rows, columns=SUBMISSION_COLS + ["reason"]), tables


def terra_submissions(project: str, workspaces, api=None) -> pd.DataFrame:
    """The eligible submissions only."""
    allsubs, _ = terra_scan(project, workspaces, api)
    return allsubs[allsubs["reason"] == ""][SUBMISSION_COLS].reset_index(drop=True)


def explain_not_found(plan: pd.DataFrame, allsubs: pd.DataFrame, tables: dict, workflow_regex: str | None):
    """Fill `not_found_reason` for runs with no usable submission."""
    if plan.empty or "action" not in plan:
        return plan
    plan = plan.copy()
    plan["not_found_reason"] = ""
    subs = allsubs.assign(run_key=allsubs["entity_type"].map(key)) if len(allsubs) else allsubs
    table_ws = {}
    for ws, names in tables.items():
        for n in names:
            table_ws.setdefault(key(n), []).append(ws)
    for i in plan.index[plan["action"] == "not_found"]:
        rk = key(plan.at[i, "run"])
        g = subs[subs["run_key"] == rk] if len(subs) else subs
        if g is None or not len(g):
            ws = table_ws.get(rk)
            why = (f"data table exists ({', '.join(ws)}) but no submission ran on it" if ws
                   else "no data table or submission with this name in the workspaces")
        else:
            ok = g[g["reason"] == ""]
            if len(ok) and workflow_regex:
                why = "only other workflows succeeded: " + "; ".join(sorted(set(ok["workflow_name"]))[:4])
            else:
                c = g.loc[g["reason"] != "", "reason"].value_counts()
                why = "submissions not usable: " + "; ".join(f"{k} x{v}" for k, v in c.items())
        plan.at[i, "not_found_reason"] = why
    return plan


def combine_submissions(cache: pd.DataFrame, terra: pd.DataFrame) -> pd.DataFrame:
    """Terra and cache rows together, one per submission; the cache's transfer status is kept."""
    if terra is None or terra.empty:
        return cache
    status = cache.drop_duplicates("submission_id").set_index("submission_id")["transfer_status"]
    terra = terra.copy()
    terra["transfer_status"] = terra["submission_id"].map(status).fillna("")
    terra.loc[terra["submission_id"].isin(status.index), "found_in"] = "terra+cache"
    rest = cache[~cache["submission_id"].isin(terra["submission_id"])]
    return pd.concat([terra, rest[[c for c in SUBMISSION_COLS if c in rest.columns]]], ignore_index=True)


# ---------- plan ----------
def _candidates(row, id_cols) -> list:
    out = []
    for c in id_cols:
        out += cov.parts(row.get(c))
    return list(dict.fromkeys(out))


def plan_samples(report: pd.DataFrame, meta: pd.DataFrame, statuses=("unmatched",)) -> pd.DataFrame:
    """One row per missing GBA sample: in_queue / requeue / transfer, plus the
    metadata row labels (`meta_rows`) to requeue."""
    id_cols = [c for c in report.columns if c.startswith("gba_") and c not in NOT_ID_COLS]
    rep = report[report["status"].isin(statuses)].copy()
    rep["run_key"] = rep["gba_run"].map(key)
    rep = rep[rep["run_key"] != ""]

    meta = meta.copy()
    meta["run_key"] = meta["run"].map(key) if len(meta) else pd.Series(dtype=str)
    sub = meta[meta["run_key"].isin(set(rep["run_key"]))]
    # Shared run files (blank id_alt) are not a sample's files.
    sub = sub[sub["id_alt"].map(cov.clean) != ""] if len(sub) else sub
    # One index per run, so a match in another run can't hide one in this run.
    idx = {rk: cov.ResultsIndex(g[["id", "id_alt", "run"]].assign(_label=g.index))
           for rk, g in sub.groupby("run_key")} if len(sub) else {}

    out = []
    for _, g in rep.iterrows():
        cands = _candidates(g, id_cols)
        rec = {"run": g["gba_run"], "run_key": g["run_key"], "sample": "; ".join(cands[:2]),
               "gba_status": g["status"], "files": 0, "uninspected": 0, "origins": "",
               "sample_action": "transfer", "meta_rows": []}
        ri = idx.get(g["run_key"])
        if ri is not None and cands:
            _, hits = ri.find(cands, g["gba_run"])
            labels = list(ri.rows.loc[hits, "_label"]) if hits else []
            if labels:
                m = meta.loc[labels]
                insp = m["inspected"].fillna(False).astype(bool)
                rec.update(files=len(m), uninspected=int((~insp).sum()),
                           origins="; ".join(sorted({str(o).split("://")[0] for o in m["origin"]})))
                if (~insp).any():
                    rec["sample_action"] = "in_queue"
                else:
                    rec.update(sample_action="requeue", meta_rows=labels)
        out.append(rec)
    cols = ["run", "run_key", "sample", "gba_status", "files", "uninspected", "origins", "sample_action", "meta_rows"]
    return pd.DataFrame(out, columns=cols)


def plan_runs(samples: pd.DataFrame, meta: pd.DataFrame, cache: pd.DataFrame, in_flight: set | None,
              workflow_regex: str | None = None, force_runs=()) -> pd.DataFrame:
    """One row per GBA run with missing samples; action `submit` for runs to copy from Terra."""
    cache = cache.copy()
    if "found_in" not in cache.columns:
        cache["found_in"] = "cache"
    cache["run_key"] = cache["entity_type"].map(key)
    cache = cache[~cache["workflow_name"].str.contains("|".join(EXCLUDE_WORKFLOW_PATTERNS), case=False, regex=True)]
    # For runs left without a match: what Terra has for that data table under other workflows.
    other_wf = cache.groupby("run_key")["workflow_name"].agg(lambda s: "; ".join(sorted(set(s))[:5]))
    if workflow_regex:
        cache = cache[cache["workflow_name"].str.contains(workflow_regex, case=False, regex=True)]
    cache["_t"] = pd.to_numeric(cache["submission_time"], errors="coerce")
    newest = cache.sort_values("_t").groupby("run_key").tail(1).set_index("run_key")

    meta = meta.copy()
    if len(meta):
        meta["run_key"] = meta["run"].map(key)
        meta["_gs"] = meta["origin"].astype(str).str.startswith("gs://")
        meta["_t"] = pd.to_numeric(meta["timestamp"], errors="coerce")
    force = {key(r) for r in force_runs}

    out = []
    for run_key, g in samples.groupby("run_key", sort=True):
        acts = g["sample_action"].value_counts()
        rec = {"run": g["run"].iloc[0], "missing_samples": len(g),
               "in_queue": int(acts.get("in_queue", 0)), "requeue": int(acts.get("requeue", 0)),
               "transfer": int(acts.get("transfer", 0)),
               "requeue_files": int(g.loc[g["sample_action"] == "requeue", "files"].sum()),
               "transfer_samples": "; ".join(g.loc[g["sample_action"] == "transfer", "sample"].head(5)),
               "project": "", "workspace": "", "workflow_name": "", "submission_id": "", "submission_time": "",
               "cache_status": "", "found_in": "", "other_workflows": "", "action": "", "job_name": "", "job_id": "", "job_status": ""}
        if run_key in newest.index:
            c = newest.loc[run_key]
            rec.update(project=c["project"], workspace=c["workspace"], workflow_name=c["workflow_name"],
                       submission_id=c["submission_id"], submission_time=c["submission_time"],
                       cache_status=c["transfer_status"], found_in=c["found_in"],
                       job_name=batch_job_name(c["project"], c["workspace"], c["submission_id"]))
        if not rec["transfer"] and run_key not in force:
            rec["action"] = "requeue" if rec["requeue"] else "in_queue"
        elif not rec["submission_id"]:
            rec["action"] = "not_found"
            rec["other_workflows"] = other_wf.get(run_key, "")
        elif in_flight and rec["job_name"] in in_flight:
            rec["action"] = "in_flight"
        elif run_key not in force and _submission_copied(meta, run_key, rec["submission_time"]):
            rec["action"] = "terra_missing_sample"
        else:
            rec["action"] = "submit"
        out.append(rec)
    return pd.DataFrame(out)


def _submission_copied(meta: pd.DataFrame, run_key: str, submission_time: str) -> bool:
    """Terra rows carry the submission time (epoch seconds) as their timestamp."""
    t = pd.to_numeric(submission_time, errors="coerce")
    if not len(meta) or pd.isna(t):
        return False
    m = meta[(meta["run_key"] == run_key) & meta["_gs"]]
    return bool((m["_t"] == int(t)).any())


# ---------- requeue ----------
def requeue(meta: pd.DataFrame, samples: pd.DataFrame, uri: str) -> int:
    from shared import data_processing, io_ops, schemas
    labels = [l for rows in samples.loc[samples["sample_action"] == "requeue", "meta_rows"] for l in rows]
    if not labels:
        return 0
    df = meta.loc[sorted(set(labels))].copy()
    df["inspected"] = False
    df["inspected_by"] = None
    df["inspected_at"] = pd.NaT
    cols = [f.name for f in schemas.METADATA_FIELDS if f.name in df.columns]
    io_ops.write_delta(df=df[cols], uri=uri, key_cols=data_processing.FILES_TABLE_MERGE_KEYS,
                       partition_by=data_processing.FILES_TABLE_PARTITIONS, table="metadata",
                       update_cols=data_processing.FILES_TABLE_DASHBOARD_UPDATE_COLS)
    return len(df)


# ---------- batch ----------
class Batch:
    def __init__(self, queue, definition, client=None):
        import boto3
        self.queue, self.definition = queue, definition
        self.c = client or boto3.client("batch")

    def in_flight(self) -> set | None:
        names = set()
        try:
            pages = self.c.get_paginator("list_jobs")
            for s in IN_FLIGHT_STATUSES:
                for p in pages.paginate(jobQueue=self.queue, jobStatus=s):
                    names.update(j["jobName"] for j in p.get("jobSummaryList", []))
        except Exception as e:
            log(f"WARNING: could not list Batch jobs: {e}")
            return None
        return names

    def running_count(self) -> int | None:
        n = self.in_flight()
        return None if n is None else len(n)

    def submit(self, row, bucket, google_credentials=None) -> str:
        env = {"TERRA_PROJECT": row["project"], "TERRA_WORKSPACE": row["workspace"],
               "TERRA_SUBMISSIONID": row["submission_id"], "TERRA_WORKFLOW": row["workflow_name"],
               "TERRA_SUBMISSIONENTITY": row["run_entity"], "TERRA_SUBMISSIONTIME": row["submission_time"],
               "DEST_BUCKET": bucket}
        if google_credentials:
            env["GOOGLE_CLOUD_CREDENTIALS"] = google_credentials
        r = self.c.submit_job(jobName=row["job_name"], jobQueue=self.queue, jobDefinition=self.definition,
                              containerOverrides={"environment": [{"name": k, "value": str(v)} for k, v in env.items()]})
        return r["jobId"]

    def statuses(self, ids) -> dict:
        out = {}
        ids = [i for i in ids if i]
        for i in range(0, len(ids), 100):
            for j in self.c.describe_jobs(jobs=ids[i:i + 100]).get("jobs", []):
                out[j["jobId"]] = j["status"]
        return out


def wait_for_slot(batch: Batch, max_running: int, sleep=time.sleep) -> None:
    announced = False
    while True:
        n = batch.running_count()
        if n is None or n < max_running:
            return
        if not announced:
            log(f"waiting: {n} copy job(s) queued or running (limit {max_running})")
            announced = True
        sleep(POLL_SECONDS)


def run_submissions(plan: pd.DataFrame, cache: pd.DataFrame, batch: Batch, bucket: str, out: str,
                    max_running=1, delay_min=5.0, limit=None, google_credentials=None,
                    wait_at_end=True, sleep=time.sleep) -> pd.DataFrame:
    # The job needs the cache's entity_type exactly as written (case included).
    ent = cache.drop_duplicates("submission_id").set_index("submission_id")["entity_type"]
    todo = plan.index[plan["action"] == "submit"].tolist()[:limit]
    log(f"{len(todo)} run(s) to submit; up to {max_running} copy job(s) at a time, {delay_min:g} min apart")
    for n, i in enumerate(todo, 1):
        wait_for_slot(batch, max_running, sleep)
        if n > 1 and delay_min > 0:
            log(f"pausing {delay_min:g} min")
            sleep(delay_min * 60)
            wait_for_slot(batch, max_running, sleep)
        row = plan.loc[i].to_dict()
        live = batch.in_flight() or set()
        if row["job_name"] in live:  # the gather job got there first
            plan.loc[i, "action"] = "in_flight"
            plan.to_csv(out, index=False)
            continue
        row["run_entity"] = ent.get(row["submission_id"], row["run"])
        try:
            plan.loc[i, "job_id"] = batch.submit(row, bucket, google_credentials)
            plan.loc[i, "action"] = "submitted"
            log(f"[{n}/{len(todo)}] submitted {row['run']} ({row['workflow_name']}, {row['submission_id'][:8]})")
        except Exception as e:
            plan.loc[i, "action"] = "submit_failed"
            plan.loc[i, "job_status"] = str(e)[:200]
            log(f"[{n}/{len(todo)}] FAILED to submit {row['run']}: {e}")
        plan.to_csv(out, index=False)

    ids = plan.loc[plan["action"] == "submitted", "job_id"].tolist()
    if ids and wait_at_end:
        log("waiting for the submitted jobs to finish")
        while True:
            st = batch.statuses(ids)
            plan.loc[plan["action"] == "submitted", "job_status"] = plan["job_id"].map(st)
            plan.to_csv(out, index=False)
            if all(v in TERMINAL for v in st.values()) and len(st) == len(ids):
                break
            sleep(POLL_SECONDS)
    return plan


# ---------- main ----------
def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bucket", required=True, help="results bucket (name or s3:// URI)")
    ap.add_argument("--coverage", help="gba_coverage.py report; default: run the check now")
    ap.add_argument("--gba", help="GBA CSV for the check (default <bucket>/tables/gba.csv)")
    ap.add_argument("--workflow-alt", default="all",
                    help="workflow_alt to compare results and search files in (default all; name one to restrict)")
    ap.add_argument("--statuses", nargs="+", default=["unmatched"],
                    help="coverage statuses that count as missing (default: unmatched; add other_run if wanted)")
    ap.add_argument("--workflow-regex", help="Terra workflow names to use, a regex (default: any workflow with a scheme, or the --workflow-alt)")
    ap.add_argument("--force-run", nargs="+", default=[], help="submit these runs to Terra whatever the plan says")
    ap.add_argument("--requeue-only", action="store_true", help="with --apply, only requeue; submit nothing")
    ap.add_argument("--job-queue", default=os.environ.get("JOB_QUEUE"))
    ap.add_argument("--job-definition", default=os.environ.get("JOB_DEFINITION"))
    ap.add_argument("--terra-project", default=os.environ.get("TERRA_PROJECT"),
                    help="Terra billing project (default: env TERRA_PROJECT)")
    ap.add_argument("--workspaces", nargs="+",
                    default=[w for w in os.environ.get("TERRA_WORKSPACES", "").split(",") if w.strip()],
                    help="Terra workspaces to search (default: env TERRA_WORKSPACES, comma-separated)")
    ap.add_argument("--no-terra-search", action="store_true", help="use only the Terra cache table")
    ap.add_argument("--google-credentials", default=os.environ.get("GOOGLE_CLOUD_CREDENTIALS"),
                    help="Google credentials: s3:// URI or local JSON key (default: env GOOGLE_CLOUD_CREDENTIALS, "
                         "else application default credentials). An s3:// URI is also passed to the copy jobs.")
    ap.add_argument("--max-running", type=int, default=1, help="copy jobs allowed on the queue at once (default 1)")
    ap.add_argument("--delay", type=float, default=5.0, help="minutes to wait between submissions (default 5)")
    ap.add_argument("--limit", type=int, help="submit at most this many runs")
    ap.add_argument("--no-wait", action="store_true", help="don't wait for the last jobs to finish")
    ap.add_argument("--out", default="terra_retrigger.csv", help="per-run plan CSV (default ./terra_retrigger.csv)")
    ap.add_argument("--apply", action="store_true", help="requeue and submit (default: dry run)")
    a = ap.parse_args(argv)

    base = cov.base_uri(a.bucket)
    bucket = base[5:] if base.startswith("s3://") else a.bucket
    report = coverage_report(a)
    meta, cache = read_metadata(base, a.workflow_alt), terra_cache(base)
    if not a.no_terra_search:
        if not (a.terra_project and a.workspaces):
            raise SystemExit("Searching Terra needs --terra-project and --workspaces (or TERRA_PROJECT / "
                             "TERRA_WORKSPACES); use --no-terra-search to rely on the cache alone.")
        set_google_credentials(a.google_credentials)
        allsubs, tables = terra_scan(a.terra_project, [w.strip() for w in a.workspaces])
        cache = combine_submissions(cache, allsubs[allsubs["reason"] == ""][SUBMISSION_COLS])
    else:
        allsubs, tables = pd.DataFrame(columns=SUBMISSION_COLS + ["reason"]), {}

    submitting = a.apply and not a.requeue_only
    batch = None
    if a.job_queue:
        batch = Batch(a.job_queue, a.job_definition)
    if submitting and not (a.job_queue and a.job_definition):
        raise SystemExit("--apply needs --job-queue and --job-definition (or JOB_QUEUE / JOB_DEFINITION), "
                         "or --requeue-only.")
    in_flight = batch.in_flight() if batch else None

    no_run = int((report["status"].isin(a.statuses) & report["gba_run"].map(cov.clean).eq("")).sum())
    samples = plan_samples(report, meta, a.statuses)
    wf_regex = a.workflow_regex or default_workflow_regex(a.workflow_alt)
    log(f"workflows: results/files {a.workflow_alt}; Terra workflow names matching {wf_regex or 'anything'}")
    plan = plan_runs(samples, meta, cache, in_flight, wf_regex, a.force_run)
    plan = explain_not_found(plan, allsubs, tables, wf_regex)
    samples_out = a.out.replace(".csv", "") + "_samples.csv"
    samples.drop(columns="meta_rows").to_csv(samples_out, index=False)
    plan.to_csv(a.out, index=False)
    if plan.empty:
        print(f"No missing GBA samples with a run to act on (statuses {a.statuses}; {no_run} without a run).")
        return 0

    sa = samples["sample_action"].value_counts()
    print(f"\nMissing GBA samples: {len(samples):,}" + (f" (+{no_run:,} with no run, not handled)" if no_run else ""))
    print(f"  {'in_queue':<22}{int(sa.get('in_queue', 0)):>6,}   already waiting for inspection")
    print(f"  {'requeue':<22}{int(sa.get('requeue', 0)):>6,}   files inspected, no result: back to the queue "
          f"({int(samples.loc[samples['sample_action'] == 'requeue', 'files'].sum()):,} files)")
    print(f"  {'transfer':<22}{int(sa.get('transfer', 0)):>6,}   not transferred: whole run from Terra")
    ra = plan["action"].value_counts()
    t_runs = plan[plan["transfer"] > 0]
    print(f"\nRuns needing a Terra transfer: {len(t_runs):,}")
    for k in ("submit", "in_flight", "terra_missing_sample", "not_found"):
        print(f"  {k:<22}{int(ra.get(k, 0)):>6,}")
    show = plan[plan["action"] == "submit"]
    if len(show):
        print("\nTo submit:")
        print(show[["run", "transfer", "workspace", "workflow_name", "submission_id", "found_in"]]
              .head(30).to_string(index=False))
    for k in ("not_found", "terra_missing_sample"):
        miss = plan[plan["action"] == k]
        if len(miss):
            print(f"\n{k} (first {min(20, len(miss))}): " + ", ".join(miss["run"].head(20)))
    nf = plan[plan["action"] == "not_found"]
    if len(nf) and nf["not_found_reason"].ne("").any():
        why = nf["not_found_reason"].str.split(":").str[0].str.replace(r" \(.*\)", "", regex=True)
        print("\nWhy not_found:")
        for k, v in why.value_counts().items():
            print(f"  {v:>5,}  {k}")
        print(f"  (per run: not_found_reason in {a.out})")
    if len(nf):
        ow = nf[nf["other_workflows"] != ""]
        if len(ow):
            print(f"  {len(ow):,} of these have submissions under other workflows (see other_workflows), e.g. "
                  f"{ow['run'].iloc[0]}: {ow['other_workflows'].iloc[0]}")
        if len(nf) == len(t_runs):
            names = sorted(set(cache["entity_type"]))
            print(f"  No run matched at all. Data table names seen ({len(names):,}), e.g.: "
                  + ", ".join(names[:8]) + "\n  Compare them with the GBA run names: they must be the same.")

    if not a.apply:
        print(f"\nDry run. Plans: {a.out} (runs), {samples_out} (samples). Add --apply to requeue and submit.")
        return 0

    n = requeue(meta, samples, f"{base}/{FILES_PREFIX}")
    log(f"requeued {n:,} file(s) for {int(sa.get('requeue', 0)):,} sample(s)")
    if not submitting:
        print("--requeue-only: nothing submitted.")
        return 0
    job_creds = a.google_credentials if (a.google_credentials or "").startswith("s3://") else None
    plan = run_submissions(plan, cache, batch, bucket, a.out, a.max_running, a.delay, a.limit,
                           job_creds, wait_at_end=not a.no_wait)
    done = plan["action"].value_counts()
    print(f"\nsubmitted {int(done.get('submitted', 0)):,}, failed to submit {int(done.get('submit_failed', 0)):,}")
    js = plan.loc[plan["action"] == "submitted", "job_status"].value_counts()
    if len(js):
        print("job results: " + ", ".join(f"{k} {v}" for k, v in js.items()))
    print(f"Progress: {a.out}. Rerun (dry run) to confirm every missing sample is now in_queue.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
