#!/usr/bin/env python3
"""
Find GBA runs missing from the results table, look them up in the Terra cache,
and re-submit their Terra copy jobs one at a time.

Steps
  1. Coverage: GBA rows with status `unmatched` (and `other_run`, i.e. the
     sample exists but only under another run) are grouped by GBA run. The
     report comes from gba_coverage.py: pass --coverage <csv>, or leave
     it out to run the same check now against the same GBA file.
  2. Metadata: a run that already has files in tables/metadata is not
     re-submitted. Uninspected files mean it is waiting in the inspect queue
     (`awaiting_inspection`). All files inspected means the transfer happened and
     re-copying won't add the sample (`already_transferred`). --force-run overrides.
  3. Terra cache (tables/cache/terra): the run is matched to `entity_type`
     (how the Terra copy job names runs), case-insensitively. The newest
     submission per run is used (optionally only workflows matching
     --workflow-regex; basespace workflows are always excluded, as in the gather job).
     No cache row means `not_in_cache`: the gather job never saw a finished,
     successful submission for that entity. Check Terra by hand.
  4. Runs whose copy job is already queued or running are skipped (`in_flight`).

Dry run by default: prints the plan and writes it to --out. With --apply, jobs
are submitted to the same Batch queue and job definition the gather job uses,
with the same environment, so each copy writes the metadata table, updates the
cache status and sends the usual transfer email.

Pacing (--apply)
  Before each submission the script waits until fewer than --max-running copy
  jobs are queued or running on the job queue (the gather job's own included),
  then waits --delay minutes more. The defaults (1 job, 5 minutes) mean one copy
  at a time with a 5-minute gap after each finishes. --limit caps the number of
  runs per invocation. The plan CSV is rewritten after every submission, so an
  interrupted run loses nothing; rerunning re-derives the list, and runs that
  finished copying show up as `awaiting_inspection`.

Usage (repo root; AWS credentials for the results bucket and batch:SubmitJob/ListJobs/DescribeJobs):
  PYTHONPATH=src python helpers/retrigger_terra.py --bucket <res-bucket>                       # dry run
  PYTHONPATH=src python helpers/retrigger_terra.py --bucket <res-bucket> \\
      --job-queue <terra-copy-queue> --job-definition <terra-copy-jobdef> --apply
  PYTHONPATH=src python helpers/retrigger_terra.py --bucket <res-bucket> --coverage gba_coverage.csv \\
      --workflow-regex 'theiaprok' --limit 10 --delay 10 --apply

The job queue and definition are the gather job's JOB_QUEUE / JOB_DEFINITION
(env vars of the same names are used when the options are left out). Google
credentials come from the job definition's GOOGLE_CLOUD_CREDENTIALS default;
pass --google-credentials s3://... to override.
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


def log(msg: str) -> None:
    print(f"[{datetime.now():%H:%M:%S}] {msg}", flush=True)


def key(v) -> str:
    return cov.clean(v).upper()


def batch_job_name(project, workspace, submission_id) -> str:
    """Same name the gather job uses, so each side sees the other's jobs."""
    return f"{project[:10]}_{workspace[:10]}_{submission_id[:8]}"


# ---------- inputs ----------
def coverage_report(a, base: str) -> pd.DataFrame:
    if a.coverage:
        rep = cov.read_gba(a.coverage)
    else:
        log("running the GBA coverage check")
        out = a.out.replace(".csv", "") + "_coverage.csv"
        cov.main(["--bucket", a.bucket, "--workflow-alt", a.workflow_alt, "--out", out]
                 + (["--gba", a.gba] if a.gba else []))
        rep = pd.read_csv(out, dtype=str, keep_default_na=False)
    if "gba_run" not in rep.columns:
        raise SystemExit("The coverage report has no gba_run column: the GBA file needs a run column "
                         "(gba_coverage.py --run-col, or run=<name> in the assembly/fastq paths).")
    return rep


def metadata_runs(base: str) -> pd.DataFrame:
    """One row per run: files and uninspected files in tables/metadata."""
    from deltalake import DeltaTable
    df = DeltaTable(f"{base}/{FILES_PREFIX}").to_pandas(columns=["run", "inspected"])
    df["run_key"] = df["run"].map(key)
    df["uninspected"] = ~df["inspected"].fillna(False).astype(bool)
    return df.groupby("run_key").agg(files=("run", "size"), uninspected=("uninspected", "sum")).reset_index()


def terra_cache(base: str) -> pd.DataFrame:
    from deltalake import DeltaTable
    return DeltaTable(f"{base}/{CACHE_PREFIX}").to_pandas().astype(str)


# ---------- plan ----------
def plan_runs(report: pd.DataFrame, meta: pd.DataFrame, cache: pd.DataFrame, in_flight: set | None,
              statuses=("unmatched", "other_run"), workflow_regex: str | None = None,
              force_runs=()) -> pd.DataFrame:
    rep = report[report["status"].isin(statuses) & report["gba_run"].map(cov.clean).ne("")].copy()
    rep["run_key"] = rep["gba_run"].map(key)
    id_col = next((c for c in rep.columns if c.startswith("gba_") and c != "gba_run"), None)
    runs = (rep.groupby("run_key")
               .agg(run=("gba_run", "first"), samples=("status", "size"),
                    unmatched=("status", lambda s: int((s == "unmatched").sum())),
                    sample_ids=(id_col, lambda s: "; ".join(map(str, list(s)[:5]))) if id_col
                    else ("status", lambda s: ""))
               .reset_index())

    meta = meta.set_index("run_key") if len(meta) else pd.DataFrame(columns=["files", "uninspected"])
    cache = cache.copy()
    cache["run_key"] = cache["entity_type"].map(key)
    excl = re.compile("|".join(EXCLUDE_WORKFLOW_PATTERNS), re.I)
    cache = cache[~cache["workflow_name"].str.contains(excl)]
    if workflow_regex:
        cache = cache[cache["workflow_name"].str.contains(workflow_regex, flags=re.I, regex=True)]
    cache["_t"] = pd.to_numeric(cache["submission_time"], errors="coerce")
    newest = cache.sort_values("_t").groupby("run_key").tail(1).set_index("run_key")
    n_subs = cache.groupby("run_key")["submission_id"].nunique()
    force = {key(r) for r in force_runs}

    out = []
    for r in runs.itertuples(index=False):
        rec = {"run": r.run, "gba_samples": r.samples, "gba_unmatched": r.unmatched, "sample_ids": r.sample_ids,
               "metadata_files": 0, "metadata_uninspected": 0, "project": "", "workspace": "",
               "workflow_name": "", "submission_id": "", "submission_time": "", "cache_status": "",
               "cache_submissions": 0, "action": "", "job_name": "", "job_id": "", "job_status": ""}
        if r.run_key in meta.index:
            rec["metadata_files"] = int(meta.loc[r.run_key, "files"])
            rec["metadata_uninspected"] = int(meta.loc[r.run_key, "uninspected"])
        if r.run_key in newest.index:
            c = newest.loc[r.run_key]
            rec.update(project=c["project"], workspace=c["workspace"], workflow_name=c["workflow_name"],
                       submission_id=c["submission_id"], submission_time=c["submission_time"],
                       cache_status=c["transfer_status"], cache_submissions=int(n_subs[r.run_key]),
                       job_name=batch_job_name(c["project"], c["workspace"], c["submission_id"]))

        if rec["metadata_files"] and r.run_key not in force:
            rec["action"] = "awaiting_inspection" if rec["metadata_uninspected"] else "already_transferred"
        elif not rec["submission_id"]:
            rec["action"] = "not_in_cache"
        elif in_flight and rec["job_name"] in in_flight:
            rec["action"] = "in_flight"
        else:
            rec["action"] = "submit"
        out.append(rec)
    return pd.DataFrame(out, columns=list(rec) if out else None)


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
    ap.add_argument("--workflow-alt", default="phoenix", help="results compared in the check (default phoenix)")
    ap.add_argument("--statuses", nargs="+", default=["unmatched", "other_run"],
                    help="coverage statuses that make a run a candidate (default: unmatched other_run)")
    ap.add_argument("--workflow-regex", help="only Terra workflows whose name matches (case-insensitive)")
    ap.add_argument("--force-run", nargs="+", default=[], help="submit these runs even if they have metadata rows")
    ap.add_argument("--job-queue", default=os.environ.get("JOB_QUEUE"))
    ap.add_argument("--job-definition", default=os.environ.get("JOB_DEFINITION"))
    ap.add_argument("--google-credentials", help="override GOOGLE_CLOUD_CREDENTIALS (s3:// URI)")
    ap.add_argument("--max-running", type=int, default=1, help="copy jobs allowed on the queue at once (default 1)")
    ap.add_argument("--delay", type=float, default=5.0, help="minutes to wait between submissions (default 5)")
    ap.add_argument("--limit", type=int, help="submit at most this many runs")
    ap.add_argument("--no-wait", action="store_true", help="don't wait for the last jobs to finish")
    ap.add_argument("--out", default="terra_retrigger.csv", help="plan / progress CSV (default ./terra_retrigger.csv)")
    ap.add_argument("--apply", action="store_true", help="submit the jobs (default: dry run)")
    a = ap.parse_args(argv)

    base = cov.base_uri(a.bucket)
    bucket = base[5:] if base.startswith("s3://") else a.bucket
    report = coverage_report(a, base)
    meta, cache = metadata_runs(base), terra_cache(base)

    batch = None
    if a.job_queue:
        batch = Batch(a.job_queue, a.job_definition)
    elif a.apply:
        raise SystemExit("--apply needs --job-queue and --job-definition (or JOB_QUEUE / JOB_DEFINITION).")
    if a.apply and not a.job_definition:
        raise SystemExit("--apply needs --job-definition (or JOB_DEFINITION).")
    in_flight = batch.in_flight() if batch else None

    plan = plan_runs(report, meta, cache, in_flight, a.statuses, a.workflow_regex, a.force_run)
    plan.to_csv(a.out, index=False)
    if plan.empty:
        print("No GBA runs to look at: every candidate sample has no run, or nothing is unmatched.")
        return 0

    counts = plan["action"].value_counts()
    print(f"\nGBA runs with missing samples: {len(plan):,}")
    for k in ("submit", "in_flight", "awaiting_inspection", "already_transferred", "not_in_cache"):
        print(f"  {k:<21}{int(counts.get(k, 0)):>6,}")
    show = plan[plan["action"] == "submit"]
    if len(show):
        print("\nTo submit:")
        print(show[["run", "gba_samples", "workflow_name", "submission_id", "cache_status"]]
              .head(30).to_string(index=False))
    miss = plan[plan["action"] == "not_in_cache"]
    if len(miss):
        print(f"\nNot in the Terra cache (first {min(20, len(miss))}): " + ", ".join(miss["run"].head(20)))

    if not a.apply:
        print(f"\nDry run. Plan: {a.out}. Add --apply (with --job-queue/--job-definition) to submit.")
        return 0

    plan = run_submissions(plan, cache, batch, bucket, a.out, a.max_running, a.delay, a.limit,
                           a.google_credentials, wait_at_end=not a.no_wait)
    done = plan["action"].value_counts()
    print(f"\nsubmitted {int(done.get('submitted', 0)):,}, failed to submit {int(done.get('submit_failed', 0)):,}")
    if "job_status" in plan:
        js = plan.loc[plan["action"] == "submitted", "job_status"].value_counts()
        if len(js):
            print("job results: " + ", ".join(f"{k} {v}" for k, v in js.items()))
    print(f"Progress: {a.out}. Rerun the coverage check once the new files have been inspected.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
