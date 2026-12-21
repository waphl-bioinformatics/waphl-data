"""
BaseSpace -> results bucket: find runs to transfer and submit copy jobs.

Runs on a schedule (EventBridge). For each configured BaseSpace environment:
1. List runs created in the last bs2res.lookback_days (a setting) with a finished status.
2. Find each run's newest FASTQ generation (app session) and fingerprint it:
   generation + dataset IDs + sample sheet checksum.
3. Compare with the BaseSpace cache table (tables/cache/basespace/). A
   fingerprint not seen before -- a new run, or a requeue of an old one -- is
   queued; at most bs2res.max_new_runs copy jobs are submitted per invocation and the
   rest wait in the cache as 'queue' for the next one.

A manual event re-syncs specific runs, ignoring the cache:
    {"runs": [{"env": "main", "run_id": "123456"}], "force": true}
"""
from __future__ import annotations

import hashlib
import os
import re
import time
from typing import Any, Dict, List, Optional

import boto3
import pandas as pd

from bs2res import basespace as bs
from shared import config, data_processing, io_ops
from shared.aws_ops import log_print

# Wiring (DEST_BUCKET, JOB_QUEUE, JOB_DEFINITION) comes from config.env();
# lookback and the per-invocation job limit are settings (bs2res.*).

CACHE_PREFIX = io_ops.BASESPACE_CACHE_PREFIX
CACHE_KEYS = data_processing.BASESPACE_CACHE_TABLE_KEYS
CACHE_MERGE_KEYS = data_processing.BASESPACE_CACHE_TABLE_MERGE_KEYS
CACHE_PARTITIONS = data_processing.BASESPACE_CACHE_TABLE_PARTITIONS

TERMINAL = {"complete", "partial"}
IN_FLIGHT_STATUSES = ("SUBMITTED", "PENDING", "RUNNABLE", "STARTING", "RUNNING")

_BATCH = None


def batch():
    global _BATCH
    if _BATCH is None:
        _BATCH = boto3.client("batch")
    return _BATCH


def cache_uri() -> str:
    return f"s3://{config.env('DEST_BUCKET', required=True)}/{CACHE_PREFIX}"


def job_name(env: str, run_id: str, fp: str) -> str:
    return re.sub(r"[^A-Za-z0-9_-]", "-", f"bs2res_{env[:16]}_{run_id}_{fp[:8]}")[:128]


# ---------------------------------------------------------------------------
# Cache
# ---------------------------------------------------------------------------
def read_cache(env: str) -> pd.DataFrame:
    try:
        df = io_ops.read_delta_as_pandas(cache_uri(), filters=[("env", "=", env)])
    except Exception as e:
        log_print(f"No BaseSpace cache yet for {env} ({e})")
        return pd.DataFrame(columns=CACHE_KEYS)
    return df.astype(str)


def write_cache(rows: List[Dict[str, Any]]) -> None:
    if not rows:
        return
    df = pd.DataFrame(rows)[CACHE_KEYS].astype(str)
    io_ops.write_delta(df=df, uri=cache_uri(), key_cols=CACHE_MERGE_KEYS, partition_by=CACHE_PARTITIONS)
    log_print(f"Cache: wrote {len(df)} row(s) to {cache_uri()}")


# ---------------------------------------------------------------------------
# Batch
# ---------------------------------------------------------------------------
def in_flight_job_names() -> Optional[set]:
    names = set()
    try:
        pag = batch().get_paginator("list_jobs")
        for status in IN_FLIGHT_STATUSES:
            for page in pag.paginate(jobQueue=config.env("JOB_QUEUE", required=True), jobStatus=status):
                names.update(j["jobName"] for j in page.get("jobSummaryList", []))
    except Exception as e:
        log_print(f"WARNING: could not list in-flight Batch jobs: {e}")
        return None
    return names


def submit_job(entry: Dict[str, Any]) -> bool:
    env_vars = {
        "BS_ENV": entry["env"],
        "BS_RUN_ID": entry["run_id"],
        "BS_RUN_NAME": entry["run"],
        "BS_GENERATION": entry["generation"],
        "BS_GENERATION_TIME": entry["generation_time"],
        "BS_FINGERPRINT": entry["fingerprint"],
        "DEST_BUCKET": config.env("DEST_BUCKET", required=True),
    }
    try:
        batch().submit_job(
            jobName=job_name(entry["env"], entry["run_id"], entry["fingerprint"]),
            jobQueue=config.env("JOB_QUEUE", required=True),
            jobDefinition=config.env("JOB_DEFINITION", required=True),
            containerOverrides={"environment": [{"name": k, "value": str(v)} for k, v in env_vars.items()]},
        )
        log_print(f"Submitted copy job: {entry['env']} run {entry['run']} ({entry['run_id']}) gen {entry['generation']}")
        return True
    except Exception as e:
        log_print(f"ERROR: could not submit job for {entry['env']}/{entry['run_id']}: {e}")
        return False


# ---------------------------------------------------------------------------
# Discovery
# ---------------------------------------------------------------------------
def describe_run(client: bs.BaseSpace, run: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """Cache entry for a run's newest finished FASTQ generation, or None."""
    run_id = str(run.get("Id"))
    datasets = client.fastq_datasets(run_id)
    gen = bs.latest_generation(datasets)
    if not gen:
        log_print(f"  {bs.run_name(run)} ({run_id}): no FASTQ datasets yet")
        return None
    if not gen["complete"]:
        log_print(f"  {bs.run_name(run)} ({run_id}): FASTQ generation {gen['generation']} still running")
        return None
    md5 = ""
    try:
        sheet = bs.pick_samplesheet(client.run_files(run_id))
        if sheet:
            md5 = hashlib.md5(client.read_bytes(sheet)).hexdigest()
    except Exception as e:
        log_print(f"  {run_id}: could not read the sample sheet ({e}); fingerprint uses datasets only")
    return {
        "env": client.name,
        "run_id": run_id,
        "run": bs.run_name(run),
        "generation": gen["generation"],
        "fingerprint": bs.fingerprint(gen["generation"], [d.get("Id") for d in gen["datasets"]], md5),
        "generation_time": str(gen["time"]),
    }


def plan(candidates: List[Dict[str, Any]], cache: pd.DataFrame, in_flight: Optional[set],
         force: bool = False, max_new: Optional[int] = None):
    """Decide what to submit. Returns (to_submit, cache_rows)."""
    if max_new is None:
        max_new = config.settings().bs2res.max_new_runs
    status_by_fp = dict(zip(cache.get("fingerprint", []), cache.get("transfer_status", [])))
    to_submit, rows = [], []
    for c in candidates:
        prev = status_by_fp.get(c["fingerprint"], "")
        if prev in TERMINAL and not force:
            continue
        if in_flight and job_name(c["env"], c["run_id"], c["fingerprint"]) in in_flight:
            log_print(f"  {c['run']}: copy job still running; not resubmitting")
            continue
        status = "pending" if (force or len(to_submit) < max_new) else "queue"
        if status == "pending":
            to_submit.append(c)
        rows.append({**c, "transfer_status": status})
        # Older, unfinished generations of the same run are superseded.
        if not cache.empty:
            old = cache[(cache["run_id"] == c["run_id"]) & (cache["fingerprint"] != c["fingerprint"])
                        & ~cache["transfer_status"].isin(list(TERMINAL) + ["skipped"])]
            for _, r in old.iterrows():
                rows.append({**{k: r[k] for k in CACHE_KEYS}, "transfer_status": "skipped"})
    return to_submit, rows


def process_environment(env: Dict[str, str], only_runs: Optional[List[str]] = None, force: bool = False,
                        in_flight: Optional[set] = None) -> int:
    client = bs.BaseSpace(env)
    log_print(f"BaseSpace environment: {env['name']} ({env['api_server']})")
    if only_runs:
        runs = [client.get_run(r) for r in only_runs]
    else:
        since = int(time.time()) - config.settings().bs2res.lookback_days * 86400
        runs = client.list_runs(since=since)
    log_print(f"  {len(runs)} run(s) to check")

    candidates = []
    for run in runs:
        try:
            c = describe_run(client, run)
        except Exception as e:
            log_print(f"  ERROR checking run {run.get('Id')}: {e}")
            continue
        if c:
            candidates.append(c)

    cache = read_cache(env["name"])
    to_submit, rows = plan(candidates, cache, in_flight, force=force)
    write_cache(rows)
    submitted = sum(submit_job(c) for c in to_submit)
    log_print(f"  {submitted} copy job(s) submitted, {sum(r['transfer_status'] == 'queue' for r in rows)} queued")
    return submitted


def handler(event, context):
    envs = bs.load_environments()
    event = event if isinstance(event, dict) else {}
    requested = event.get("runs") or []
    force = bool(event.get("force"))
    in_flight = in_flight_job_names()

    total = 0
    for env in envs:
        only = [str(r["run_id"]) for r in requested if r.get("env") == env["name"]] if requested else None
        if requested and not only:
            continue
        try:
            total += process_environment(env, only_runs=only, force=force, in_flight=in_flight)
        except Exception as e:
            log_print(f"ERROR processing BaseSpace environment {env['name']}: {e}")
    return {"submitted": total}


if __name__ == "__main__":
    handler(None, None)
