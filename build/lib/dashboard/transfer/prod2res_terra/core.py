# core.py
import streamlit as st
import json
from pathlib import Path
import contextlib
import io
import os
import boto3

from dashboard import utils
from shared import config, io_ops

TERRA_CACHE_PREFIX = io_ops.TERRA_CACHE_PREFIX


def run_handler() -> None:
    res_bucket = st.session_state.get('res_bucket')
    job_queue  = st.session_state.get('p2rt_job_queue')
    job_definition  = st.session_state.get('p2rt_job_definition')

    if not res_bucket or not job_queue or not job_definition:
        return

    from prod2res_terra.gather import lambda_function

    stdout_buf = io.StringIO()
    stderr_buf = io.StringIO()

    # Values for this user's call only: never change os.environ in the dashboard.
    overrides = {
        "DEST_BUCKET": res_bucket,
        "JOB_QUEUE": job_queue,
        "JOB_DEFINITION": job_definition,
        "TERRA_PROJECT": st.session_state.get("terra_project"),
        "TERRA_WORKSPACES": st.session_state.get("terra_workspaces"),
        "GOOGLE_CREDENTIALS_SECRET": utils.default("google_secret", "GOOGLE_CREDENTIALS_SECRET"),
    }
    with config.override_env(**overrides), \
            contextlib.redirect_stdout(stdout_buf), contextlib.redirect_stderr(stderr_buf):
        lambda_function.handler(None, None)

    if stdout_buf.getvalue():
        with st.expander("Stdout"):
            st.code(stdout_buf.getvalue())
    if stderr_buf.getvalue():
        with st.expander("Stderr"):
            st.warning(stderr_buf.getvalue())


def search_terra(project: str, workspace: str):
    """Every submission in the workspace, straight from Terra, annotated with
    its cache status (see search.annotate). Raises on Terra/credential errors."""
    from dashboard.transfer.prod2res_terra import search
    secret = utils.default("google_secret", "GOOGLE_CREDENTIALS_SECRET")
    with config.override_env(GOOGLE_CREDENTIALS_SECRET=secret):
        config.use_google_credentials()
        subs, entity_types = search.fetch(project, workspace)
    try:
        patterns = config.settings().terra.exclude_workflow_patterns
    except Exception:
        patterns = []
    cache = st.session_state.get("p2rt_df_cache")
    return search.annotate(subs, entity_types, cache, patterns)


def gather_workspace_cache() -> None:
    """Load and combine all cache CSVs for a workspace from S3."""
    res_bucket      = st.session_state.get("res_bucket")
    terra_project   = st.session_state.get("terra_project")
    terra_workspace = st.session_state.get("p2rt_terra_workspace")

    if not all([res_bucket, terra_project, terra_workspace]):
        return

    uri     = f"s3://{res_bucket}/{TERRA_CACHE_PREFIX}"
    filters = [
        ("project",   "=", terra_project),
        ("workspace", "=", terra_workspace),
    ]

    try:
        df = io_ops.read_delta_as_pandas(uri=uri, filters=filters)
        if "transfer_status" in df.columns:
            cols = ["transfer_status"] + [c for c in df.columns if c != "transfer_status"]
            df   = df[cols]
        st.session_state.p2rt_df_cache = df
    except Exception as e:
        st.error(f"Issue loading cache: {e}")
        st.stop()


def submit_batch_job() -> bool:
    """Submit an AWS Batch job for a Terra submission."""
    keys = [
        "terra_project", "p2rt_terra_workspace", "p2rt_job_queue", "p2rt_job_definition",
        "res_bucket", "p2rt_workflow_name",
        "p2rt_submissionentity", "p2rt_submissiontime", "p2rt_submissionid",
    ]
    s = st.session_state
    missing = [k for k in keys if k not in s]
    if missing:
        st.error(f"The following data is missing: {', '.join(missing)}")
        return

    batch    = boto3.session.Session().client("batch")
    job_name = f"{s.terra_project[:10]}_{s.p2rt_terra_workspace[:10]}_{s.p2rt_submissionid[:8]}"

    try:
        batch.submit_job(
            jobName=job_name,
            jobQueue=s.p2rt_job_queue,
            jobDefinition=s.p2rt_job_definition,
            containerOverrides={
                "environment": [
                    {"name": "TERRA_PROJECT",          "value": s.terra_project},
                    {"name": "TERRA_WORKSPACE",         "value": s.p2rt_terra_workspace},
                    {"name": "TERRA_SUBMISSIONID",      "value": s.p2rt_submissionid},
                    {"name": "TERRA_WORKFLOW",          "value": s.p2rt_workflow_name},
                    {"name": "TERRA_SUBMISSIONENTITY",  "value": s.p2rt_submissionentity},
                    {"name": "TERRA_SUBMISSIONTIME",    "value": s.p2rt_submissiontime},
                    {"name": "DEST_BUCKET",             "value": s.res_bucket},
                ]
            },
        )
        st.success(f"Submitted batch job for submission {s.p2rt_submissionid}.")
        return
    except Exception as e:
        st.error(f"Failed to submit job for {s.p2rt_submissionid}: {e}")
        return