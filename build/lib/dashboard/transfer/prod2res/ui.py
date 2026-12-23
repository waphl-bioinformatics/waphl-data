import os
import uuid
from pathlib import Path

import boto3
import streamlit as st

from dashboard import utils
from dashboard.transfer.prod2res import core
from shared import config, io_ops

# === CONFIG ===
WORKFLOW_PREFIX = utils.env("WORKFLOW_PREFIX", "workflow")
RUN_PREFIX      = utils.env("RUN_PREFIX", "runs")

S3 = boto3.session.Session().client("s3")

# === MAIN ===
def main():
    prod_bucket = st.session_state.get("prod_bucket")
    res_bucket  = st.session_state.get("res_bucket")
    user        = st.session_state.get("user")
    queue_url   = st.session_state.get("p2r_queue_url")

    workflow = run = trigger_key = None

    if prod_bucket:
        workflows = io_ops.list_prefix_dirs(prod_bucket, WORKFLOW_PREFIX)
        workflow = st.selectbox("Select a workflow", [""] + workflows)

    if workflow:
        st.session_state.p2r_workflow = workflow

        runs_dir = Path(WORKFLOW_PREFIX, workflow, RUN_PREFIX)
        st.session_state.p2r_runs_dir = runs_dir
        runs = io_ops.list_prefix_dirs(prod_bucket, runs_dir)
        run = st.selectbox("Select a run", [""] + runs)

    if run:
        st.session_state.p2r_run = run
        core.get_trigger_key()
        trigger_key = st.session_state.trigger_key

    if not trigger_key:
        return

    if not user:
        st.error("User not defined!")
        st.stop()

    session_id = f"{user}-{uuid.uuid4().hex}"
    st.session_state.p2r_session_id = session_id

    event = {
        "id": session_id,
        "detail": {
            "bucket": {"name": prod_bucket},
            "object": {"key": trigger_key},
        },
    }

    st.markdown(f"Ready to transfer **{workflow} / {run}** from `{prod_bucket}` to `{res_bucket}`.")
    with st.expander("Event details"):
        st.json(event)

    if not st.button("Transfer Data", type="primary"):
        return

    with st.spinner(f"Gathering files for {run}..."):
        try:
            # Values for this user's call only: never change os.environ here.
            with config.override_env(SOURCE_BUCKET=prod_bucket, DEST_BUCKET=res_bucket, QUEUE_URL=queue_url):
                out = core.run_handler(event)
        except (Exception, SystemExit) as e:
            st.error(f"Data transfer failed: {e}")
            st.stop()

    s = out["summary"]
    if s.get("files_recorded") is not None:
        copies = s.get("copies_queued")
        st.success(
            f"{run}: {s['files_recorded']:,} files recorded; "
            + ("all of them were already in the results bucket." if s.get("already_present")
               else f"{copies:,} queued for copying (this runs in the background)." if copies is not None
               else "copy status unknown, see the log.")
        )
    else:
        st.warning("The transfer finished, but its log didn't report what was recorded. Check the log below.")
    with st.expander("Full log"):
        st.code(out["stdout"] or "(empty)")
        if out["stderr"]:
            st.warning(out["stderr"])