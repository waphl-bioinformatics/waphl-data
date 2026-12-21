"""Run Queue page: BaseSpace read sets waiting to be run, and launching them on Seqera."""
from __future__ import annotations

import boto3
import pandas as pd
import streamlit as st

import shared.ui
from dashboard.samplesheet import core
from shared import config, seqera

TABLE_COLS = ["select", "id", "run", "sequenced", "project", "workflows_run", "last_launch", "last_change",
              "description", "fastq_1", "fastq_2"]


@st.cache_data(ttl=120, show_spinner="Loading the run queue...")
def load(bucket: str) -> dict:
    return core.load_tables(bucket)


def _filters(df: pd.DataFrame) -> pd.DataFrame:
    c1, c2, c3 = st.columns([2, 2, 3])
    runs = c1.multiselect("BaseSpace run", sorted(df["run"].dropna().unique()), key="rq_runs")
    projects = c2.multiselect("Project", sorted(df["project"].dropna().unique()), key="rq_projects")
    text = c3.text_input("Search sample IDs", key="rq_search", placeholder="e.g. 2026JQ-001")
    if runs:
        df = df[df["run"].isin(runs)]
    if projects:
        df = df[df["project"].isin(projects)]
    if text:
        df = df[df["id"].str.contains(text, case=False, regex=False)]
    return df


def _selectable(df: pd.DataFrame, key: str) -> pd.DataFrame:
    """Table with a select column; returns the selected rows."""
    if df.empty:
        st.caption("Nothing here.")
        return df
    show = df.copy()
    show.insert(0, "select", bool(st.session_state.get(f"{key}_all", False)))
    cols = [c for c in TABLE_COLS if c in show.columns]
    edited = st.data_editor(
        show[cols], key=f"{key}_editor", hide_index=True, width="stretch",
        disabled=[c for c in cols if c != "select"],
        column_config={
            "select": st.column_config.CheckboxColumn("Select", default=False),
            "id": st.column_config.TextColumn("Sample"),
            "run": st.column_config.TextColumn("BaseSpace run"),
            "sequenced": st.column_config.DatetimeColumn("Sequenced", format="YYYY-MM-DD"),
            "workflows_run": st.column_config.TextColumn(
                "Workflows already run on this sample",
                help="workflow_alt values recorded for this sample ID in the metadata and results tables"),
            "last_launch": st.column_config.TextColumn("Last launched", help="Workflow and production run"),
            "last_change": st.column_config.TextColumn("Queue history", help="Last time it was added or removed"),
            "fastq_1": st.column_config.TextColumn("fastq_1", width="small"),
            "fastq_2": st.column_config.TextColumn("fastq_2", width="small"),
        },
    )
    c1, c2, _ = st.columns([1, 1, 4])
    if c1.button("Select all shown", key=f"{key}_selall"):
        st.session_state[f"{key}_all"] = True
        st.session_state.pop(f"{key}_editor", None)
        st.rerun()
    if c2.button("Clear selection", key=f"{key}_clear"):
        st.session_state[f"{key}_all"] = False
        st.session_state.pop(f"{key}_editor", None)
        st.rerun()
    return df.loc[edited[edited["select"]].index]


def _seqera_status():
    """(client or None, reason it's unavailable)."""
    try:
        return seqera.Seqera.from_config(), ""
    except Exception as e:
        return None, str(e)


def _launch_panel(selected: pd.DataFrame) -> None:
    prod, res, user = st.session_state.get("prod_bucket", ""), st.session_state.res_bucket, st.session_state.user
    workflows = seqera.launchable_workflows()
    with st.container(border=True):
        st.markdown(f"**Launch** · {len(selected)} sample(s) selected")
        if not workflows:
            st.info("No workflows can be launched yet: add configs/<workflow>/launch.json (see configs/README.md).")
            return
        c1, c2 = st.columns(2)
        workflow = c1.selectbox("Workflow", workflows, key="rq_workflow")
        run_key = f"rq_run_name_{workflow}"
        run_name = c2.text_input("Production run name", value=st.session_state.get(run_key) or core.default_run_name(workflow),
                                 key=run_key)
        st.caption(f"Manifest and results: `s3://{prod}/workflow/{workflow}/runs/{run_name}/`")
        note = st.text_input("Note (optional)", key="rq_note", placeholder="e.g. weekly ARLN batch")
        client, why = _seqera_status()
        if client is None:
            st.caption(f"Seqera launch unavailable: {why}")
        b1, b2, _ = st.columns([1, 1, 2])
        go = b1.button("Launch on Seqera", type="primary", key="rq_launch", disabled=selected.empty or client is None)
        only = b2.button("Write manifest only", key="rq_manifest", disabled=selected.empty,
                         help="Write manifest.csv to the run folder without starting the pipeline")
        if not (go or only):
            return
        if not prod:
            st.error("The production bucket isn't set.")
            return
        try:
            cfg = seqera.load_workflow_config(workflow) if go else None
            result = core.launch(selected, workflow=workflow, workflow_run=run_name, prod_bucket=prod,
                                 res_bucket=res, user=user, s3=boto3.client("s3"),
                                 seqera=client if go else None, cfg=cfg, note=note)
        except (core.SamplesheetError, seqera.SeqeraError, config.ConfigError) as e:
            st.error(str(e))
            return
        except Exception as e:
            shared.ui.push_message(f"Couldn't launch: {e}")
            return
        st.session_state["rq_result"] = {**result, "workflow": workflow, "run": run_name, "n": len(selected)}
        st.session_state.pop(run_key, None)
        load.clear()
        st.rerun()


def _remove_panel(selected: pd.DataFrame) -> None:
    with st.expander(f"Remove selected from the queue ({len(selected)})"):
        reason = st.text_input("Reason (optional)", key="rq_remove_reason")
        if st.button("Remove from queue", key="rq_remove", disabled=selected.empty):
            core.write_queue(st.session_state.res_bucket,
                             core.queue_rows(selected, False, st.session_state.user, reason=reason))
            load.clear()
            st.rerun()


def _add_back_panel(selected: pd.DataFrame, all_sets: pd.DataFrame) -> None:
    with st.container(border=True):
        st.markdown("**Put back in the queue**")
        c1, c2 = st.columns([1, 2], vertical_alignment="bottom")
        if c1.button(f"Add selected ({len(selected)})", key="rq_add", disabled=selected.empty):
            core.write_queue(st.session_state.res_bucket,
                             core.queue_rows(selected, True, st.session_state.user, reason="put back"))
            load.clear()
            st.rerun()
        runs = c2.multiselect("Or whole BaseSpace runs", sorted(all_sets["run"].dropna().unique()), key="rq_add_runs")
        if st.button("Add every sample of these runs", key="rq_add_runs_btn", disabled=not runs):
            rows = core.runs_rows(all_sets, runs)
            core.write_queue(st.session_state.res_bucket,
                             core.queue_rows(rows, True, st.session_state.user, reason=f"run put back: {', '.join(runs)}"))
            load.clear()
            st.rerun()


def main() -> None:
    bucket = st.session_state.get("res_bucket")
    if not bucket:
        return
    if st.button("Refresh", key="rq_refresh"):
        load.clear()

    res = st.session_state.get("rq_result")
    if res:
        if res.get("seqera_workflow_id"):
            st.success(f"Launched {res['workflow']} run {res['run']} with {res['n']} sample(s) on Seqera "
                       f"(workflow {res['seqera_workflow_id']}). Results: `{res['outdir']}/`")
        else:
            st.success(f"Wrote the {res['workflow']} manifest for {res['n']} sample(s) to `{res['manifest']}`.")
        st.download_button("Download manifest.csv", res["manifest_text"], file_name="manifest.csv",
                           mime="text/csv", key="rq_dl")

    t = load(bucket)
    sets = core.read_sets(t["reads"], t["samplesheet"])
    if sets.empty:
        st.info("No BaseSpace read sets in the results bucket yet. They appear here after bs2res syncs a run.")
        return
    workflows = core.workflows_by_sample(t["meta_workflows"], t["results_workflows"])
    status = core.build_status(sets, t["queue"], workflows, t["launches"])
    shown = _filters(status)

    queued = shown[shown["queued"]]
    not_queued = shown[~shown["queued"]]
    tab_q, tab_n = st.tabs([f"In queue ({len(queued)})", f"Not in queue ({len(not_queued)})"])
    with tab_q:
        sel = _selectable(queued, "rq_q")
        _launch_panel(sel)
        _remove_panel(sel)
    with tab_n:
        st.caption("Launched, or taken out of the queue. Put samples or whole runs back to run them again.")
        sel = _selectable(not_queued, "rq_n")
        _add_back_panel(sel, status)
