"""Build Samplesheet page: pick BaseSpace read sets and produce a pipeline manifest."""
from __future__ import annotations

import pandas as pd
import streamlit as st

import shared.ui
from dashboard.samplesheet import core

TABLE_COLS = ["select", "id", "run", "sequenced", "project", "description", "analyzed_in", "launched",
              "exclusion", "exclusion_until", "fastq_1", "fastq_2"]


@st.cache_data(ttl=120, show_spinner="Loading BaseSpace read sets...")
def load(bucket: str, workflow: str) -> dict:
    return core.load_tables(bucket, workflow)


def _filters(df: pd.DataFrame) -> pd.DataFrame:
    c1, c2, c3 = st.columns([2, 2, 3])
    runs = c1.multiselect("BaseSpace run", sorted(df["run"].dropna().unique()), key="ssb_runs")
    projects = c2.multiselect("Project", sorted(df["project"].dropna().unique()), key="ssb_projects")
    text = c3.text_input("Search sample IDs", key="ssb_search", placeholder="e.g. 2026JQ-001")
    if runs:
        df = df[df["run"].isin(runs)]
    if projects:
        df = df[df["project"].isin(projects)]
    if text:
        df = df[df["id"].str.contains(text, case=False, regex=False)]
    return df


def _selectable(df: pd.DataFrame, key: str) -> pd.DataFrame:
    """Editable table with a select column; returns the selected rows."""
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
            "sequenced": st.column_config.DatetimeColumn("Sequenced", format="YYYY-MM-DD"),
            "analyzed_in": st.column_config.TextColumn("Already analyzed in"),
            "launched": st.column_config.NumberColumn("Samplesheets", help="Samplesheets built with these reads"),
            "exclusion": st.column_config.TextColumn("Exclusion reason"),
            "exclusion_until": st.column_config.DatetimeColumn("Excluded until", format="YYYY-MM-DD"),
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
    chosen = edited[edited["select"]]
    return df.loc[chosen.index]


def _build_samplesheet(selected: pd.DataFrame, workflow: str, key: str) -> None:
    bucket, user = st.session_state.res_bucket, st.session_state.user
    prod = st.session_state.get("prod_bucket", "")
    with st.container(border=True):
        st.markdown(f"**Build a {workflow} samplesheet** · {len(selected)} sample(s) selected")
        launch_id = st.session_state.setdefault(f"{key}_launch_id", core.new_launch_id(workflow))
        default_uri = f"s3://{prod}/samplesheets/{workflow}/{launch_id}.csv" if prod else ""
        uri = st.text_input("Save to (S3 URI, optional)", value=default_uri, key=f"{key}_uri",
                            help="Leave blank to only download it.")
        note = st.text_input("Note (optional)", key=f"{key}_note", placeholder="e.g. weekly ARLN batch")
        if st.button("Create samplesheet", type="primary", key=f"{key}_create", disabled=selected.empty):
            try:
                text = core.manifest_csv(selected)
                if uri:
                    core.save_text(uri, text)
                core.write_launches(bucket, core.launch_rows(selected, workflow, user, launch_id,
                                                             samplesheet=uri or None, note=note))
            except core.SamplesheetError as e:
                st.error(str(e))
                return
            except Exception as e:
                shared.ui.push_message(f"Couldn't create the samplesheet: {e}")
                return
            st.session_state[f"{key}_result"] = {"text": text, "launch_id": launch_id, "uri": uri, "n": len(selected)}
            st.session_state.pop(f"{key}_launch_id", None)
            load.clear()
            st.rerun()

    res = st.session_state.get(f"{key}_result")
    if res:
        where = f" and saved to `{res['uri']}`" if res["uri"] else ""
        st.success(f"Samplesheet {res['launch_id']} created with {res['n']} sample(s){where}. "
                   "These samples now show as launched.")
        st.download_button("Download samplesheet", res["text"], file_name=f"{res['launch_id']}.csv",
                           mime="text/csv", key=f"{key}_dl")


def _exclude(selected: pd.DataFrame, workflow: str, key: str) -> None:
    with st.expander(f"Exclude selected ({len(selected)})"):
        reason = st.text_input("Reason (required)", key=f"{key}_reason")
        scope_run = st.radio("Runs", ["This run only", "Every run of this sample"], horizontal=True, key=f"{key}_srun")
        scope_wf = st.radio("Workflows", [f"{workflow} only", "Every workflow"], horizontal=True, key=f"{key}_swf")
        indefinite = st.checkbox("Until lifted", value=True, key=f"{key}_indef")
        until = None
        if not indefinite:
            d = st.date_input("Excluded until", key=f"{key}_until",
                              min_value=pd.Timestamp.now().date() + pd.Timedelta(days=1))
            until = pd.Timestamp(d, tz="UTC")
        if st.button("Exclude", key=f"{key}_excl", disabled=selected.empty):
            try:
                rows = core.exclusion_rows(selected, reason, st.session_state.user,
                                           this_run_only=scope_run == "This run only",
                                           workflow=workflow if scope_wf.endswith("only") else "", until=until)
                core.write_exclusions(st.session_state.res_bucket, rows)
            except ValueError as e:
                st.error(str(e))
                return
            except Exception as e:
                shared.ui.push_message(f"Couldn't save the exclusion: {e}")
                return
            load.clear()
            st.rerun()


def main() -> None:
    bucket = st.session_state.get("res_bucket")
    if not bucket:
        return
    workflows = core.pipeline_workflows()
    c1, c2 = st.columns([2, 3], vertical_alignment="bottom")
    workflow = c1.selectbox("Workflow to run", [""] + workflows, key="ssb_workflow")
    match_by_id = c2.toggle("Treat samples with earlier results for the same sample ID as already run",
                            value=True, key="ssb_match_by_id",
                            help="Older results that copied their reads (before BaseSpace sync) can only be matched by ID.")
    if not workflow:
        st.caption("Choose the workflow you're building a samplesheet for.")
        return
    if st.button("Refresh", key="ssb_refresh"):
        load.clear()

    t = load(bucket, workflow)
    sets = core.read_sets(t["meta"], t["samplesheet"])
    if sets.empty:
        st.info("No BaseSpace read sets in the results bucket yet. They appear here after bs2res syncs a run.")
        return
    status = core.build_status(sets, t["meta"], t["launches"], t["exclusions"], workflow, match_by_id=match_by_id)
    status = _filters(status)

    ready = status[status["status"] == "ready"]
    done = status[status["status"].isin(["analyzed", "launched"])]
    excluded = status[status["status"] == "excluded"]
    tab_ready, tab_done, tab_excl = st.tabs([f"Ready to run ({len(ready)})", f"Already run ({len(done)})",
                                             f"Excluded ({len(excluded)})"])

    with tab_ready:
        sel = _selectable(ready, "ssb_ready")
        _build_samplesheet(sel, workflow, "ssb_ready")
        _exclude(sel, workflow, "ssb_ready")

    with tab_done:
        st.caption("Samples analyzed by this workflow, or in a samplesheet that hasn't produced results yet. "
                   "Select them to run again.")
        sel = _selectable(done, "ssb_done")
        _build_samplesheet(sel, workflow, "ssb_done")
        _exclude(sel, workflow, "ssb_done")

    with tab_excl:
        sel = _selectable(excluded, "ssb_excl")
        hits = core.matching_exclusions(sel, t["exclusions"], workflow)
        if not hits.empty:
            st.dataframe(hits[["id_alt", "run", "workflow", "reason", "until", "excluded_by", "excluded_at"]],
                         hide_index=True, width="stretch")
        if st.button("Lift selected exclusions", key="ssb_lift", disabled=hits.empty):
            try:
                core.write_exclusions(bucket, core.lift_rows(hits, st.session_state.user))
            except Exception as e:
                shared.ui.push_message(f"Couldn't lift the exclusion: {e}")
                return
            load.clear()
            st.rerun()
