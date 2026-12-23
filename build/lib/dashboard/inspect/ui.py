import streamlit as st
import pandas as pd
import boto3
import uuid
import os
from datetime import datetime, timezone
import numpy as np
import time

from collections import defaultdict

from shared import io_ops, ui
from dashboard.inspect import existing, result_table, utils, review, excel_io

from shared.io_ops import FILES_PREFIX, RESULTS_PREFIX
from shared import data_processing, schemas
from shared.data_processing import (
    FILES_TABLE_MERGE_KEYS,
    FILES_TABLE_PARTITIONS,
    FILES_TABLE_DASHBOARD_UPDATE_COLS,
    RESULTS_TABLE_MERGE_KEYS,
    RESULTS_TABLE_PARTITIONS,
)

QUEUE_TYPE_COL = "type" # Column in the files/queue table identifying each file's type.

METADATA_COLUMNS = [f.name for f in schemas.METADATA_FIELDS]


def write_file_decisions(df, uri):
    """Write dashboard changes to existing metadata rows. Only the columns a
    review may change are updated; the session frames carry helper columns,
    so the write is limited to the table's own columns."""
    cols = [c for c in METADATA_COLUMNS if c in df.columns]
    io_ops.write_delta(
        df=df[cols],
        uri=uri,
        key_cols=FILES_TABLE_MERGE_KEYS,
        partition_by=FILES_TABLE_PARTITIONS,
        table="metadata",
        update_cols=FILES_TABLE_DASHBOARD_UPDATE_COLS,
    )


def resolve_duplicate_results(df):
    """Results rows must be unique on RESULTS_TABLE_MERGE_KEYS. VAPER rows whose
    assembly matched no summary reference have a blank `reference`; tell them
    apart by the assembly file's stem (the rebuild uses the same rule). Anything
    still repeated is reported and the submission stops, nothing written."""
    df = df.copy()
    df["reference"] = df["reference"].where(df["reference"].notna(), "").astype(str)
    dup = df.duplicated(RESULTS_TABLE_MERGE_KEYS, keep=False)
    fix = dup & (df["reference"] == "") & ("assembly" in df.columns)
    if fix.any():
        def stem(v):
            paths = schemas.parse_path_list(v) if isinstance(v, (list, tuple, np.ndarray)) or not schemas.is_missing(v) else None
            return data_processing.extract_stem(paths[0]) if isinstance(paths, list) and paths else ""
        df.loc[fix, "reference"] = df.loc[fix, "assembly"].map(stem)
    dup = df.duplicated(RESULTS_TABLE_MERGE_KEYS, keep=False)
    if dup.any():
        rows = df.loc[dup, RESULTS_TABLE_MERGE_KEYS].drop_duplicates().to_dict("records")
        ui.push_message(
            "Submission stopped: these results share the same id/run/reference, so they "
            f"can't be saved as separate rows. Nothing was written.\n\n{rows}"
        )
        return None
    return df


# ============================================================================
# State Management
# ============================================================================

def reset_state(preserve_keys=None):
    """Reset session state while optionally preserving specific keys."""
    preserve_keys = set(preserve_keys or [])
    preserved = {k: st.session_state.get(k) for k in preserve_keys}
    
    for k in list(st.session_state.keys()):
        if k not in preserve_keys:
            del st.session_state[k]
    
    st.session_state.update(preserved)
    st.rerun()


# ============================================================================
# Queue Management
# ============================================================================
def get_scheme_types():
    """Types the workflow scheme covers (deduped `type` values from
    reportable_files, computed by utils.extract_scheme_info).

    Reads inspect_reportable_file_types only. check_queue() pops inspect_scheme
    before this runs, so don't fall back to the raw scheme here.
    """
    types = st.session_state.get("inspect_reportable_file_types") or []
    return {str(t).strip() for t in types}


def _submit_auto_inspected(df_unlisted):
    """Write unlisted-type rows back to the files table as inspected, then
    pop a toast with the count."""
    source_bucket = st.session_state.get("res_bucket")
    user = st.session_state.get("user")
    if not source_bucket or not user:
        ui.push_message(
            "Skipped auto-submitting unlisted types (missing user or bucket).",
            type="warning",
        )
        return

    df_unlisted["inspected"] = True
    df_unlisted["inspected_by"] = user
    df_unlisted["inspected_at"] = pd.Timestamp.now(tz="UTC")

    try:
        write_file_decisions(df_unlisted, f"s3://{source_bucket}/{FILES_PREFIX}")
    except Exception as e:
        ui.push_message(f"Failed to auto-submit unlisted types: {e}")
        st.exception(e)
        return

    n = len(df_unlisted)
    st.toast(
        f"Auto-submitted {n} file{'s' if n != 1 else ''} with a type not in "
        f"the workflow scheme.",
        icon="📤",
    )


def auto_inspect_unlisted_types():
    """Drop rows from df_queue whose type isn't in the workflow scheme, mark
    them inspected, and write them back to the files table so they never reach
    df_view / the inspector."""
    df_queue = st.session_state.get("df_queue", pd.DataFrame())
    if df_queue.empty or QUEUE_TYPE_COL not in df_queue.columns:
        return

    allowed = get_scheme_types()
    if not allowed:
        # Couldn't resolve scheme types -> do NOT auto-submit the whole queue.
        ui.push_message(
            "No reportable file types resolved from the scheme; "
            "skipping auto-submission of unlisted types.",
            type="warning",
        )
        return

    types = utils.normalize_type_series(df_queue[QUEUE_TYPE_COL])
    unlisted_mask = ~types.isin(allowed)

    df_unlisted = df_queue[unlisted_mask].copy()
    st.session_state.df_queue = df_queue[~unlisted_mask].reset_index(drop=True)

    if not df_unlisted.empty:
        _submit_auto_inspected(df_unlisted)

QUEUE_STATE_KEYS = (
    "df_queue", "df_to_process", "df_processed", "df_inspect", "df_edited", "df_grouped", "df_results",
    "df_decided", "df_undecided", "queue_selected_mask", "submit_requested", "review_base", "review_current",
    "review_ver", "review_sig", "review_view", "excel_preview", "queue_pick",
    "df_workflow_files", "derived_files", "build_missing", "shared_kept",
)


def _blank(s: pd.Series) -> pd.Series:
    return s.isna() | s.astype(str).str.strip().eq("")


def restore_shared_files(df_queue: pd.DataFrame) -> pd.DataFrame:
    """Put a run's shared files back in the queue while its samples still wait.

    Shared (run-level) files have no id_alt: summaries, logs, Terra run files.
    If any sample file of a run is still queued but that run's shared files were
    already marked inspected, those samples would be reviewed without them. They
    are set back to uninspected (newest copy of each source file only) and added
    to the queue, with a note.
    """
    df_all = st.session_state.get("df_workflow_files", pd.DataFrame())
    if df_all.empty or df_queue.empty:
        return df_queue
    scheme_types = set(st.session_state.get("inspect_reportable_file_types", []))
    waiting_runs = set(df_queue.loc[~_blank(df_queue["id_alt"]), "run"].astype(str))
    if not waiting_runs:
        return df_queue

    done = df_all[df_all["inspected"].astype(bool) & _blank(df_all["id_alt"])
                  & df_all["run"].astype(str).isin(waiting_runs) & df_all["type"].isin(scheme_types)]
    if done.empty:
        return df_queue
    queued = set(zip(df_queue["run"].astype(str), df_queue["origin"].astype(str)))
    done = (done.sort_values("timestamp", kind="stable")
                .drop_duplicates(["run", "origin"], keep="last"))
    done = done[[(r, o) not in queued for r, o in zip(done["run"].astype(str), done["origin"].astype(str))]]
    if done.empty:
        return df_queue

    back = done.copy()
    back["inspected"] = False
    back["inspected_by"] = None
    back["inspected_at"] = None
    try:
        write_file_decisions(back, st.session_state.inspect_uri)
    except Exception as e:
        ui.push_message(f"Couldn't return shared files to the queue: {e}")
        return df_queue
    runs = sorted(back["run"].astype(str).unique())
    ui.push_message(
        f"Returned {len(back)} shared file(s) ({', '.join(sorted(back['type'].unique()))}) to the queue for "
        f"run(s) {', '.join(runs)}: samples in those runs are still waiting and need them.",
        type="warning",
    )
    return pd.concat([df_queue, back], ignore_index=True)


def check_queue(notify_empty=True):
    """Load the workflow's uninspected files and build the results to review.

    The results are built once here (and again only if the queue selection is
    changed), not on every click.
    """
    source_bucket = st.session_state.get('res_bucket')
    if not source_bucket:
        return
    workflow = st.session_state.get("inspect_workflow")
    if not workflow:
        ui.push_message("You must select a workflow before checking results.", type="warning")
        return

    uri = f"s3://{source_bucket}/{FILES_PREFIX}"
    st.session_state.inspect_uri = uri
    for key in QUEUE_STATE_KEYS:
        st.session_state.pop(key, None)
    ui.clear_warnings()
    utils.select_scheme()  # re-derives scheme info (pops nothing it needs)

    with st.spinner(f"Loading the {workflow} queue..."):
        try:
            # The whole workflow partition, reviewed files included: the queue is
            # the uninspected part; the rest is used to return shared files that
            # left the queue too early and to fill gaps from earlier reviews.
            df_all = io_ops.read_delta_as_pandas(uri, filters=[("workflow_alt", "=", workflow)])
        except Exception as e:
            ui.push_message(f"Issue gathering data from {uri}:\n{e}")
            return
        st.session_state.df_workflow_files = df_all
        df_queue = df_all[~df_all["inspected"].astype(bool)].reset_index(drop=True)
        df_queue = restore_shared_files(df_queue)

        # Rows the gather lambda couldn't type (or that predate a scheme change)
        # come back as "other". Re-derive those from the origin URI before the
        # unlisted-type sweep, or anything reportable gets auto-submitted.
        st.session_state.df_queue = utils.type_from_origin(df_queue)

        # Files whose type isn't in the workflow scheme can't be inspected, so mark
        # them inspected, push them back to the files table now, and keep them out
        # of the queue the user sees.
        auto_inspect_unlisted_types()

    if st.session_state.df_queue.empty:
        st.session_state.queue_empty = workflow if notify_empty else None
        return
    st.session_state.queue_empty = None
    build_results(st.session_state.df_queue)


def build_results(df_files):
    """Classify the selected queue files and build the review table."""
    st.session_state.df_to_process = df_files
    with st.spinner("Building results..."):
        utils.classify_files()
        try:
            st.session_state.pop("df_inspect", None)
            result_table.main()
        except Exception as e:
            ui.push_message(f"Problem building the results table: {e}")
            st.exception(e)
            return
    df_inspect = st.session_state.get("df_inspect", pd.DataFrame())
    if isinstance(df_inspect, pd.DataFrame) and not df_inspect.empty:
        derived = st.session_state.get("derived_files", {})
        df_inspect["_derived"] = [
            ", ".join(derived.get((r.id, r.id_alt, r.run), [])) for r in df_inspect.itertuples()
        ]
        # Earlier accepted results for the same sample (and reference): what accepting would do to them.
        try:
            accepted = utils.accepted_results(st.session_state.res_bucket, st.session_state.inspect_workflow)
            ts_map = data_processing.summary_timestamps(st.session_state.get("df_workflow_files"))
            df_inspect = df_inspect.join(existing.annotate(df_inspect, accepted, ts_map))
        except Exception as e:
            ui.push_message(f"Couldn't check for earlier accepted results: {e}", type="warning")
        review.init(df_inspect)


# ============================================================================
# UI Components
# ============================================================================

def getting_started():
    source_bucket = st.session_state.get('res_bucket')
    if not source_bucket:
        return

    with st.container(border=True):
        source_uri = f"s3://{source_bucket}/{FILES_PREFIX}"
        workflows = utils.get_workflows(source_uri)
        c1, c2 = st.columns([2, 3], vertical_alignment="bottom")
        with c1:
            workflow = st.selectbox("Workflow", [""] + workflows, key="inspect_workflow_select",
                                    help=f"Workflows found in {source_uri}")
        if not workflow:
            st.caption("Choose a workflow, then **Check Queue** to load the results waiting for review.")
            return
        if workflow != st.session_state.get("inspect_workflow"):
            # Switching workflow drops the previous workflow's queue.
            for key in QUEUE_STATE_KEYS:
                st.session_state.pop(key, None)
            st.session_state.queue_empty = None
        st.session_state.inspect_workflow = workflow
        utils.select_scheme()
        with c2:
            b1, b2, b3 = st.columns([1.2, 2, 1.2], vertical_alignment="bottom")
            with b1:
                if st.button("Check Queue", type="primary", width="stretch"):
                    check_queue()
            with b2:
                st.text_input("Run to import", key="import_run_input", placeholder="Run to re-open for review",
                              help="Puts every file of an already reviewed run back in the queue.")
            with b3:
                if st.button("Import Run", width="stretch"):
                    import_run()

    if st.session_state.get("queue_empty") == workflow:
        st.success(f"Nothing waiting: the {workflow} queue is empty.")
    flash = st.session_state.pop("flash", None)
    if flash:
        st.success(flash)


@st.fragment
def queue_selector():
    """Optional: choose which queued files go into the results (rarely needed)."""
    df_queue = st.session_state.get("df_queue", pd.DataFrame())
    if df_queue.empty:
        return
    if not st.toggle("Choose which queued files to include (advanced)", key="queue_pick",
                     help="Normally every queued file is included. Use this only to leave files out of this review."):
        return
    with st.container(border=True):
        view = df_queue.reset_index(drop=True)
        if "queue_selected_mask" not in st.session_state or len(st.session_state.queue_selected_mask) != len(view):
            st.session_state.queue_selected_mask = [True] * len(view)
        c1, c2, c3, _ = st.columns([1, 1, 2, 4])
        if c1.button("Select all", key="queue_select_all"):
            st.session_state.queue_selected_mask = [True] * len(view)
        if c2.button("Clear", key="queue_clear_selection"):
            st.session_state.queue_selected_mask = [False] * len(view)
        view.insert(0, "selected", st.session_state.queue_selected_mask)
        shown = ["selected"] + [c for c in ("id_alt", "run", "type", "file", "reportable", "timestamp") if c in view.columns]
        edited = st.data_editor(view, column_order=shown, hide_index=True, num_rows="fixed", width="stretch",
                                disabled=[c for c in view.columns if c != "selected"],
                                key=f"queue_editor_{len(view)}")
        selected = edited["selected"].tolist()
        st.caption(f"{sum(selected):,} of {len(view):,} files selected.")
        if c3.button("Rebuild results with selection", type="primary", key="queue_apply"):
            st.session_state.queue_selected_mask = selected
            chosen = df_queue.reset_index(drop=True)[pd.Series(selected).to_numpy()]
            if chosen.empty:
                st.warning("Select at least one file.")
                return
            build_results(chosen)
            st.rerun()


def _overview(b, d):
    decided = int((d["accept"] | d["reject"]).sum())
    cols = st.columns(5)
    cols[0].metric("Results", f"{len(b):,}")
    cols[1].metric("Runs", f"{b['run'].nunique():,}")
    if b["_qc"].ne("").any():
        cols[2].metric("Passed QC", f"{int(b['_qc'].eq('pass').sum()):,}")
        cols[3].metric("Failed QC", f"{int(b['_qc'].eq('fail').sum()):,}")
    cols[4].metric("Decided", f"{decided:,} / {len(b):,}")


@st.fragment
def review_section():
    """Review table. Interactions here rerun only this section."""
    if not review.active():
        return
    b = review.base()
    workflow = st.session_state.get("inspect_workflow", "")

    with st.container(border=True):
        st.subheader("Review results")
        ui.render_warnings("Data notes")
        _overview(b, review.current_decisions())

        # --- filters ---
        f1, f2, f3, f4 = st.columns([3, 2, 3, 1.4], vertical_alignment="bottom")
        runs = f1.multiselect("Runs", sorted(b["run"].astype(str).unique()), key="rv_runs", placeholder="All runs")
        qc = f2.selectbox("QC", ["All", "Passed QC", "Failed QC"], key="rv_qc",
                          disabled=not b["_qc"].ne("").any())
        search = f3.text_input("Search samples", key="rv_search", placeholder="id, sample or reference")
        show_files = f4.toggle("File paths", key="rv_files")

        # --- bulk actions (act on the rows currently shown) ---
        rows = review.filter_rows(runs, qc, search)
        a1, a2, a3, a4, a5 = st.columns([1.3, 1.3, 1.3, 1.3, 3])
        label = "shown" if len(rows) != len(b) else "all"
        if a1.button(f"Accept {label}", key="rv_acc_all", width="stretch"):
            review.set_decisions(rows, True, False)
        if a2.button(f"Reject {label}", key="rv_rej_all", width="stretch"):
            review.set_decisions(rows, False, True)
        if a3.button("Use QC", key="rv_qc_all", width="stretch", disabled=not b["_qc"].ne("").any(),
                     help="Accept passed, reject failed (for the rows shown)"):
            qc_rows = b.loc[rows, "_qc"]
            review.set_decisions(list(qc_rows.index[qc_rows.eq("pass")]), True, False)
            review.set_decisions(list(qc_rows.index[qc_rows.eq("fail")]), False, True)
        if a4.button(f"Clear {label}", key="rv_clear_all", width="stretch"):
            review.set_decisions(rows, False, False)

        # --- table: a fixed slice per view; only its returned frame is read ---
        sig = (tuple(runs), qc, search.strip(), bool(show_files), st.session_state.get("review_ver", 0))
        if sig != st.session_state.get("review_sig"):
            review.merge_current()
            st.session_state.review_sig = sig
            st.session_state.review_view = rows
            st.session_state.review_key = f"rv_editor_{abs(hash(sig))}"
        view, order, config = review.display_frame(st.session_state.review_view, show_files)
        if view.empty:
            st.info("No results match these filters.")
        else:
            edited = st.data_editor(
                view, key=st.session_state.review_key, column_order=order, column_config=config,
                disabled=[c for c in view.columns if c not in review.DECISION_COLS],
                hide_index=True, num_rows="fixed", width="stretch",
                height=min(38 + 35 * len(view), 640),
            )
            st.session_state.review_current = edited[review.DECISION_COLS]

        d = review.current_decisions()
        n_acc, n_rej = int((d["accept"] & ~d["reject"]).sum()), int((d["reject"] & ~d["accept"]).sum())
        n_both = len(review.clashes(d))
        n_none = len(d) - n_acc - n_rej - n_both
        st.caption(f"Showing {len(view):,} of {len(b):,} · **{n_acc:,} accept** · **{n_rej:,} reject** · "
                   f"{n_none:,} back to queue" + (f" · ⚠️ {n_both:,} with both ticked" if n_both else ""))

        # --- Excel round-trip ---
        excel_panel(b, workflow)

        s1, s2, _ = st.columns([1.2, 1.2, 5])
        if s1.button("Submit", type="primary", width="stretch", key="rv_submit"):
            review.merge_current()
            both = review.clashes()
            if len(both):
                ids = ", ".join(b.loc[both, "id_alt"].astype(str).head(10))
                st.error(f"{len(both)} result(s) have both Accept and Reject ticked: {ids}. Untick one, then submit.")
            elif not (review.base()["accept"] | review.base()["reject"]).any():
                st.warning("Nothing decided yet: tick Accept or Reject for at least one result.")
            else:
                st.session_state.submit_requested = True
                st.rerun()
        if s2.button("Reset", width="stretch", key="rv_reset", help="Reload the queue and discard unsaved decisions"):
            check_queue()
            st.rerun()


def excel_panel(b, workflow):
    with st.expander("Review in Excel"):
        st.caption("Download the results, fill in the **decision** column (accept / reject / blank) in Excel, "
                   "then upload the file to load those decisions here. Nothing is saved until you press Submit.")
        d = review.current_decisions()
        summary_cols = list(st.session_state.get("inspect_summary_cols", {}))
        file_cols = list(st.session_state.get("inspect_reportable_file_types", []))
        try:
            data = excel_io.build_workbook(b, d, workflow, review.queue_signature(), summary_cols, file_cols)
            st.download_button("Download for review (.xlsx)", data=data,
                               file_name=f"{workflow}_review_{pd.Timestamp.now():%Y%m%d_%H%M}.xlsx",
                               mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                               key="rv_xlsx_download")
        except Exception as e:
            st.error(f"Couldn't build the Excel file: {e}")

        up = st.file_uploader("Upload reviewed file", type=["xlsx"], key="rv_xlsx_upload")
        if up is None:
            st.session_state.pop("excel_preview", None)
            return
        token = (up.name, up.size)
        prev = st.session_state.get("excel_preview")
        if not prev or prev.get("token") != token:
            prev = excel_io.parse_upload(up.getvalue(), b, workflow, review.queue_signature())
            prev["token"] = token
            st.session_state.excel_preview = prev
        for p in prev["problems"]:
            st.error(p)
        for w in prev["warnings"]:
            st.warning(w)
        c = prev.get("counts") or {}
        if c.get("matched"):
            cur = review.current_decisions()
            def now_of(r):
                a, j = bool(cur.at[r, "accept"]), bool(cur.at[r, "reject"])
                return "accept" if a and not j else ("reject" if j and not a else "")
            changed = sum(1 for r, v in prev["changes"].items() if now_of(r) != v)
            st.info(f"{c['matched']:,} of {c['in_file']:,} rows matched: **{c['accept']:,} accept**, "
                    f"**{c['reject']:,} reject**, {c['blank']:,} blank (back to queue). "
                    f"{changed:,} differ from the table now.")
            if st.button("Apply decisions to the table", type="primary", key="rv_xlsx_apply"):
                review.merge_current()
                base = review.base()
                for r, v in prev["changes"].items():
                    base.at[r, "accept"] = v == "accept"
                    base.at[r, "reject"] = v == "reject"
                review.bump()
                st.session_state.pop("excel_preview", None)
                st.session_state.flash_review = f"Applied {c['matched']:,} decisions from {up.name}."
                st.rerun(scope="fragment")
        msg = st.session_state.pop("flash_review", None)
        if msg:
            st.success(msg)


# ============================================================================
# File Classification
# ============================================================================

def classify_file_decisions():
    file_types = list(st.session_state.get("inspect_reportable_file_types", []))

    df_files   = st.session_state.get("df_processed", pd.DataFrame())
    df_results = st.session_state.get("df_edited", pd.DataFrame())

    undecided_mask = ~((df_results["accept"] == True) | (df_results["reject"] == True))
    undecided_files = (
        df_results.loc[undecided_mask, [c for c in file_types if c in df_results.columns]]
        .stack()
        .explode()          # list cells -> one path per row; scalar cells pass through
        .dropna()
        .astype(str)
        .str.strip()
    )
    undecided_files = undecided_files[undecided_files != ""].tolist()

    # Map each undecided path back to its run and whether it's global (no id_alt).
    # Plain dicts instead of reindex()/groupby() so a path with no match in
    # df_files can't silently turn into an unusable NaN group key.
    lookup = (
        df_files[["current", "run", "id_alt"]]
        .assign(current=lambda d: d["current"].astype(str).str.strip())
        .drop_duplicates(subset="current", keep="last")
        .set_index("current")
    )
    run_by_path = lookup["run"].to_dict()
    global_by_path = (lookup["id_alt"].astype(str).str.strip() == "").to_dict()

    run_entries = defaultdict(list)
    for path in undecided_files:
        run = run_by_path.get(path)              # None if path isn't in df_files
        is_global = global_by_path.get(path, False)  # unmatched paths default non-global
        run_entries[run].append((path, is_global))

    # A run's undecided globals only get excused if every undecided path in
    # that run is global. Unmatched paths default to is_global=False, so they
    # (and any run they land in) are never mistakenly excused.
    excused = {
        path
        for entries in run_entries.values()
        if all(is_global for _, is_global in entries)
        for path, _ in entries
    }

    undecided_files = [p for p in undecided_files if p not in excused]

    df_undecided = df_files[df_files["current"].isin(undecided_files)].copy()
    df_decided = df_files[~df_files["current"].isin(undecided_files)].copy()

    # Shared (run-level) files never leave the queue while any sample file of the
    # same run will still be in it -- undecided samples, files left out with the
    # queue picker, or samples whose results couldn't be built.
    df_queue = st.session_state.get("df_queue", df_files)
    leaving = set(df_decided["current"].astype(str))
    staying = df_queue[~df_queue["current"].astype(str).isin(leaving)]
    waiting_runs = set(staying.loc[~_blank(staying["id_alt"]), "run"].astype(str))
    keep = (_blank(df_decided["id_alt"]) & df_decided["run"].astype(str).isin(waiting_runs)
            & df_decided["reportable"].astype(bool))
    st.session_state.shared_kept = df_decided[keep].copy()
    if keep.any():
        df_undecided = pd.concat([df_undecided, df_decided[keep]], ignore_index=True)
        df_decided = df_decided[~keep].copy()

    st.session_state.df_decided   = df_decided
    st.session_state.df_undecided = df_undecided

# ============================================================================
# Submission Processing
# ============================================================================

def write_submission(df_edited, df_decided, user, source_bucket):
    """Write the decided results and mark their files inspected.

    Returns (n_results, n_files). Raises on failure; nothing is retried.
    Unchanged from before apart from living in one function.
    """
    now = pd.Timestamp.now(tz="UTC")

    # Unticked boxes can come back as None/NA from the editor.
    accept = df_edited["accept"].eq(True)
    reject = df_edited["reject"].eq(True)
    df_results = df_edited[accept | reject].copy()
    if df_results.empty:
        raise ValueError("No results were decided.")

    df_results["accept"] = accept[accept | reject]
    df_results["reject"] = reject[accept | reject]
    df_results["inspected_by"] = user
    df_results["inspected_at"] = now
    df_results['status'] = df_results['accept'].map({True: 'accept', False: 'reject'})
    # When the run was made: the summary file's timestamp in the metadata table.
    ts_map = data_processing.summary_timestamps(st.session_state.get("df_workflow_files"))
    df_results["run_timestamp"] = [
        data_processing.run_timestamp(s, a, ts_map)[0]
        for s, a in zip(df_results.get("summary", pd.Series([None] * len(df_results), index=df_results.index)),
                        df_results.get("assembly", pd.Series([None] * len(df_results), index=df_results.index)))
    ]
    # One row per result: `reference` separates VAPER's per-reference
    # rows and is "" for every other workflow (part of the merge key).
    if "reference" not in df_results.columns:
        df_results["reference"] = ""
    df_results = resolve_duplicate_results(df_results)
    if df_results is None:
        raise ValueError("Some results share the same id/run/reference; nothing was written (see notifications).")

    if df_decided.empty:
        raise ValueError("No files to mark as inspected.")
    df_decided = df_decided.copy()
    df_decided["inspected"] = True
    df_decided["inspected_by"] = user
    df_decided["inspected_at"] = now

    # Results first: if the files write then fails, the files stay
    # in the queue and a resubmission updates the same results rows
    # (merge on the result's identity, not its file paths).
    io_ops.write_delta(
        df=df_results,
        uri=f"s3://{source_bucket}/{RESULTS_PREFIX}",
        key_cols=RESULTS_TABLE_MERGE_KEYS,
        partition_by=RESULTS_TABLE_PARTITIONS,
        table="results",
    )
    write_file_decisions(df_decided, f"s3://{source_bucket}/{FILES_PREFIX}")
    utils.accepted_results.clear()
    return len(df_results), len(df_decided)


@st.dialog("Confirm submission", width="large", dismissible=False)
def submit_dialog():
    df_edited = review.submission_frame()
    st.session_state.df_edited = df_edited
    classify_file_decisions()
    df_decided = st.session_state.get("df_decided", pd.DataFrame())
    df_undecided = st.session_state.get("df_undecided", pd.DataFrame())

    acc = int(df_edited["accept"].eq(True).sum())
    rej = int(df_edited["reject"].eq(True).sum())
    back = len(df_edited) - acc - rej
    c = st.columns(4)
    c[0].metric("Accept", f"{acc:,}")
    c[1].metric("Reject", f"{rej:,}")
    c[2].metric("Back to queue", f"{back:,}")
    c[3].metric("Files leaving queue", f"{len(df_decided):,}")
    b = review.base()
    if "_existing_kind" in b.columns:
        acc_mask = b["accept"].eq(True)
        repl = b[acc_mask & b["_existing_kind"].eq("replace")]
        upd = b[b["_existing_kind"].eq("update") & (acc_mask | b["reject"].eq(True))]
        older = b[acc_mask & b["_existing_kind"].eq("older")]
        if not repl.empty:
            st.warning(f"{len(repl):,} accepted result(s) replace an earlier accepted result for the same sample: "
                       + ", ".join(f"{a} (was {r})" for a, r in zip(repl["id_alt"], repl["_existing_run"])))
        if not upd.empty:
            n_rej = int(upd["reject"].eq(True).sum())
            st.info(f"{len(upd):,} result(s) were already accepted for the same run and will be updated"
                    + (f"; {n_rej:,} of them change from accepted to rejected" if n_rej else "") + ".")
        if not older.empty:
            st.info(f"{len(older):,} accepted result(s) are older than the sample's accepted result, which stays "
                    "the one reports use: " + ", ".join(f"{a} (keeps {r})"
                                                         for a, r in zip(older["id_alt"], older["_existing_run"])))
    kept = st.session_state.get("shared_kept", pd.DataFrame())
    if not kept.empty:
        st.info(f"{len(kept):,} shared file(s) ({', '.join(sorted(kept['type'].astype(str).unique()))}) stay in the "
                f"queue: run(s) {', '.join(sorted(kept['run'].astype(str).unique()))} still have samples waiting.")
    with st.expander(f"Files leaving the queue ({len(df_decided):,})"):
        st.dataframe(df_decided, hide_index=True)
    with st.expander(f"Files heading back to the queue ({len(df_undecided):,})"):
        st.dataframe(df_undecided, hide_index=True)

    b1, b2 = st.columns(2)
    if b1.button("Confirm submission", type="primary", width="stretch"):
        user = st.session_state.get("user")
        if not user:
            st.error("No username set (sidebar).")
            return
        try:
            with st.spinner("Saving..."):
                n_res, n_files = write_submission(df_edited, df_decided, user, st.session_state.res_bucket)
        except Exception as e:
            st.error(f"Submission failed; nothing more was written. {e}")
            return
        st.session_state.submit_requested = False
        check_queue(notify_empty=True)
        st.session_state.flash = (f"Saved {n_res:,} result(s) ({acc:,} accepted, {rej:,} rejected); "
                                  f"{n_files:,} file(s) left the queue.")
        st.rerun()
    if b2.button("Cancel", width="stretch"):
        st.session_state.submit_requested = False
        st.rerun()


def submission():
    if st.session_state.get("submit_requested") and review.active():
        submit_dialog()


def import_run():
    """Import a run into the queue for inspection. This is used when the queue is empty, and the user has not yet selected a workflow."""
    source_bucket = st.session_state.get('res_bucket')
    workflow = st.session_state.get("inspect_workflow")
    if not workflow:
        ui.push_message("You must select a workflow before importing a run.", type="warning")
        return
    run_to_import = st.session_state.get("import_run_input", "").strip()

    if not run_to_import:
        st.warning("Enter the run to re-open first.")
        return
    try:
        uri = f"s3://{source_bucket}/{FILES_PREFIX}"

        # Only filter on the partition column
        df = io_ops.read_delta_as_pandas(
            uri,
            filters=[("workflow_alt", "=", workflow)],
        )

        # Filter by run in pandas
        df = df[df["run"] == run_to_import]

        if df.empty:
            st.warning(f"No files found for run '{run_to_import}' in workflow '{workflow}'.")
            return

        df = df.copy()  # Avoid SettingWithCopyWarning

        df["inspected"] = False
        df["inspected_by"] = None
        df["inspected_at"] = None

        write_file_decisions(df, uri)

        check_queue()
    except Exception as e:
        ui.push_message(f"Failed to import run {run_to_import}: {e}", type="error")
        st.exception(e)
