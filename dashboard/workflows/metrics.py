import altair as alt
import pandas as pd
import pyarrow as pa
import streamlit as st
from deltalake import DeltaTable

import shared.ui
from dashboard.metrics import core
from shared import io_ops

st.title("Results Metrics")
shared.ui.module_overview(
    "Explore reviewed results by workflow: review decisions, QC, species, run metrics and reviewers "
    "over time. Dates are each run's time (<b>run_timestamp</b>), or the review date where that's unknown."
)

bucket = st.session_state.get("res_bucket")
uri = f"s3://{bucket}/{io_ops.RESULTS_PREFIX}"


@st.cache_data(ttl=300, show_spinner=False)
def workflows(uri: str) -> list:
    acts = DeltaTable(uri).get_add_actions(flatten=True)
    df = (acts if isinstance(acts, pa.Table) else pa.table(acts)).to_pandas()
    counts = df.groupby("partition.workflow_alt")["num_records"].sum().sort_values(ascending=False)
    return [w for w, n in counts.items() if n > 0]


@st.cache_data(ttl=300, show_spinner="Reading the results table...")
def load(uri: str, workflow: str) -> pd.DataFrame:
    filters = None if workflow == "All workflows" else [("workflow_alt", "=", workflow)]
    df = io_ops.read_delta_as_pandas(uri, filters=filters)
    drop = [c for c in ("raw_reads", "assembly", "log", "files_reportable", "files_supplementary") if c in df]
    return df.drop(columns=drop)


def pct(x) -> str:
    return "–" if pd.isna(x) else f"{x:.1%}"


try:
    wfs = workflows(uri)
except Exception as e:
    st.error(f"Couldn't read the results table: {e}")
    st.stop()
if not wfs:
    st.info("The results table is empty.")
    st.stop()

top = st.columns([2, 1, 3])
workflow = top[0].selectbox("Workflow", wfs + ["All workflows"], key="mx_workflow")
period = top[1].selectbox("Group by", list(core.PERIODS), index=1, key="mx_period")
if top[2].button("Reload data", help="Results are cached for 5 minutes."):
    load.clear()
    workflows.clear()

data = core.prepare(load(uri, workflow))
if data.empty:
    st.info(f"No results for {workflow}.")
    st.stop()

# === Filters ===
dates = data["run_date"].dropna()
with st.expander("Filters", expanded=False):
    f1, f2 = st.columns(2)
    lo, hi = dates.min().date(), dates.max().date()
    rng = f1.date_input("Run dates", value=(lo, hi), min_value=lo, max_value=hi, key=f"mx_dates_{workflow}")
    start, end = (rng if isinstance(rng, (list, tuple)) and len(rng) == 2 else (lo, hi))
    runs = f2.multiselect("Runs", sorted(data["run"].astype(str).unique(), reverse=True), key=f"mx_runs_{workflow}")
    f3, f4, f5 = st.columns(3)
    status = f3.multiselect("Review decision", sorted(data["status"].astype(str).unique()), key=f"mx_status_{workflow}")
    qc = f4.multiselect("QC", sorted(data["qc"].unique()), key=f"mx_qc_{workflow}")
    species = f5.multiselect("Species", data["species_name"].value_counts().index.tolist(),
                             key=f"mx_species_{workflow}")

df = core.filter_frame(data, start, end, runs, status, qc, species)
if df.empty:
    st.warning("No results match these filters.")
    st.stop()

# === Overview ===
o = core.overview(df)
m = st.columns(7)
m[0].metric("Results", f"{o['results']:,}")
m[1].metric("Runs", f"{o['runs']:,}")
m[2].metric("Samples", f"{o['samples']:,}")
m[3].metric("Accepted", f"{o['accepted']:,}")
m[4].metric("Rejected", f"{o['rejected']:,}", pct(o["reject_rate"]), delta_color="off")
m[5].metric("QC pass", pct(o["qc_pass_rate"]))
m[6].metric("Median depth", "–" if pd.isna(o["median_depth"]) else f"{o['median_depth']:.0f}×")
if o["no_run_time"]:
    st.caption(f"{o['no_run_time']:,} result(s) have no run time yet and are dated by their review date.")

tabs = st.tabs(["Over time", "Review vs QC", "Species", "QC reasons", "Run metrics", "Runs", "Reviewers", "Data"])

# --- Over time ---
with tabs[0]:
    t = core.over_time(df, period)
    if t.empty:
        st.info("No dated results.")
    else:
        long = t.melt(id_vars="period", value_vars=["accepted", "rejected"], var_name="decision", value_name="n")
        st.altair_chart(
            alt.Chart(long).mark_bar().encode(
                x=alt.X("period:T", title=None), y=alt.Y("n:Q", title="Results"),
                color=alt.Color("decision:N", scale=alt.Scale(domain=["accepted", "rejected"],
                                                              range=["#4c9a6a", "#c8553d"]), title=None),
                tooltip=["period:T", "decision:N", "n:Q"]).properties(height=280),
            width="stretch")
        rates = t.melt(id_vars="period", value_vars=["reject_rate", "qc_fail_rate"], var_name="rate", value_name="v")
        rates["rate"] = rates["rate"].map({"reject_rate": "Rejected", "qc_fail_rate": "QC fail"})
        st.altair_chart(
            alt.Chart(rates.dropna()).mark_line(point=True).encode(
                x=alt.X("period:T", title=None), y=alt.Y("v:Q", title="Share of results", axis=alt.Axis(format="%")),
                color=alt.Color("rate:N", title=None), tooltip=["period:T", "rate:N", alt.Tooltip("v:Q", format=".1%")]
            ).properties(height=220),
            width="stretch")
        st.dataframe(t.assign(reject_rate=t["reject_rate"].map(pct), qc_fail_rate=t["qc_fail_rate"].map(pct))
                     .drop(columns="qc_known"), hide_index=True, width="stretch",
                     column_config={"period": st.column_config.DateColumn("Period start")})

# --- Review vs QC ---
with tabs[1]:
    st.caption("How review decisions line up with the pipeline's QC result.")
    st.dataframe(core.review_vs_qc(df), width="stretch")
    for label, sub in core.disagreements(df).items():
        with st.expander(f"{label}: {len(sub):,}"):
            cols = [c for c in ("id_alt", "run", "run_date", "qc", "qc_reason", "species_name", "read_depth",
                                "inspected_by", "inspected_at") if c in sub]
            st.dataframe(sub[cols], hide_index=True, width="stretch")

# --- Species ---
with tabs[2]:
    n_top = st.slider("Species shown", 5, 40, 15, key="mx_species_top")
    sp = core.species_table(df, n_top)
    st.altair_chart(
        alt.Chart(sp).mark_bar().encode(
            y=alt.Y("species:N", sort="-x", title=None), x=alt.X("results:Q", title="Results"),
            color=alt.Color("reject_rate:Q", title="Rejected", scale=alt.Scale(scheme="orangered"),
                            legend=alt.Legend(format="%")),
            tooltip=["species:N", "results:Q", alt.Tooltip("share:Q", format=".1%"),
                     alt.Tooltip("reject_rate:Q", format=".1%"), alt.Tooltip("qc_fail_rate:Q", format=".1%")]
        ).properties(height=max(200, 22 * len(sp))),
        width="stretch")
    st.dataframe(sp, hide_index=True, width="stretch", column_config={
        "share": st.column_config.NumberColumn(format="percent"),
        "reject_rate": st.column_config.NumberColumn("Rejected", format="percent"),
        "qc_fail_rate": st.column_config.NumberColumn("QC fail", format="percent"),
        "median_depth": st.column_config.NumberColumn("Median depth", format="%.0f")})
    so = core.species_over_time(df, period, top=8)
    if not so.empty:
        st.altair_chart(
            alt.Chart(so).mark_bar().encode(
                x=alt.X("period:T", title=None), y=alt.Y("results:Q", stack="normalize", title="Share",
                                                         axis=alt.Axis(format="%")),
                color=alt.Color("species:N", title=None), tooltip=["period:T", "species:N", "results:Q"]
            ).properties(height=260, title="Top species over time"),
            width="stretch")

# --- QC reasons ---
with tabs[3]:
    qr = core.qc_reasons(df)
    if qr.empty:
        st.info("No QC reasons recorded for these results.")
    else:
        st.caption("Each result can have several reasons; numbers in brackets are ignored.")
        st.altair_chart(
            alt.Chart(qr).mark_bar().encode(
                y=alt.Y("reason:N", sort="-x", title=None), x=alt.X("results:Q", title="Results"),
                tooltip=["reason:N", "results:Q", alt.Tooltip("share:Q", format=".1%"), "rejected:Q"]
            ).properties(height=max(160, 24 * len(qr))),
            width="stretch")
        st.dataframe(qr, hide_index=True, width="stretch",
                     column_config={"share": st.column_config.NumberColumn(format="percent")})

# --- Run metrics ---
with tabs[4]:
    nums = core.numeric_columns(df)
    if not nums:
        st.info("No numeric metrics recorded for this workflow.")
    else:
        c1, c2 = st.columns([1, 1])
        col = c1.selectbox("Metric", nums, format_func=lambda c: core.NUMERIC_LABELS.get(c, c), key="mx_metric")
        by = c2.selectbox("Split by", ["status", "qc"], format_func={"status": "Review decision", "qc": "QC"}.get,
                          key="mx_metric_by")
        d = df[[col, by, "run_date"]].dropna(subset=[col])
        st.altair_chart(
            alt.Chart(d).mark_bar(opacity=0.75).encode(
                x=alt.X(f"{col}:Q", bin=alt.Bin(maxbins=40), title=core.NUMERIC_LABELS.get(col, col)),
                y=alt.Y("count():Q", stack=None, title="Results"), color=alt.Color(f"{by}:N", title=None)
            ).properties(height=260),
            width="stretch")
        st.altair_chart(
            alt.Chart(d.dropna(subset=["run_date"])).mark_boxplot(extent="min-max").encode(
                x=alt.X(f"yearmonth(run_date):T", title=None),
                y=alt.Y(f"{col}:Q", title=core.NUMERIC_LABELS.get(col, col))
            ).properties(height=240, title="By month"),
            width="stretch")
        st.dataframe(core.numeric_summary(df, col, by), width="stretch")

# --- Runs ---
with tabs[5]:
    rt = core.run_table(df)
    st.dataframe(rt, hide_index=True, width="stretch", column_config={
        "run_date": st.column_config.DatetimeColumn("Run date", format="YYYY-MM-DD"),
        "reject_rate": st.column_config.NumberColumn("Rejected", format="percent"),
        "qc_pass_rate": st.column_config.NumberColumn("QC pass", format="percent"),
        "median_depth": st.column_config.NumberColumn("Median depth", format="%.0f")})

# --- Reviewers ---
with tabs[6]:
    st.dataframe(core.reviewer_table(df), hide_index=True, width="stretch", column_config={
        "reject_rate": st.column_config.NumberColumn("Rejected", format="percent"),
        "last_review": st.column_config.DatetimeColumn("Last review", format="YYYY-MM-DD")})

# --- Data ---
with tabs[7]:
    out = df.drop(columns=["accepted", "qc", "species_name"]).copy()
    st.dataframe(out, hide_index=True, width="stretch")
    st.download_button("Download as CSV", out.to_csv(index=False).encode(), file_name=f"results_{workflow}.csv",
                       mime="text/csv")
