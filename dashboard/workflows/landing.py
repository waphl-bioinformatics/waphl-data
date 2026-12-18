import pandas as pd
import pyarrow as pa
import streamlit as st
from deltalake import DeltaTable

import shared.ui
from shared import io_ops

st.title("WAPHL bioinformatics results")
shared.ui.module_overview(
    "Production results are transferred from AWS and Terra.bio into the results bucket, reviewed on "
    "<b>Inspect Results</b>, and recorded in the results table."
)

bucket = st.session_state.get("res_bucket")


@st.cache_data(ttl=300, show_spinner=False)
def partition_counts(uri: str, keys: tuple) -> pd.DataFrame:
    """Row counts per partition, from the Delta log only (no data is read)."""
    acts = DeltaTable(uri).get_add_actions(flatten=True)
    df = (acts if isinstance(acts, pa.Table) else pa.table(acts)).to_pandas()
    cols = [f"partition.{k}" for k in keys]
    return df.groupby(cols, dropna=False)["num_records"].sum().reset_index().rename(
        columns={f"partition.{k}": k for k in keys})


@st.cache_data(ttl=300, show_spinner=False)
def latest_validation(bucket: str):
    import boto3
    s3 = boto3.client("s3")
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix="reports/validation/", Delimiter="/")
    runs = sorted(p["Prefix"] for page in pages for p in page.get("CommonPrefixes", []))
    for prefix in reversed(runs):
        try:
            body = s3.get_object(Bucket=bucket, Key=f"{prefix}summary.txt")["Body"].read().decode()
            return prefix.rstrip("/").rsplit("/", 1)[-1], body
        except s3.exceptions.NoSuchKey:
            continue
    return None, None


@st.cache_data(ttl=300, show_spinner=False)
def recent_terra(uri: str) -> pd.DataFrame:
    df = io_ops.read_delta_as_pandas(uri)
    df["submitted"] = pd.to_datetime(pd.to_numeric(df["submission_time"], errors="coerce"), unit="s", utc=True)
    return df.sort_values("submitted", ascending=False).head(10)


c1, c2 = st.columns([3, 2])

with c1, st.container(border=True):
    st.subheader("Waiting for review")
    try:
        files = partition_counts(f"s3://{bucket}/{io_ops.FILES_PREFIX}", ("workflow_alt", "inspected", "reportable"))
        pending = files[~files["inspected"].astype(bool) & files["reportable"].astype(bool)]
        by_wf = pending.groupby("workflow_alt")["num_records"].sum().sort_values(ascending=False)
        if by_wf.empty:
            st.success("Nothing waiting: every queue is empty.")
        else:
            cols = st.columns(min(len(by_wf), 4))
            for i, (wf, n) in enumerate(by_wf.items()):
                cols[i % len(cols)].metric(wf, f"{int(n):,} files")
            st.page_link("workflows/inspect.py", label="Go to Inspect Results", icon="📋")
    except Exception as e:
        st.info(f"Couldn't read the metadata table: {e}")

    st.subheader("Reviewed results")
    try:
        res = partition_counts(f"s3://{bucket}/{io_ops.RESULTS_PREFIX}", ("workflow_alt", "status"))
        table = res.pivot_table(index="workflow_alt", columns="status", values="num_records",
                                aggfunc="sum", fill_value=0)
        st.dataframe(table, width="stretch")
    except Exception as e:
        st.info(f"Couldn't read the results table: {e}")

with c2, st.container(border=True):
    st.subheader("Latest validation")
    try:
        when, text = latest_validation(bucket)
        if not text:
            st.caption("No validation report yet (they're written weekly to reports/validation/).")
        else:
            headline = next((line for line in text.splitlines() if line.startswith("Findings:")), "")
            (st.success if headline.startswith("Findings: 0 error") else st.warning)(f"{when}: {headline}")
            with st.expander("Summary"):
                st.code(text)
    except Exception as e:
        st.info(f"Couldn't read validation reports: {e}")

    st.subheader("Recent Terra transfers")
    try:
        t = recent_terra(f"s3://{bucket}/{io_ops.TERRA_CACHE_PREFIX}")
        st.dataframe(t[["workspace", "workflow_name", "transfer_status", "submitted"]], hide_index=True, width="stretch")
    except Exception:
        st.caption("No Terra transfer history found.")
