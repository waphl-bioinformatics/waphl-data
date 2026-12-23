"""
Review table state for the inspect page.

The results built by result_table.main() become `review_base`: one row per
result, indexed by a stable row id, with the reviewer's decisions in
`accept` / `reject`. The data editor always gets a fixed slice of that base
(the current filter view) and only its *returned* frame is read, so a click
never feeds edited data back into the editor (which caused double reruns and
clicks that didn't stick). Edits are folded back into the base only when the
view changes (filters, select-all, Excel import) or at Submit.

Helper columns start with "_" and never reach the tables.
"""
from __future__ import annotations

import hashlib
from typing import List, Optional

import boto3
import numpy as np
import pandas as pd
import streamlit as st

from shared import schemas

DECISION_COLS = ["accept", "reject"]
KEY_COLS = ["id", "id_alt", "run", "reference"]
LINK_SOURCES = {"summary": "Summary", "log": "Log", "assembly": "Assembly"}
NUMERIC_TYPES = {f.name: f.type for f in schemas.RESULTS_SUMMARY_FIELDS
                 if f.type in (schemas.FLOAT64, schemas.INT64)}
LINK_TTL = 6 * 3600


# ---------------------------------------------------------------------------
# Building the base
# ---------------------------------------------------------------------------
def _first_path(v) -> Optional[str]:
    if isinstance(v, (list, tuple, np.ndarray)):
        return str(v[0]) if len(v) else None
    if isinstance(v, str) and v.strip():
        return v.strip()
    return None


@st.cache_resource
def _s3_client():
    return boto3.client("s3")


def presign(uri: Optional[str]) -> Optional[str]:
    """Short-lived https link to an S3 object (signed locally; no S3 call)."""
    if not uri or not str(uri).startswith("s3://"):
        return None
    bucket, _, key = str(uri)[5:].partition("/")
    try:
        return _s3_client().generate_presigned_url(
            "get_object", Params={"Bucket": bucket, "Key": key}, ExpiresIn=LINK_TTL)
    except Exception:
        return None


def init(df_inspect: pd.DataFrame) -> None:
    """Start a review session from freshly built results."""
    base = df_inspect.copy().reset_index(drop=True)
    base.index = pd.RangeIndex(len(base), name="_row")
    qc = base["accept"] if "accept" in base.columns else pd.Series(pd.NA, index=base.index)
    if st.session_state.get("inspect_qc_criteria"):
        base["_qc"] = np.where(qc.eq(True), "pass", "fail")
    else:
        base["_qc"] = ""
    for c in DECISION_COLS:
        base[c] = base[c].eq(True) if c in base.columns else False
    if "reference" not in base.columns:
        base["reference"] = ""
    for col, label in LINK_SOURCES.items():
        if col in base.columns:
            base[f"_link_{col}"] = base[col].map(lambda v: presign(_first_path(v)))
    st.session_state.review_base = base
    st.session_state.review_ver = 0
    st.session_state.review_sig = None
    st.session_state.review_view = list(base.index)
    st.session_state.pop("review_current", None)
    st.session_state.pop("excel_preview", None)


def active() -> bool:
    b = st.session_state.get("review_base")
    return isinstance(b, pd.DataFrame) and not b.empty


def base() -> pd.DataFrame:
    return st.session_state.review_base


# ---------------------------------------------------------------------------
# Decisions
# ---------------------------------------------------------------------------
def merge_current() -> None:
    """Fold the editor's latest returned decisions into the base."""
    cur = st.session_state.pop("review_current", None)
    if cur is None or cur.empty:
        return
    b = base()
    idx = cur.index.intersection(b.index)
    for c in DECISION_COLS:
        b.loc[idx, c] = cur.loc[idx, c].eq(True).to_numpy()


def current_decisions() -> pd.DataFrame:
    """Base decisions with the editor's unsaved edits applied (no mutation)."""
    d = base()[DECISION_COLS].copy()
    cur = st.session_state.get("review_current")
    if cur is not None and not cur.empty:
        idx = cur.index.intersection(d.index)
        for c in DECISION_COLS:
            d.loc[idx, c] = cur.loc[idx, c].eq(True).to_numpy()
    return d


def set_decisions(rows, accept: Optional[bool], reject: Optional[bool]) -> None:
    merge_current()
    b = base()
    if accept is not None:
        b.loc[rows, "accept"] = accept
    if reject is not None:
        b.loc[rows, "reject"] = reject
    bump()


def bump() -> None:
    st.session_state.review_ver = st.session_state.get("review_ver", 0) + 1


def clashes(d: Optional[pd.DataFrame] = None) -> pd.Index:
    d = current_decisions() if d is None else d
    return d.index[d["accept"] & d["reject"]]


def submission_frame() -> pd.DataFrame:
    """The reviewed results, as the old editor frame: no helper columns."""
    merge_current()
    b = base()
    return b[[c for c in b.columns if not c.startswith("_")]].reset_index(drop=True)


def queue_signature() -> str:
    """Identifies this set of results (used to match Excel uploads)."""
    keys = base().reindex(columns=KEY_COLS).astype(str).agg("|".join, axis=1)
    return hashlib.sha1("\n".join(sorted(keys)).encode()).hexdigest()[:16]


# ---------------------------------------------------------------------------
# View
# ---------------------------------------------------------------------------
def filter_rows(runs: List[str], qc: str, search: str) -> list:
    b = base()
    m = pd.Series(True, index=b.index)
    if runs:
        m &= b["run"].astype(str).isin(runs)
    if qc == "Passed QC":
        m &= b["_qc"].eq("pass")
    elif qc == "Failed QC":
        m &= b["_qc"].eq("fail")
    if search.strip():
        s = search.strip().lower()
        hay = b.reindex(columns=["id", "id_alt", "reference"]).astype(str).agg(" ".join, axis=1).str.lower()
        m &= hay.str.contains(s, regex=False)
    return list(b.index[m])


def display_frame(rows: list, show_files: bool) -> tuple:
    """(frame for the editor, column_order, column_config)."""
    b = base().loc[rows]
    view = pd.DataFrame(index=b.index)
    view["accept"] = b["accept"]
    view["reject"] = b["reject"]
    order = ["accept", "reject"]
    config = {
        "accept": st.column_config.CheckboxColumn("Accept", width="small"),
        "reject": st.column_config.CheckboxColumn("Reject", width="small"),
    }

    def add(col, values, cfg):
        view[col] = values
        order.append(col)
        config[col] = cfg

    add("id_alt", b["id_alt"], st.column_config.TextColumn("Sample", pinned=True))
    if b["reference"].astype(str).str.strip().ne("").any():
        add("reference", b["reference"], st.column_config.TextColumn("Reference"))
    add("run", b["run"], st.column_config.TextColumn("Run"))
    if b["_qc"].ne("").any():
        add("_qc_badge", b["_qc"].map({"pass": "✅ pass", "fail": "❌ fail"}).fillna(""),
            st.column_config.TextColumn("QC"))
    if "_existing" in b.columns and b["_existing"].astype(str).str.strip().ne("").any():
        icons = {"replace": "⚠️ ", "update": "↻ ", "older": "ℹ️ "}
        add("_existing", [icons.get(k, "") + t for k, t in zip(b["_existing_kind"], b["_existing"])],
            st.column_config.TextColumn(
                "Existing accepted result",
                help="An accepted result of this workflow already exists for this sample. ⚠️ accepting this row "
                     "replaces it (reports use the newest run); ↻ same run, accepting updates it; ℹ️ the earlier "
                     "result is from a newer run and stays the one reports use."))

    summary_cols = [c for c in st.session_state.get("inspect_summary_cols", {}) if c != "id" and c in b.columns]
    for c in summary_cols:
        if c in NUMERIC_TYPES:
            fmt = "%d" if NUMERIC_TYPES[c] == schemas.INT64 else "%.2f"
            add(c, pd.to_numeric(b[c], errors="coerce"), st.column_config.NumberColumn(c, format=fmt))
        else:
            add(c, b[c], st.column_config.TextColumn(c))

    for col, label in LINK_SOURCES.items():
        lc = f"_link_{col}"
        if lc in b.columns and b[lc].notna().any():
            add(lc, b[lc], st.column_config.LinkColumn(label, display_text="Open"))

    if "_derived" in b.columns and b["_derived"].astype(str).str.strip().ne("").any():
        add("_derived", b["_derived"], st.column_config.TextColumn(
            "Derived", help="File types filled in from earlier reviews of the same run"))
    add("id", b["id"], st.column_config.TextColumn("id"))
    if show_files:
        for ft in st.session_state.get("inspect_reportable_file_types", []):
            if ft in b.columns:
                vals = b[ft].map(lambda v: list(v) if isinstance(v, (list, tuple, np.ndarray))
                                 else ([v] if isinstance(v, str) and v else []))
                add(f"_files_{ft}", vals, st.column_config.ListColumn(ft))
    return view, order, config
