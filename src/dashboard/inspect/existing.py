"""
Earlier accepted results for the samples being inspected.

For each row on the Inspect page, look for an accepted result of the same
workflow for the same sample (id_alt, and reference for VAPER) and say what
accepting this row would do to it:

    update   it's the same result (same run): accepting rewrites it; rejecting
             it turns that accepted result into a rejected one
    replace  a different, older (or equally old) run: reports use the newest
             accepted run, so this one replaces it
    older    a different, newer run: the earlier accepted result stays the one
             reports use

"Newest" mirrors the reports (interim_gba): run_timestamp first (unknown
counts as oldest), then when it was inspected -- and a result accepted now is
inspected last.

Reading the accepted results is cheap: the results table is partitioned by
workflow_alt and status, so only one workflow's accepted partition and a few
columns are read.
"""
from __future__ import annotations

from typing import Dict, Optional

import pandas as pd

from shared import data_processing, io_ops

ACCEPTED_COLS = ["id_alt", "run", "reference", "run_timestamp", "inspected_at", "inspected_by"]


def load_accepted(bucket: str, workflow: str) -> pd.DataFrame:
    try:
        df = io_ops.read_delta_as_pandas(f"s3://{bucket}/{io_ops.RESULTS_PREFIX}",
                                         filters=[("workflow_alt", "=", workflow), ("status", "=", "accept")],
                                         columns=ACCEPTED_COLS)
    except Exception:
        return pd.DataFrame(columns=ACCEPTED_COLS)
    if "reference" not in df.columns:
        df["reference"] = ""
    for c in ("id_alt", "run", "reference"):
        df[c] = df[c].where(df[c].notna(), "").astype(str).str.strip()
    df["run_timestamp"] = pd.to_datetime(df["run_timestamp"], utc=True, errors="coerce")
    df["inspected_at"] = pd.to_datetime(df["inspected_at"], utc=True, errors="coerce")
    return df[df["id_alt"] != ""]


def _when(ts) -> str:
    return f"{pd.Timestamp(ts):%Y-%m-%d}" if pd.notna(ts) else "date unknown"


def annotate(rows: pd.DataFrame, accepted: pd.DataFrame, ts_by_current: Optional[Dict[str, int]] = None) -> pd.DataFrame:
    """Columns _existing (text), _existing_kind ('', update, replace, older) and
    _existing_run for each row of `rows` (the Inspect results frame)."""
    out = pd.DataFrame(index=rows.index, data={"_existing": "", "_existing_kind": "", "_existing_run": ""})
    if rows.empty or accepted is None or accepted.empty:
        return out
    acc = accepted.sort_values(["run_timestamp", "inspected_at"], na_position="first", kind="stable")
    groups = {k: g for k, g in acc.groupby(["id_alt", "reference"])}
    summaries = rows["summary"] if "summary" in rows.columns else pd.Series(None, index=rows.index)
    assemblies = rows["assembly"] if "assembly" in rows.columns else pd.Series(None, index=rows.index)

    for i, r in rows.iterrows():
        id_alt = "" if pd.isna(r.get("id_alt")) else str(r.get("id_alt")).strip()
        ref = "" if pd.isna(r.get("reference", "")) else str(r.get("reference", "") or "").strip()
        g = groups.get((id_alt, ref))
        if g is None or g.empty:
            continue
        run = str(r.get("run", ""))
        same = g[g["run"] == run]
        if not same.empty:
            p = same.iloc[-1]
            out.loc[i] = [f"Updates its accepted result ({_when(p['inspected_at'])}, {p['inspected_by']})",
                          "update", run]
            continue
        p = g.iloc[-1]                                   # the accepted result reports use now
        t, _ = data_processing.run_timestamp(summaries.get(i), assemblies.get(i), ts_by_current)
        t0 = p["run_timestamp"]
        replaces = pd.isna(t0) or (t is not None and t >= t0)
        if replaces:
            out.loc[i] = [f"Replaces {p['run']} (accepted {_when(p['inspected_at'])}, run {_when(t0)})",
                          "replace", p["run"]]
        else:
            out.loc[i] = [f"Older than accepted {p['run']} (run {_when(t0)}): reports keep that one",
                          "older", p["run"]]
    return out
