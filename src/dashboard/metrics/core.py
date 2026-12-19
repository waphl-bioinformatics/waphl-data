"""Calculations for the Results Metrics page: plain pandas, no Streamlit.

Every function takes the frame from prepare(): the results table plus
  run_date        the run's time: run_timestamp, else inspected_at
  run_date_source "run" or "inspected" (which of the two run_date is)
  qc              qc_status upper-cased, blank -> "(none)"
  species_name    species with '_' -> ' ', blank -> "(none)"
  accepted        bool
"""
from __future__ import annotations

import re
from typing import Dict, List, Optional

import pandas as pd

NUMERIC_COLUMNS = ["read_depth", "genome_length", "genome_fraction", "number_contigs", "gc_ratio"]
NUMERIC_LABELS = {"read_depth": "Read depth", "genome_length": "Genome length", "genome_fraction": "Genome fraction",
                  "number_contigs": "Contigs", "gc_ratio": "GC"}
PERIODS = {"Week": "W-MON", "Month": "M", "Quarter": "Q", "Year": "Y"}
NONE = "(none)"


def _clean(v) -> str:
    if v is None or (isinstance(v, float) and pd.isna(v)) or v is pd.NA:
        return ""
    s = str(v).strip()
    return "" if s.lower() in ("nan", "none", "null", "<na>") else s


def prepare(results: pd.DataFrame) -> pd.DataFrame:
    df = results.copy()
    for c in ("run_timestamp", "inspected_at"):
        if c not in df.columns:
            df[c] = pd.NaT
        df[c] = pd.to_datetime(df[c], utc=True, errors="coerce")
    df["run_date"] = df["run_timestamp"].fillna(df["inspected_at"])
    df["run_date_source"] = df["run_timestamp"].notna().map({True: "run", False: "inspected"})
    df["qc"] = df.get("qc_status", pd.Series("", index=df.index)).map(_clean).str.upper().replace("", NONE)
    df["species_name"] = (df.get("species", pd.Series("", index=df.index)).map(_clean)
                          .str.replace("_", " ", regex=False).str.strip().replace("", NONE))
    status = df.get("status", pd.Series("", index=df.index)).astype(str).str.lower()
    df["accepted"] = status.eq("accept")
    for c in NUMERIC_COLUMNS:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce")
    return df


def filter_frame(df: pd.DataFrame, start=None, end=None, runs: Optional[List[str]] = None,
                 status: Optional[List[str]] = None, qc: Optional[List[str]] = None,
                 species: Optional[List[str]] = None) -> pd.DataFrame:
    """start/end are dates (inclusive) on run_date; the rest keep the listed values."""
    m = pd.Series(True, index=df.index)
    d = df["run_date"].dt.tz_convert("UTC").dt.date
    if start is not None:
        m &= d >= start
    if end is not None:
        m &= d <= end
    if runs:
        m &= df["run"].astype(str).isin(runs)
    if status:
        m &= df["status"].astype(str).isin(status)
    if qc:
        m &= df["qc"].isin(qc)
    if species:
        m &= df["species_name"].isin(species)
    return df[m]


def _rate(num, den) -> float:
    return float(num) / float(den) if den else float("nan")


def overview(df: pd.DataFrame) -> Dict[str, float]:
    n = len(df)
    qc_known = df["qc"] != NONE
    return {
        "results": n,
        "runs": df["run"].nunique() if n else 0,
        "samples": df["id_alt"].replace("", pd.NA).fillna(df["id"]).nunique() if n else 0,
        "accepted": int(df["accepted"].sum()),
        "rejected": int((~df["accepted"]).sum()),
        "reject_rate": _rate((~df["accepted"]).sum(), n),
        "qc_pass_rate": _rate((df["qc"] == "PASS").sum(), qc_known.sum()),
        "median_depth": float(df["read_depth"].median()) if "read_depth" in df and n else float("nan"),
        "no_run_time": int((df["run_date_source"] == "inspected").sum()),
    }


def over_time(df: pd.DataFrame, period: str = "Month") -> pd.DataFrame:
    """Per period: results, accepted, rejected, qc_fail and the two rates."""
    cols = ["period", "results", "accepted", "rejected", "qc_fail", "qc_known", "reject_rate", "qc_fail_rate"]
    d = df.dropna(subset=["run_date"])
    if d.empty:
        return pd.DataFrame(columns=cols)
    p = d["run_date"].dt.tz_convert(None).dt.to_period(PERIODS[period]).dt.start_time
    g = d.assign(period=p, rejected=~d["accepted"], qc_fail=d["qc"].eq("FAIL"),
                 qc_known=d["qc"].ne(NONE)).groupby("period")
    out = g.agg(results=("accepted", "size"), accepted=("accepted", "sum"), rejected=("rejected", "sum"),
                qc_fail=("qc_fail", "sum"), qc_known=("qc_known", "sum")).reset_index()
    out["reject_rate"] = out["rejected"] / out["results"]
    out["qc_fail_rate"] = (out["qc_fail"] / out["qc_known"]).where(out["qc_known"] > 0)
    return out[cols]


def review_vs_qc(df: pd.DataFrame) -> pd.DataFrame:
    """Counts of review decision (rows) by QC result (columns), with totals."""
    if df.empty:
        return pd.DataFrame()
    t = pd.crosstab(df["status"].astype(str), df["qc"], margins=True, margins_name="Total")
    return t


def disagreements(df: pd.DataFrame) -> Dict[str, pd.DataFrame]:
    """Results where the review went against QC."""
    return {"Rejected although QC passed": df[(~df["accepted"]) & df["qc"].eq("PASS")],
            "Accepted although QC failed": df[df["accepted"] & df["qc"].eq("FAIL")]}


def species_table(df: pd.DataFrame, top: int = 20) -> pd.DataFrame:
    """Per species (top N by count, the rest as 'Other'): results, share, reject and QC-fail rates, median depth."""
    if df.empty:
        return pd.DataFrame(columns=["species", "results", "share", "reject_rate", "qc_fail_rate", "median_depth"])
    counts = df["species_name"].value_counts()
    keep = set(counts.index[:top])
    name = df["species_name"].where(df["species_name"].isin(keep), "Other")
    g = df.assign(species=name, rejected=~df["accepted"], qc_fail=df["qc"].eq("FAIL"),
                  qc_known=df["qc"].ne(NONE)).groupby("species")
    out = g.agg(results=("accepted", "size"), rejected=("rejected", "sum"), qc_fail=("qc_fail", "sum"),
                qc_known=("qc_known", "sum")).reset_index()
    out["median_depth"] = g["read_depth"].median().values if "read_depth" in df else float("nan")
    out["share"] = out["results"] / len(df)
    out["reject_rate"] = out["rejected"] / out["results"]
    out["qc_fail_rate"] = (out["qc_fail"] / out["qc_known"]).where(out["qc_known"] > 0)
    out = out.sort_values("results", ascending=False, kind="stable")
    other = out["species"].eq("Other")
    out = pd.concat([out[~other], out[other]])
    return out[["species", "results", "share", "reject_rate", "qc_fail_rate", "median_depth"]].reset_index(drop=True)


def species_over_time(df: pd.DataFrame, period: str = "Month", top: int = 8) -> pd.DataFrame:
    """Long frame: period, species (top N, rest 'Other'), results."""
    d = df.dropna(subset=["run_date"])
    if d.empty:
        return pd.DataFrame(columns=["period", "species", "results"])
    keep = set(d["species_name"].value_counts().index[:top])
    sp = d["species_name"].where(d["species_name"].isin(keep), "Other")
    p = d["run_date"].dt.tz_convert(None).dt.to_period(PERIODS[period]).dt.start_time
    return d.assign(period=p, species=sp).groupby(["period", "species"]).size().reset_index(name="results")


def split_reasons(v) -> List[str]:
    """A qc_reason value as individual reasons (';' or ',' separated), without
    numbers in brackets, e.g. 'coverage_below_30(22.58)' -> 'coverage_below_30'."""
    s = _clean(v)
    if not s:
        return []
    parts = [re.sub(r"\(.*?\)", "", p).strip(" _") for p in re.split(r"[;,]", s)]
    return [p for p in parts if p]


def qc_reasons(df: pd.DataFrame, top: int = 15) -> pd.DataFrame:
    """Per reason: results it appears in, share of all results, and how many of those were rejected."""
    rows = [(r, acc) for v, acc in zip(df.get("qc_reason", []), df["accepted"]) for r in set(split_reasons(v))]
    if not rows:
        return pd.DataFrame(columns=["reason", "results", "share", "rejected"])
    t = pd.DataFrame(rows, columns=["reason", "accepted"])
    out = t.groupby("reason").agg(results=("accepted", "size"),
                                  rejected=("accepted", lambda s: int((~s).sum()))).reset_index()
    out["share"] = out["results"] / len(df)
    return out.sort_values("results", ascending=False).head(top)[["reason", "results", "share", "rejected"]] \
        .reset_index(drop=True)


def numeric_columns(df: pd.DataFrame) -> List[str]:
    return [c for c in NUMERIC_COLUMNS if c in df.columns and df[c].notna().any()]


def numeric_summary(df: pd.DataFrame, col: str, by: str = "status") -> pd.DataFrame:
    if df.empty or col not in df:
        return pd.DataFrame()
    g = df.groupby(df[by].astype(str))[col]
    out = g.describe(percentiles=[0.1, 0.5, 0.9])
    return out.rename(columns={"50%": "median", "10%": "p10", "90%": "p90"})[
        ["count", "min", "p10", "median", "p90", "max", "mean"]]


def run_table(df: pd.DataFrame) -> pd.DataFrame:
    """One row per run: date, results, accepted, reject and QC-pass rates, median depth, main species."""
    cols = ["run", "workflow_alt", "run_date", "results", "accepted", "reject_rate", "qc_pass_rate",
            "median_depth", "main_species"]
    if df.empty:
        return pd.DataFrame(columns=cols)
    d = df.assign(qc_pass=df["qc"].eq("PASS"), qc_known=df["qc"].ne(NONE))
    g = d.groupby(["run", "workflow_alt"], dropna=False)
    out = g.agg(run_date=("run_date", "max"), results=("accepted", "size"), accepted=("accepted", "sum"),
                qc_pass=("qc_pass", "sum"), qc_known=("qc_known", "sum"),
                median_depth=("read_depth", "median") if "read_depth" in d else ("accepted", "size"),
                main_species=("species_name", lambda s: s.value_counts().index[0])).reset_index()
    out["reject_rate"] = 1 - out["accepted"] / out["results"]
    out["qc_pass_rate"] = (out["qc_pass"] / out["qc_known"]).where(out["qc_known"] > 0)
    return out.sort_values("run_date", ascending=False)[cols].reset_index(drop=True)


def reviewer_table(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty or "inspected_by" not in df:
        return pd.DataFrame(columns=["reviewer", "results", "reject_rate", "last_review"])
    g = df.groupby(df["inspected_by"].map(_clean).replace("", NONE))
    out = g.agg(results=("accepted", "size"), accepted=("accepted", "sum"),
                last_review=("inspected_at", "max")).reset_index().rename(columns={"inspected_by": "reviewer"})
    out["reject_rate"] = 1 - out["accepted"] / out["results"]
    return out.sort_values("results", ascending=False)[["reviewer", "results", "reject_rate", "last_review"]] \
        .reset_index(drop=True)
