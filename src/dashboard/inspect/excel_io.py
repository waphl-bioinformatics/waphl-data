"""
Excel review round-trip for the inspect page.

Download: one row per result, a `decision` column (accept / reject / blank,
pre-filled from the current decisions) with a dropdown, every other column
locked, and a hidden `_meta` sheet recording the workflow and which results
were in the queue.

Upload: rows are matched to the current results by id / id_alt / run /
reference. Only `decision` is read; anything else typed into the sheet is
ignored. The caller previews the outcome and then applies it to the table;
submitting is still done with the normal Submit button.
"""
from __future__ import annotations

import io
from datetime import datetime, timezone

import numpy as np
import pandas as pd
from openpyxl import Workbook, load_workbook
from openpyxl.styles import Font, PatternFill, Protection
from openpyxl.utils import get_column_letter
from openpyxl.worksheet.datavalidation import DataValidation

KEY_COLS = ["id", "id_alt", "run", "reference"]     # matching keys
SHEET_KEY_COLS = ["id_alt", "id", "run", "reference"]  # same keys, sample name first in the sheet
DECISIONS = ("accept", "reject")
SHEET = "Review"
META = "_meta"


def _text(v):
    if isinstance(v, (list, tuple, np.ndarray)):
        return "\n".join(str(x) for x in v)
    if v is None or (isinstance(v, float) and np.isnan(v)) or v is pd.NA:
        return None
    return v.item() if hasattr(v, "item") else v


def build_workbook(base: pd.DataFrame, decisions: pd.DataFrame, workflow: str, signature: str,
                   summary_cols, file_cols) -> bytes:
    wb = Workbook()
    ws = wb.active
    ws.title = SHEET

    cols = ["decision"] + SHEET_KEY_COLS + (["qc"] if base["_qc"].ne("").any() else []) \
        + [c for c in summary_cols if c in base.columns and c != "id"] + [c for c in file_cols if c in base.columns]
    ws.append(cols)
    for c in ws[1]:
        c.font = Font(bold=True)
        c.fill = PatternFill("solid", fgColor="DDEBF7")

    for i in base.index:
        d = decisions.loc[i]
        dec = "accept" if d["accept"] and not d["reject"] else ("reject" if d["reject"] and not d["accept"] else None)
        row = [dec]
        for c in cols[1:]:
            row.append(_text(base.at[i, "_qc"] if c == "qc" else base.at[i, c]))
        ws.append(row)

    n = ws.max_row
    dv = DataValidation(type="list", formula1='"accept,reject"', allow_blank=True,
                        showErrorMessage=True, errorTitle="Decision",
                        error="Choose accept or reject, or leave blank to send the result back to the queue.")
    ws.add_data_validation(dv)
    dv.add(f"A2:A{max(n, 2)}")
    for r in range(2, n + 1):
        ws.cell(row=r, column=1).protection = Protection(locked=False)
    ws.protection.sheet = True          # no password: prevents accidental edits only
    ws.protection.autoFilter = False
    ws.protection.sort = False
    ws.auto_filter.ref = f"A1:{get_column_letter(len(cols))}{n}"
    ws.freeze_panes = "C2"
    for j, c in enumerate(cols, 1):
        width = max(len(str(c)), *(len(str(ws.cell(row=r, column=j).value or "")) for r in range(2, min(n, 200) + 1)))
        ws.column_dimensions[get_column_letter(j)].width = min(max(width + 2, 10), 60)

    meta = wb.create_sheet(META)
    meta.append(["workflow", workflow])
    meta.append(["queue_signature", signature])
    meta.append(["generated_at", datetime.now(timezone.utc).isoformat(timespec="seconds")])
    meta.append(["rows", len(base)])
    meta.sheet_state = "hidden"

    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def parse_upload(data: bytes, base: pd.DataFrame, workflow: str, signature: str) -> dict:
    """Match an uploaded review file to the current results.

    Returns {"changes": {row: "accept"|"reject"|""}, "problems": [..],
             "warnings": [..], "counts": {...}}; nothing is applied here.
    """
    out = {"changes": {}, "problems": [], "warnings": [], "counts": {}}
    try:
        wb = load_workbook(io.BytesIO(data), data_only=True)
    except Exception as e:
        out["problems"].append(f"Not a readable .xlsx file ({e}).")
        return out
    if SHEET not in wb.sheetnames:
        out["problems"].append(f"No '{SHEET}' sheet: this isn't a file downloaded from this page.")
        return out

    meta = {}
    if META in wb.sheetnames:
        meta = {r[0]: r[1] for r in wb[META].iter_rows(values_only=True) if r and r[0]}
    if meta.get("workflow") and meta["workflow"] != workflow:
        out["problems"].append(f"This file is for workflow '{meta['workflow']}', not '{workflow}'.")
        return out
    if meta.get("queue_signature") and meta["queue_signature"] != signature:
        out["warnings"].append("The queue has changed since this file was downloaded; rows are matched "
                               "by sample, and rows no longer in the queue are skipped.")

    rows = list(wb[SHEET].iter_rows(values_only=True))
    if not rows:
        out["problems"].append("The sheet is empty.")
        return out
    header = [str(h).strip() if h is not None else "" for h in rows[0]]
    missing = [c for c in ["decision"] + KEY_COLS[:3] if c not in header]
    if missing:
        out["problems"].append(f"Missing column(s): {', '.join(missing)}.")
        return out
    up = pd.DataFrame(rows[1:], columns=header)

    def key(df):
        return df.reindex(columns=KEY_COLS).fillna("").astype(str).apply(lambda s: s.str.strip()).agg("|".join, axis=1)

    lookup = {}
    for r, k in key(base).items():
        lookup.setdefault(k, []).append(r)

    not_found, invalid, ambiguous = [], [], []
    for i, (k, raw) in enumerate(zip(key(up), up["decision"]), start=2):
        val = "" if raw is None or (isinstance(raw, float) and np.isnan(raw)) else str(raw).strip().lower()
        if val not in ("", *DECISIONS):
            invalid.append(f"row {i}: '{raw}'")
            continue
        hits = lookup.get(k, [])
        if not hits:
            not_found.append(f"row {i}: {k.replace('|', ' / ')}")
        elif len(hits) > 1:
            ambiguous.append(f"row {i}: {k.replace('|', ' / ')}")
        else:
            out["changes"][hits[0]] = val

    if invalid:
        out["problems"].append(f"{len(invalid)} invalid decision value(s), skipped: " + "; ".join(invalid[:10]))
    if not_found:
        out["warnings"].append(f"{len(not_found)} row(s) not in the current queue, skipped: " + "; ".join(not_found[:10]))
    if ambiguous:
        out["problems"].append(f"{len(ambiguous)} row(s) match more than one result, skipped: " + "; ".join(ambiguous[:10]))
    vals = pd.Series(list(out["changes"].values()), dtype=str)
    out["counts"] = {"accept": int((vals == "accept").sum()), "reject": int((vals == "reject").sum()),
                     "blank": int((vals == "").sum()), "matched": len(out["changes"]),
                     "in_file": len(up)}
    return out
