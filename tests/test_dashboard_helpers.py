import io
import types

import numpy as np
import pandas as pd
from openpyxl import load_workbook

from dashboard import utils
from dashboard.inspect import excel_io
from dashboard.transfer.prod2res.core import summarize_log


def _base():
    b = pd.DataFrame({
        "id": ["S1-RUN", "S1-RUN", "S2-RUN"], "id_alt": ["S1", "S1", "S2"], "run": ["R1"] * 3,
        "reference": ["Flu A H1", "Flu A N1", ""], "_qc": ["pass", "fail", "pass"],
        "qc_status": ["PASS", "FAIL", "PASS"], "read_depth": [100.5, 12.0, 80.0],
        "assembly": [["s3://b/S1_H1.fa.gz"], ["s3://b/S1_N1.fa.gz"], np.nan],
        "accept": [True, False, True], "reject": [False, True, False],
    })
    b.index = pd.RangeIndex(3, name="_row")
    return b


def _roundtrip(edit, workflow="vaper", signature="sig"):
    b = _base()
    data = excel_io.build_workbook(b, b[["accept", "reject"]], "vaper", "sig", ["qc_status", "read_depth"], ["assembly"])
    wb = load_workbook(io.BytesIO(data))
    edit(wb["Review"])
    buf = io.BytesIO()
    wb.save(buf)
    return excel_io.parse_upload(buf.getvalue(), b, workflow, signature)


def test_workbook_layout():
    b = _base()
    wb = load_workbook(io.BytesIO(excel_io.build_workbook(b, b[["accept", "reject"]], "vaper", "sig",
                                                          ["qc_status"], ["assembly"])))
    ws = wb["Review"]
    assert [c.value for c in ws[1]][:5] == ["decision", "id_alt", "id", "run", "reference"]
    assert [ws.cell(row=r, column=1).value for r in (2, 3, 4)] == ["accept", "reject", "accept"]
    assert ws.protection.sheet and not ws["A2"].protection.locked
    assert wb["_meta"].sheet_state == "hidden"


def test_upload_decisions_blank_and_unknown_rows():
    def edit(ws):
        ws["A2"] = "reject"
        ws["A4"] = None                      # blank -> back to queue
        ws["F2"] = "typed over a locked column"
        ws.append(["accept", "S9", "S9-RUN", "R1", ""])
    out = _roundtrip(edit)
    assert out["changes"] == {0: "reject", 1: "reject", 2: ""}
    assert out["counts"]["blank"] == 1 and not out["problems"]
    assert any("not in the current queue" in w for w in out["warnings"])


def test_upload_rejects_invalid_values_and_other_workflows():
    out = _roundtrip(lambda ws: ws.__setitem__("A2", "maybe"))
    assert any("invalid decision" in p for p in out["problems"]) and 0 not in out["changes"]
    assert _roundtrip(lambda ws: None, workflow="phoenix")["problems"]
    assert any("changed since" in w for w in _roundtrip(lambda ws: None, signature="other")["warnings"])


def test_summarize_gather_log():
    assert summarize_log("Wrote 22 rows to Delta: x\nEnqueuing 7 jobs to SQS") == \
        {"files_recorded": 22, "copies_queued": 7, "already_present": False}
    assert summarize_log("Wrote 5 rows to Delta: x\nAll files already exist at the destination. Nothing to transfer.") == \
        {"files_recorded": 5, "copies_queued": 0, "already_present": True}


def test_connect_user(monkeypatch):
    fake = types.SimpleNamespace(context=types.SimpleNamespace(
        headers={"Rstudio-Connect-Credentials": '{"user": "jdoe", "groups": []}'}))
    monkeypatch.setattr(utils, "st", fake)
    assert utils.connect_user() == "jdoe"
    monkeypatch.setattr(utils, "st", types.SimpleNamespace(context=types.SimpleNamespace(headers={})))
    assert utils.connect_user() is None
