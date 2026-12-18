"""Shared (run-level) files stay queued while samples need them; gaps are filled from earlier reviews."""
import pytest

pytest.importorskip("moto.server")
pytest.importorskip("flask")

RUN = "WA-SH798-260528"
S = [f"2026JQ-00{n}-WA-SH798-260528" for n in range(101, 107)]


@pytest.fixture()
def env():
    import os
    import dash_env as E
    restore = E.activate()
    cwd = os.getcwd()
    srv = E.start_server()
    E.seed()
    yield E
    srv.stop()
    os.chdir(cwd)
    restore()


def _btn(at, label):
    return next(b for b in at.button if b.label == label)


def _meta():
    from deltalake import DeltaTable
    return DeltaTable("s3://res/tables/metadata").to_pandas(filters=[("workflow_alt", "=", "phoenix")])


def _set_inspected(files):
    """Mark files inspected as if an earlier review had done it."""
    import pandas as pd
    from shared import io_ops, data_processing as dp
    m = _meta()
    m = m[m["file"].isin(files)].copy()
    m["inspected"] = True
    m["inspected_by"] = "earlier"
    m["inspected_at"] = pd.Timestamp("2026-12-01", tz="UTC")
    io_ops.write_delta(m, "s3://res/tables/metadata", key_cols=dp.FILES_TABLE_MERGE_KEYS,
                       partition_by=dp.FILES_TABLE_PARTITIONS, table="metadata",
                       update_cols=dp.FILES_TABLE_DASHBOARD_UPDATE_COLS)


def _open(env, workflow="phoenix"):
    at = env.app_test("inspect.py").run()
    at.selectbox(key="inspect_workflow_select").select(workflow).run()
    _btn(at, "Check Queue").click().run()
    assert not at.exception, [e.value for e in at.exception]
    return at


def test_shared_files_stay_while_a_left_out_sample_waits(env):
    at = _open(env)
    q = at.session_state["df_queue"].reset_index(drop=True)
    mask = [not str(f).startswith(S[5]) for f in q["file"]]          # leave the last sample out
    at.session_state["queue_selected_mask"] = mask
    at.toggle(key="queue_pick").set_value(True).run()
    _btn(at, "Rebuild results with selection").click().run()
    assert len(at.session_state["review_base"]) == 5
    _btn(at, "Submit").click().run()
    assert any("stay in the queue" in i.value for i in at.info)
    _btn(at, "Confirm submission").click().run()
    assert not at.exception
    m = _meta()
    waiting = sorted(m.loc[~m["inspected"], "file"])
    assert "Phoenix_Summary.tsv" in waiting and "multiqc_report.html" in waiting
    assert all(f.startswith(S[5]) for f in waiting if f not in ("Phoenix_Summary.tsv", "multiqc_report.html"))


def test_shared_files_already_inspected_are_returned(env):
    _set_inspected(["Phoenix_Summary.tsv", "multiqc_report.html"])
    at = _open(env)
    assert any("Returned 2 shared file(s)" in w for w in at.session_state["warning_messages"])
    b = at.session_state["review_base"]
    assert b["summary"].notna().all() and b["read_depth"].notna().all()   # summary values merged again
    assert not _meta().set_index("file").loc["Phoenix_Summary.tsv", "inspected"]


def test_reviewed_reads_are_derived_and_marked(env):
    _set_inspected([f"{S[0]}_R1.fastq.gz"])
    at = _open(env)
    b = at.session_state["review_base"].set_index("id")
    assert b.loc[S[0], "_derived"] == "raw_reads"
    assert list(b.loc[S[0], "raw_reads"])[0].endswith(f"{S[0]}_R1.fastq.gz")
    assert b.loc[S[1], "_derived"] == ""
    assert any("Filled 1 missing file type" in w for w in at.session_state["warning_messages"])


def test_derived_file_missing_from_bucket_is_left_blank(env):
    import boto3
    _set_inspected([f"{S[0]}_R1.fastq.gz"])
    key = f"data/id={S[0]}/workflow=phoenix/run={RUN}/file={S[0]}_R1.fastq.gz/timestamp=100/{S[0]}_R1.fastq.gz"
    boto3.client("s3").delete_object(Bucket="res", Key=key)
    at = _open(env)
    b = at.session_state["review_base"].set_index("id")
    assert b.loc[S[0], "_derived"] == ""
    assert any("missing from the bucket" in w for w in at.session_state["warning_messages"])
