import pandas as pd
import pytest

from dashboard.samplesheet import core

NOW = pd.Timestamp("2026-12-19T12:00:00Z")


def bs_path(i, run="BS1", ts=100, r="R1"):
    return f"s3://res/data/id={i}/workflow=basespace/run={run}/file={i}_{r}.fastq.gz/timestamp={ts}/{i}_{r}.fastq.gz"


def meta_rows():
    rows = []
    for i in ("S1", "S2", "S3", "S4"):
        for r in ("R1", "R2"):
            rows.append(dict(id=i, id_alt=i, workflow_alt="basespace", run="BS1", file=f"{i}_{r}.fastq.gz",
                             timestamp=100, current=bs_path(i, r=r)))
    # S4 was requeued: generation 200 supersedes 100
    for r in ("R1", "R2"):
        rows.append(dict(id="S4", id_alt="S4", workflow_alt="basespace", run="BS1", file=f"S4_{r}.fastq.gz",
                         timestamp=200, current=bs_path("S4", ts=200, r=r)))
    # phoenix run P1 used S1's BaseSpace reads (reference row)
    rows.append(dict(id="S1", id_alt="S1", workflow_alt="phoenix", run="P1", file="S1_R1.fastq.gz",
                     timestamp=150, current=bs_path("S1")))
    # an older phoenix run of S3 copied its own reads (pre-BaseSpace): matched by ID only
    rows.append(dict(id="S3-WA-R0", id_alt="S3", workflow_alt="phoenix", run="P0", file="S3_R1.fastq.gz",
                     timestamp=50, current="s3://res/data/id=S3-WA-R0/workflow=phoenix/run=P0/x"))
    return pd.DataFrame(rows)


def test_read_sets_keep_newest_generation_and_join_samplesheet():
    ss = pd.DataFrame([dict(run="BS1", id="S2", timestamp=100, project="ARLN", sample_name="S2", description="d")])
    sets = core.read_sets(meta_rows(), ss)
    assert sorted(sets["id"]) == ["S1", "S2", "S3", "S4"]
    s4 = sets.set_index("id").loc["S4"]
    assert s4["timestamp"] == 200 and s4["fastq_2"] == bs_path("S4", ts=200, r="R2")
    assert sets.set_index("id").loc["S2", "project"] == "ARLN"


def test_status_analyzed_launched_excluded_ready():
    meta = meta_rows()
    sets = core.read_sets(meta)
    launches = pd.DataFrame([dict(launch_id="L1", workflow="phoenix", fastq_1=bs_path("S2"), fastq_2=bs_path("S2", r="R2"))])
    excl = pd.DataFrame([
        dict(id_alt="S4", run="", workflow="", reason="contaminated", active=True, until=None, excluded_at=NOW),
        dict(id_alt="S2", run="BS1", workflow="vaper", reason="not for vaper", active=True, until=None, excluded_at=NOW),
        dict(id_alt="S1", run="", workflow="", reason="expired", active=True, until=NOW - pd.Timedelta(days=1), excluded_at=NOW),
        dict(id_alt="S3", run="", workflow="", reason="lifted", active=False, until=None, excluded_at=NOW),
    ])
    st = core.build_status(sets, meta, launches, excl, "phoenix", now=NOW).set_index("id")
    assert st.loc["S1", "status"] == "analyzed" and st.loc["S1", "analyzed_in"] == "P1"   # expired exclusion ignored
    assert st.loc["S2", "status"] == "launched"                                          # vaper-only exclusion ignored
    assert st.loc["S3", "status"] == "analyzed" and "P0 (by ID)" in st.loc["S3", "analyzed_in"]
    assert st.loc["S4", "status"] == "excluded" and st.loc["S4", "exclusion"] == "contaminated"

    st = core.build_status(sets, meta, launches, excl, "phoenix", match_by_id=False, now=NOW).set_index("id")
    assert st.loc["S3", "status"] == "ready"

    st = core.build_status(sets, meta, None, excl, "vaper", now=NOW).set_index("id")
    assert st.loc["S2", "status"] == "excluded" and st.loc["S1", "status"] == "ready"


def test_manifest_and_rows():
    sets = core.read_sets(meta_rows())
    sel = sets[sets["id"].isin(["S1", "S2"])]
    text = core.manifest_csv(sel)
    assert text.splitlines()[0] == "sample,fastq_1,fastq_2"
    assert f"S1,{bs_path('S1')},{bs_path('S1', r='R2')}" in text

    dup = pd.concat([sel, sel.assign(run="BS2")])
    with pytest.raises(core.SamplesheetError, match="more than one run"):
        core.manifest_csv(dup)
    with pytest.raises(core.SamplesheetError):
        core.manifest_csv(sel.iloc[0:0])

    lr = core.launch_rows(sel, "phoenix", "me", "L9", samplesheet="s3://prod/x.csv", now=NOW)
    assert list(lr["launch_id"].unique()) == ["L9"] and len(lr) == 2

    ex = core.exclusion_rows(sel, "bad library", "me", this_run_only=False, workflow="phoenix", now=NOW)
    assert set(ex["run"]) == {""} and set(ex["workflow"]) == {"phoenix"}
    with pytest.raises(ValueError, match="reason"):
        core.exclusion_rows(sel, " ", "me", True)
    lifted = core.lift_rows(ex, "you", now=NOW)
    assert not lifted["active"].any() and set(lifted["lifted_by"]) == {"you"}


def test_tables_accept_rows(tmp_path):
    from shared import data_processing as dp, io_ops
    sets = core.read_sets(meta_rows())
    sel = sets[sets["id"].isin(["S1", "S2"])]
    io_ops.write_delta(core.launch_rows(sel, "phoenix", "me", "L1", now=NOW), str(tmp_path / "l"),
                       key_cols=dp.LAUNCH_TABLE_MERGE_KEYS, partition_by=dp.LAUNCH_TABLE_PARTITIONS, table="launches")
    ex = core.exclusion_rows(sel, "why", "me", True, now=NOW)
    uri = str(tmp_path / "e")
    io_ops.write_delta(ex, uri, key_cols=dp.EXCLUSION_TABLE_MERGE_KEYS, partition_by=dp.EXCLUSION_TABLE_PARTITIONS,
                       table="exclusions")
    io_ops.write_delta(core.lift_rows(ex, "you", now=NOW), uri, key_cols=dp.EXCLUSION_TABLE_MERGE_KEYS,
                       partition_by=dp.EXCLUSION_TABLE_PARTITIONS, table="exclusions")
    back = io_ops.read_delta_as_pandas(uri)
    assert len(back) == 2 and not back["active"].any()


def test_pipeline_workflows_hide_basespace():
    wfs = core.pipeline_workflows("schemes")
    assert "basespace" not in wfs and "phoenix" in wfs


# ---------------------------------------------------------------------------
# Headless page test against a mock S3 server
# ---------------------------------------------------------------------------
@pytest.fixture(scope="module")
def env():
    pytest.importorskip("moto.server")
    pytest.importorskip("flask")
    import os
    import boto3
    import dash_env as E
    from shared import data_processing as dp, io_ops
    restore = E.activate()
    cwd = os.getcwd()
    srv = E.start_server()
    s3 = boto3.client("s3")
    for b in ("prod", "res"):
        s3.create_bucket(Bucket=b)
    rows = []
    for _, r in meta_rows().iterrows():
        d = r.to_dict()
        wf = d.pop("workflow_alt")
        d.update(workflow=wf, type="raw_reads", reportable=wf != "basespace",
                 origin=d["current"] if wf != "basespace" else f"basespace://main/{d['id']}/{d['timestamp']}/{d['file']}")
        rows.append(dp.standardize_data(d, dp.FILES_TABLE_KEYS) | {"id_alt": r["id_alt"]})
    io_ops.write_delta(dp.clean_dataframe(pd.DataFrame(rows)), "s3://res/tables/metadata",
                       key_cols=dp.FILES_TABLE_MERGE_KEYS, partition_by=dp.FILES_TABLE_PARTITIONS,
                       table="metadata", update_cols=[])
    yield E
    srv.stop()
    os.chdir(cwd)
    restore()


def _btn(at, label):
    return next(b for b in at.button if b.label == label)


def test_page_build_samplesheet_then_exclude_then_lift(env):
    from dashboard.samplesheet import ui
    ui.load.clear()
    at = env.app_test("samplesheet.py").run()
    at.selectbox(key="ssb_workflow").select("phoenix").run()
    at.toggle(key="ssb_match_by_id").set_value(False).run()
    assert not at.exception
    labels = [t.label for t in at.tabs]
    assert labels[0] == "Ready to run (3)" and labels[1] == "Already run (1)"

    # Build a samplesheet from everything ready, saved to the prod bucket
    _btn(at, "Select all shown").click().run()
    at.button(key="ssb_ready_create").click().run()
    assert not at.exception
    launches = core.io_ops.read_delta_as_pandas("s3://res/tables/launches/")
    assert sorted(launches["id"]) == ["S2", "S3", "S4"]
    saved = launches["samplesheet"].iloc[0]
    import boto3
    from shared.aws_ops import parse_uri
    b, k = parse_uri(saved)
    body = boto3.client("s3").get_object(Bucket=b, Key=k)["Body"].read().decode()
    assert body.startswith("sample,fastq_1,fastq_2") and "timestamp=200" in body       # S4's requeued reads
    assert [t.label for t in at.tabs][:2] == ["Ready to run (0)", "Already run (4)"]

    # Exclude S1 everywhere from the Already run tab, then lift it
    at.text_input(key="ssb_search").input("S1").run()
    _btn_done = [b for b in at.button if b.key == "ssb_done_selall"][0]
    _btn_done.click().run()
    at.text_input(key="ssb_done_reason").input("failed QC twice").run()
    at.radio(key="ssb_done_srun").set_value("Every run of this sample").run()
    at.button(key="ssb_done_excl").click().run()
    assert not at.exception
    ex = core.io_ops.read_delta_as_pandas("s3://res/tables/exclusions/")
    assert ex.iloc[0]["id_alt"] == "S1" and ex.iloc[0]["run"] == "" and ex.iloc[0]["active"]
    assert [t.label for t in at.tabs][2] == "Excluded (1)"

    at.button(key="ssb_excl_selall").click().run()
    at.button(key="ssb_lift").click().run()
    assert not at.exception
    ex = core.io_ops.read_delta_as_pandas("s3://res/tables/exclusions/")
    assert not ex.iloc[0]["active"] and ex.iloc[0]["lifted_by"] == "tester"
