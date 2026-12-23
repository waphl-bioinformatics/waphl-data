"""Run Queue: queue state, workflows-run column, launching (manifest + Seqera), and the page itself."""
import io
import json
import os

import pandas as pd
import pytest

from dashboard.samplesheet import core
from shared import seqera

NOW = pd.Timestamp("2026-12-21T12:00:00Z")


def bs_path(i, run="BS1", ts=100, r="R1"):
    return f"s3://res/data/id={i}/workflow=basespace/run={run}/file={i}_{r}.fastq.gz/timestamp={ts}/{i}_{r}.fastq.gz"


def reads():
    rows = []
    for i in ("S1", "S2", "S3"):
        for r in ("R1", "R2"):
            rows.append(dict(id=i, id_alt=i, workflow_alt="basespace", run="BS1", file=f"{i}_{r}.fastq.gz",
                             timestamp=100, current=bs_path(i, r=r)))
    for r in ("R1", "R2"):                                 # S3 requeued: generation 200 supersedes 100
        rows.append(dict(id="S3", id_alt="S3", workflow_alt="basespace", run="BS1", file=f"S3_{r}.fastq.gz",
                         timestamp=200, current=bs_path("S3", ts=200, r=r)))
    return pd.DataFrame(rows)


def test_new_read_sets_are_queued_and_queue_changes_apply():
    sets = core.read_sets(reads())
    assert sorted(sets["id"]) == ["S1", "S2", "S3"] and sets.set_index("id").loc["S3", "timestamp"] == 200

    st = core.build_status(sets, None, {}).set_index("id")
    assert st["queued"].all()                                                    # nothing recorded: queued

    out = core.queue_rows(sets[sets["id"] == "S1"], False, "me", reason="bad library", now=NOW)
    back = core.queue_rows(sets[sets["id"] == "S1"], True, "you", now=NOW + pd.Timedelta(hours=1))
    st = core.build_status(sets, out, {}).set_index("id")
    assert not st.loc["S1", "queued"] and "removed by me 2026-12-21: bad library" == st.loc["S1", "last_change"]
    st = core.build_status(sets, pd.concat([out, back]), {}).set_index("id")
    assert st.loc["S1", "queued"] and st.loc["S1", "last_change"].startswith("added by you")

    # Removing the old generation of S3 doesn't touch the new one.
    old = core.queue_rows(pd.DataFrame([dict(id="S3", run="BS1", timestamp=100, id_alt="S3")]), False, "me", now=NOW)
    assert core.build_status(sets, old, {}).set_index("id").loc["S3", "queued"]

    assert sorted(core.runs_rows(sets, ["BS1"])["id"]) == ["S1", "S2", "S3"]


def test_workflows_run_from_metadata_and_results():
    meta = pd.DataFrame([dict(id_alt="S1", workflow_alt="phoenix"), dict(id_alt="S1", workflow_alt="basespace"),
                         dict(id_alt="S2", workflow_alt="theiaprok"), dict(id_alt="", workflow_alt="phoenix")])
    res = pd.DataFrame([dict(id_alt="S1", workflow_alt="vaper"), dict(id_alt="S1", workflow_alt="phoenix")])
    wf = core.workflows_by_sample(meta, res, pd.DataFrame())
    assert wf == {"S1": ["phoenix", "vaper"], "S2": ["theiaprok"]}
    st = core.build_status(core.read_sets(reads()), None, wf).set_index("id")
    assert st.loc["S1", "workflows_run"] == "phoenix, vaper" and st.loc["S3", "workflows_run"] == ""


class FakeS3:
    def __init__(self, existing=()):
        self.objects = {k: b"" for k in existing}

    def list_objects_v2(self, Bucket, Prefix, MaxKeys=1000):
        n = sum(1 for k in self.objects if k.startswith(f"{Bucket}/{Prefix}"))
        return {"KeyCount": min(n, MaxKeys)}

    def put_object(self, Bucket, Key, Body, **kw):
        self.objects[f"{Bucket}/{Key}"] = Body

    def delete_object(self, Bucket, Key):
        self.objects.pop(f"{Bucket}/{Key}", None)


class FakeClient:
    def __init__(self, fail=False):
        self.fail, self.prepared = fail, None

    def prepare(self, cfg, *, manifest, outdir, run_name):
        self.prepared = dict(manifest=manifest, outdir=outdir, run_name=run_name)
        return {"runName": run_name}

    def launch(self, body):
        if self.fail:
            raise seqera.SeqeraError("Seqera POST /workflow/launch -> 400: nope")
        return "wf-1"


def test_launch_writes_manifest_records_and_dequeues(monkeypatch):
    written = {}
    monkeypatch.setattr(core, "write_launches", lambda b, rows: written.update(launches=rows))
    monkeypatch.setattr(core, "write_queue", lambda b, rows: written.update(queue=rows))
    sets = core.read_sets(reads())
    sel = sets[sets["id"].isin(["S1", "S3"])]
    s3, client = FakeS3(), FakeClient()

    out = core.launch(sel, workflow="phoenix", workflow_run="phoenix_20261221-1500", prod_bucket="prod",
                      res_bucket="res", user="me", s3=s3, seqera=client, cfg={})
    key = "prod/workflow/phoenix/runs/phoenix_20261221-1500/manifest.csv"
    manifest = pd.read_csv(io.BytesIO(s3.objects[key]))
    assert list(manifest.columns) == ["sample", "fastq_1", "fastq_2"]
    assert bs_path("S3", ts=200) in set(manifest["fastq_1"])                   # newest generation's reads
    assert client.prepared["outdir"] == "s3://prod/workflow/phoenix/runs/phoenix_20261221-1500"
    assert out["seqera_workflow_id"] == "wf-1"
    assert set(written["launches"]["workflow_run"]) == {"phoenix_20261221-1500"}
    assert not written["queue"]["queued"].any() and set(written["queue"]["id"]) == {"S1", "S3"}

    with pytest.raises(core.SamplesheetError, match="already exists"):           # run folder taken
        core.launch(sel, workflow="phoenix", workflow_run="phoenix_20261221-1500", prod_bucket="prod",
                    res_bucket="res", user="me", s3=s3, seqera=client, cfg={})


def test_failed_launch_leaves_nothing_behind(monkeypatch):
    written = {}
    monkeypatch.setattr(core, "write_launches", lambda b, rows: written.update(launches=rows))
    monkeypatch.setattr(core, "write_queue", lambda b, rows: written.update(queue=rows))
    sel = core.read_sets(reads()).head(1)
    s3 = FakeS3()
    with pytest.raises(seqera.SeqeraError):
        core.launch(sel, workflow="phoenix", workflow_run="phoenix_x", prod_bucket="prod", res_bucket="res",
                    user="me", s3=s3, seqera=FakeClient(fail=True), cfg={})
    assert s3.objects == {} and written == {}                                   # manifest removed, nothing recorded

    out = core.launch(sel, workflow="phoenix", workflow_run="phoenix_x", prod_bucket="prod", res_bucket="res",
                      user="me", s3=s3, seqera=None)                            # manifest only
    assert out["seqera_workflow_id"] is None and written["queue"]["reason"].iloc[0].startswith("manifest for")
    with pytest.raises(seqera.SeqeraError, match="lowercase"):
        core.launch(sel, workflow="phoenix", workflow_run="Phoenix X", prod_bucket="prod", res_bucket="res",
                    user="me", s3=s3, seqera=None)


def test_tables_accept_rows(tmp_path):
    from shared import data_processing as dp, io_ops
    sel = core.read_sets(reads()).head(2)
    io_ops.write_delta(core.launch_rows(sel, workflow="phoenix", workflow_run="r1", manifest="s3://m", user="me",
                                        launch_id="L1", seqera_workflow_id="wf", now=NOW),
                       str(tmp_path / "l"), key_cols=dp.LAUNCH_TABLE_MERGE_KEYS,
                       partition_by=dp.LAUNCH_TABLE_PARTITIONS, table="launches")
    q = str(tmp_path / "q")
    io_ops.write_delta(core.queue_rows(sel, False, "me", now=NOW), q, key_cols=dp.QUEUE_TABLE_MERGE_KEYS,
                       partition_by=dp.QUEUE_TABLE_PARTITIONS, table="queue")
    io_ops.write_delta(core.queue_rows(sel, True, "you", now=NOW), q, key_cols=dp.QUEUE_TABLE_MERGE_KEYS,
                       partition_by=dp.QUEUE_TABLE_PARTITIONS, table="queue")
    back = io_ops.read_delta_as_pandas(q)
    assert len(back) == 2 and back["queued"].all() and set(back["changed_by"]) == {"you"}


# ---------------------------------------------------------------------------
# Headless page test against a mock S3 server and a fake Seqera
# ---------------------------------------------------------------------------
@pytest.fixture(scope="module")
def env(tmp_path_factory):
    pytest.importorskip("moto.server")
    pytest.importorskip("flask")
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
    for _, r in reads().iterrows():
        d = r.to_dict()
        d.pop("workflow_alt")
        d.update(workflow="basespace", type="raw_reads", reportable=False,
                 origin=f"basespace://main/{d['id']}/{d['timestamp']}/{d['file']}")
        rows.append(dp.standardize_data(d, dp.FILES_TABLE_KEYS) | {"id_alt": r["id_alt"]})
    rows.append(dp.standardize_data(dict(id="S1", workflow="phoenix", run="P0", file="S1_report.txt", timestamp=50,
                                         reportable=True, type="summary", origin="s3://prod/x", current="s3://res/y"),
                                    dp.FILES_TABLE_KEYS))
    io_ops.write_delta(dp.clean_dataframe(pd.DataFrame(rows)), "s3://res/tables/metadata",
                       key_cols=dp.FILES_TABLE_MERGE_KEYS, partition_by=dp.FILES_TABLE_PARTITIONS,
                       table="metadata", update_cols=[])
    configs = tmp_path_factory.mktemp("configs")
    (configs / "phoenix").mkdir()
    (configs / "phoenix" / "launch.json").write_text(json.dumps({"launchpad": "phoenix"}))
    yield E, configs
    srv.stop()
    os.chdir(cwd)
    restore()


def _tabs(at):
    return [t.label for t in at.tabs]


def test_page_launch_remove_and_put_back(env, monkeypatch):
    E, configs = env
    from dashboard.samplesheet import ui
    from test_seqera import FakeSeqera
    import boto3

    http = FakeSeqera()
    monkeypatch.setattr(seqera, "CONFIG_DIR", configs)
    monkeypatch.setattr(seqera.Seqera, "from_config",
                        classmethod(lambda cls, session=None: cls("TOKEN", "https://api.cloud.seqera.io", "123", session=http)))
    ui.load.clear()
    at = E.app_test("samplesheet.py").run()
    assert not at.exception
    assert _tabs(at) == ["In queue (3)", "Not in queue (0)"]

    # Launch S1 and S2 on Seqera
    at.text_input(key="rq_search").input("S").run()
    at.button(key="rq_q_selall").click().run()
    at.text_input(key="rq_run_name_phoenix").input("phoenix_test-1").run()
    at.button(key="rq_launch").click().run()
    assert not at.exception, at.exception
    assert http.launched and '"outdir": "s3://prod/workflow/phoenix/runs/phoenix_test-1"' in \
        http.launched[0]["paramsText"]                     # the Launchpad's YAML parameters, merged as text
    body = boto3.client("s3").get_object(Bucket="prod", Key="workflow/phoenix/runs/phoenix_test-1/manifest.csv")["Body"].read()
    assert body.decode().startswith("sample,fastq_1,fastq_2") and "timestamp=200" in body.decode()
    assert _tabs(at) == ["In queue (0)", "Not in queue (3)"]

    # Put the whole BaseSpace run back
    at.multiselect(key="rq_add_runs").set_value(["BS1"]).run()
    at.button(key="rq_add_runs_btn").click().run()
    assert not at.exception
    assert _tabs(at) == ["In queue (3)", "Not in queue (0)"]

    # Take one out with a reason
    at.text_input(key="rq_search").input("S2").run()
    at.button(key="rq_q_selall").click().run()
    at.text_input(key="rq_remove_reason").input("contaminated").run()
    at.button(key="rq_remove").click().run()
    assert not at.exception
    q = core.io_ops.read_delta_as_pandas("s3://res/tables/queue/").set_index("id")
    assert not q.loc["S2", "queued"] and q.loc["S2", "reason"] == "contaminated" and q.loc["S1", "queued"]
    launches = core.io_ops.read_delta_as_pandas("s3://res/tables/launches/")
    assert set(launches["seqera_workflow_id"]) == {"wf-777"} and set(launches["workflow_run"]) == {"phoenix_test-1"}
