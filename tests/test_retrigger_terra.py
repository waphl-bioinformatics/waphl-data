"""helpers/retrigger_terra.py: sample planning, requeue, run planning and paced
submission (local Delta tables, no AWS)."""
import sys
from pathlib import Path

import pandas as pd
from deltalake import DeltaTable, write_deltalake

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "helpers"))
import retrigger_terra as rt  # noqa: E402
from shared import data_processing, io_ops  # noqa: E402

SUB_B_TIME = 150


def _report():
    rows = [
        ("S1-WA", "RUN_A", "unmatched"),   # never transferred, run on Terra -> submit
        ("S2-WA", "run_b", "unmatched"),   # inspected files, no result -> requeue
        ("S3-WA", "run_b", "unmatched"),   # uninspected files -> in_queue
        ("S4-WA", "RUN_C", "unmatched"),   # missing from a Terra copy already made
        ("S5-WA", "RUN_D", "unmatched"),   # not in the cache
        ("S6-WA", "RUN_A", "other_run"),   # not counted by default
        ("S7-WA", "RUN_E", "matched"),
        ("S8-WA", "", "unmatched"),        # no run
    ]
    return pd.DataFrame([{"gba_id_alt": i, "gba_run": r, "gba_run_source": "path", "status": s}
                         for i, r, s in rows])


def _cache():
    rows = [
        ("RUN_A", "Phoenix_PE", "sub-a-old", "100", "skipped"),
        ("RUN_A", "Phoenix_PE", "sub-a-new", "200", "failed"),
        ("RUN_A", "TheiaProk_PE", "sub-a-tp", "300", "complete"),     # other workflow: ignored
        ("RUN_A", "BaseSpace_Phoenix", "sub-a-bs", "400", "complete"),  # excluded
        ("Run_B", "Phoenix_PE", "sub-b", str(SUB_B_TIME), "complete"),
        ("RUN_C", "Phoenix_PE", "sub-c", "175", "complete"),
    ]
    return pd.DataFrame([{"project": "proj", "workspace": "ws", "entity_type": e, "workflow_name": w,
                          "submission_id": s, "submission_time": t, "transfer_status": st}
                         for e, w, s, t, st in rows])


def _file(id_alt, run, name, inspected, origin="s3://src", ts=1, id_=None):
    return {"id": id_ if id_ is not None else id_alt, "id_alt": id_alt, "workflow": "phoenix",
            "workflow_alt": "phoenix", "run": run, "file": name, "timestamp": ts, "reportable": True,
            "type": "assembly", "origin": f"{origin}/{run}/{name}", "current": f"s3://res/data/{run}/{name}",
            "inspected": inspected, "inspected_by": "amy" if inspected else None,
            "inspected_at": pd.Timestamp("2026-11-01", tz="UTC") if inspected else pd.NaT}


def _meta():
    return pd.DataFrame([
        _file("S2-WA", "RUN_B", "S2.fa", True),
        _file("S2-WA", "RUN_B", "S2_R1.fq.gz", True),
        _file("S3-WA", "RUN_B", "S3.fa", False),
        _file("", "RUN_B", "Phoenix_Summary.tsv", True, id_=""),      # shared file: not a sample's
        _file("S1-WA", "RUN_Z", "S1.fa", True),                       # same sample, another run
        _file("S9-WA", "RUN_C", "S9.fa", True, origin="gs://terra", ts=175),
    ])


def test_plan_samples():
    s = rt.plan_samples(_report(), _meta()).set_index("sample")
    assert set(s.index) == {"S1-WA", "S2-WA", "S3-WA", "S4-WA", "S5-WA"}
    assert s.loc["S1-WA", "sample_action"] == "transfer"      # RUN_Z files don't count for RUN_A
    assert s.loc["S2-WA", "sample_action"] == "requeue" and s.loc["S2-WA", "files"] == 2
    assert s.loc["S3-WA", "sample_action"] == "in_queue"
    assert s.loc["S4-WA", "sample_action"] == "transfer"


def test_plan_runs():
    s = rt.plan_samples(_report(), _meta())
    plan = rt.plan_runs(s, _meta(), _cache(), set(), workflow_regex="phoenix").set_index("run")
    a = plan.loc["RUN_A"]
    assert a["action"] == "submit" and a["submission_id"] == "sub-a-new"
    assert plan.loc["run_b", "action"] == "requeue" and plan.loc["run_b", "requeue_files"] == 2
    assert plan.loc["RUN_C", "action"] == "terra_missing_sample"
    assert plan.loc["RUN_D", "action"] == "not_found"
    name = rt.batch_job_name("proj", "ws", "sub-a-new")
    plan = rt.plan_runs(s, _meta(), _cache(), {name}, "phoenix", force_runs=["run_c"]).set_index("run")
    assert plan.loc["RUN_A", "action"] == "in_flight" and plan.loc["RUN_C", "action"] == "submit"


def test_requeue_writes_only_the_samples_files(tmp_path):
    uri = str(tmp_path / "metadata")
    io_ops.write_delta(_meta(), uri, key_cols=data_processing.FILES_TABLE_MERGE_KEYS,
                       partition_by=data_processing.FILES_TABLE_PARTITIONS, table="metadata")
    meta = DeltaTable(uri).to_pandas()
    s = rt.plan_samples(_report(), meta)
    assert rt.requeue(meta, s, uri) == 2
    after = DeltaTable(uri).to_pandas().set_index("file")
    assert len(after) == len(meta)
    assert not after.loc["S2.fa", "inspected"] and not after.loc["S2_R1.fq.gz", "inspected"]
    assert pd.isna(after.loc["S2.fa", "inspected_by"]) and pd.isna(after.loc["S2.fa", "inspected_at"])
    assert after.loc["Phoenix_Summary.tsv", "inspected"] and after.loc["S1.fa", "inspected"]
    # Second pass: the sample is now waiting in the queue.
    s2 = rt.plan_samples(_report(), DeltaTable(uri).to_pandas()).set_index("sample")
    assert s2.loc["S2-WA", "sample_action"] == "in_queue"


def test_main_dry_run_and_requeue_only(tmp_path, capsys):
    b = tmp_path / "b"
    io_ops.write_delta(_meta(), str(b / "tables/metadata"), key_cols=data_processing.FILES_TABLE_MERGE_KEYS,
                       partition_by=data_processing.FILES_TABLE_PARTITIONS, table="metadata")
    write_deltalake(str(b / "tables/cache/terra"), _cache(), partition_by=["project", "workspace"])
    _report().to_csv(tmp_path / "cov.csv", index=False)
    out = str(tmp_path / "plan.csv")
    args = ["--bucket", str(b), "--coverage", str(tmp_path / "cov.csv"), "--out", out, "--no-terra-search"]
    assert rt.main(args) == 0
    text = capsys.readouterr().out
    assert "Missing GBA samples: 5 (+1 with no run" in text and "Dry run" in text
    runs = pd.read_csv(out, dtype=str, keep_default_na=False).set_index("run")
    assert runs.loc["RUN_A", "action"] == "submit"
    assert (tmp_path / "plan_samples.csv").exists()
    assert DeltaTable(str(b / "tables/metadata")).to_pandas().set_index("file").loc["S2.fa", "inspected"]

    assert rt.main(args + ["--apply", "--requeue-only"]) == 0
    assert not DeltaTable(str(b / "tables/metadata")).to_pandas().set_index("file").loc["S2.fa", "inspected"]


class FakeBatch(rt.Batch):
    """Each submitted job runs for `polls` checks of the queue, then succeeds."""
    def __init__(self, polls=2, preexisting=()):
        self.queue, self.definition, self.polls = "q", "d", polls
        self.jobs, self.events = {}, []
        for n in preexisting:
            self.jobs[n] = {"id": n, "left": polls}

    def in_flight(self):
        live = set()
        for name, j in self.jobs.items():
            if j["left"] > 0:
                j["left"] -= 1
                live.add(name)
        return live

    def submit(self, row, bucket, google_credentials=None):
        assert row["run_entity"] in {"RUN_A", "Run_B"} and bucket == "bkt"
        self.events.append(("submit", row["job_name"], sum(j["left"] > 0 for j in self.jobs.values())))
        self.jobs[row["job_name"]] = {"id": f"id-{len(self.jobs)}", "left": self.polls}
        return self.jobs[row["job_name"]]["id"]

    def statuses(self, ids):
        return {j["id"]: "SUCCEEDED" for j in self.jobs.values() if j["id"] in ids}


def _two_submits():
    s = rt.plan_samples(_report(), _meta())
    return rt.plan_runs(s, _meta(), _cache(), set(), "phoenix", force_runs=["run_b"])


def test_paced_submission_one_at_a_time(tmp_path):
    plan = _two_submits()
    assert (plan["action"] == "submit").sum() == 2
    sleeps = []
    fb = FakeBatch(polls=3, preexisting=["gather-job"])
    out = rt.run_submissions(plan, _cache(), fb, "bkt", str(tmp_path / "p.csv"),
                             max_running=1, delay_min=2, sleep=sleeps.append)
    assert [e[0] for e in fb.events] == ["submit", "submit"]
    assert all(e[2] == 0 for e in fb.events)           # nothing else running at each submission
    assert 120 in sleeps                               # the 2-minute gap between jobs
    sub = out[out["action"] == "submitted"]
    assert len(sub) == 2 and set(sub["job_status"]) == {"SUCCEEDED"}


def test_limit(tmp_path):
    fb = FakeBatch(polls=0)
    out = rt.run_submissions(_two_submits(), _cache(), fb, "bkt", str(tmp_path / "p.csv"),
                             delay_min=0, limit=1, wait_at_end=False, sleep=lambda s: None)
    assert (out["action"] == "submitted").sum() == 1 and (out["action"] == "submit").sum() == 1


class FakeResp:
    def __init__(self, data, code=200):
        self.status_code, self._d, self.text = code, data, str(data)

    def json(self):
        return self._d


class FakeTerra:
    """Two workspaces; RUN_D only exists in Terra (never cached)."""
    data = {
        "ws1": ({"RUN_A": {}, "RUN_D": {}}, [
            {"submissionId": "sub-d", "methodConfigurationName": "Phoenix_PE", "status": "Done",
             "workflowStatuses": {"Succeeded": 3, "Failed": 1}, "submissionDate": "2026-10-01T12:00:00.000Z",
             "submissionEntity": {"entityType": "RUN_D_set"}},
            {"submissionId": "sub-d-run", "methodConfigurationName": "Phoenix_PE", "status": "Running",
             "workflowStatuses": {"Running": 3}, "submissionDate": "2026-12-01T12:00:00.000Z",
             "submissionEntity": {"entityType": "RUN_D"}},
            {"submissionId": "sub-a-new", "methodConfigurationName": "Phoenix_PE", "status": "Done",
             "workflowStatuses": {"Succeeded": 1}, "submissionDate": "1970-01-01T00:03:20.000Z",
             "submissionEntity": {"entityType": "RUN_A"}},
        ]),
        "ws2": ({"RUN_F": {}}, [
            {"submissionId": "sub-gone", "methodConfigurationName": "Phoenix_PE", "status": "Done",
             "workflowStatuses": {"Succeeded": 1}, "submissionDate": "2026-10-01T12:00:00Z",
             "submissionEntity": {"entityType": "RUN_OLD"}},          # data table deleted
            {"submissionId": "sub-bs", "methodConfigurationName": "BaseSpace_Fetch", "status": "Done",
             "workflowStatuses": {"Succeeded": 1}, "submissionDate": "2026-10-01T12:00:00Z",
             "submissionEntity": {"entityType": "RUN_F"}},            # excluded workflow
        ]),
    }

    def list_entity_types(self, project, ws):
        return FakeResp(self.data[ws][0])

    def list_submissions(self, project, ws):
        return FakeResp(self.data[ws][1])


def test_terra_search_and_combine():
    t = rt.terra_submissions("proj", ["ws1", "ws2"], api=FakeTerra())
    assert list(t["submission_id"]) == ["sub-d", "sub-a-new"]
    d = t.set_index("submission_id").loc["sub-d"]
    assert d["entity_type"] == "RUN_D" and d["workspace"] == "ws1"
    assert d["submission_time"] == "1790856000"            # 2026-10-01T12:00:00Z, as the gather job computes it
    both = rt.combine_submissions(_cache().assign(found_in="cache"), t).set_index("submission_id")
    assert both.loc["sub-a-new", "found_in"] == "terra+cache" and both.loc["sub-a-new", "transfer_status"] == "failed"
    assert both.loc["sub-d", "found_in"] == "terra" and both.loc["sub-d", "transfer_status"] == ""
    assert both.loc["sub-b", "found_in"] == "cache"
    s = rt.plan_samples(_report(), _meta())
    plan = rt.plan_runs(s, _meta(), both.reset_index(), set(), "phoenix").set_index("run")
    assert plan.loc["RUN_D", "action"] == "submit" and plan.loc["RUN_D", "workspace"] == "ws1"


def test_not_found_lists_other_workflows():
    s = rt.plan_samples(_report(), _meta())
    plan = rt.plan_runs(s, _meta(), _cache(), set(), "nomatch").set_index("run")
    assert plan.loc["RUN_A", "action"] == "not_found"
    assert plan.loc["RUN_A", "other_workflows"] == "Phoenix_PE; TheiaProk_PE"


def test_main_searches_terra(tmp_path, capsys, monkeypatch):
    b = tmp_path / "b"
    io_ops.write_delta(_meta(), str(b / "tables/metadata"), key_cols=data_processing.FILES_TABLE_MERGE_KEYS,
                       partition_by=data_processing.FILES_TABLE_PARTITIONS, table="metadata")
    write_deltalake(str(b / "tables/cache/terra"), _cache(), partition_by=["project", "workspace"])
    _report().to_csv(tmp_path / "cov.csv", index=False)
    calls = {}
    real = rt.terra_scan
    monkeypatch.setattr(rt, "terra_scan",
                        lambda project, ws: calls.setdefault("args", (project, ws)) and real(project, ws, api=FakeTerra()))
    out = str(tmp_path / "plan.csv")
    assert rt.main(["--bucket", str(b), "--coverage", str(tmp_path / "cov.csv"), "--out", out,
                    "--terra-project", "proj", "--workspaces", "ws1", "ws2"]) == 0
    assert calls["args"] == ("proj", ["ws1", "ws2"])
    runs = pd.read_csv(out, dtype=str, keep_default_na=False).set_index("run")
    assert runs.loc["RUN_D", "action"] == "submit" and runs.loc["RUN_D", "found_in"] == "terra"
    monkeypatch.delenv("TERRA_PROJECT", raising=False)
    try:
        rt.main(["--bucket", str(b), "--coverage", str(tmp_path / "cov.csv"), "--out", out, "--workspaces", "x"])
        raise AssertionError("expected an error without a project")
    except SystemExit as e:
        assert "--terra-project" in str(e)


def test_not_found_reasons():
    allsubs, tables = rt.terra_scan("proj", ["ws1", "ws2"], api=FakeTerra())
    assert set(allsubs["reason"]) == {"", "not finished (Running)", "data table no longer exists", "excluded workflow"}
    plan = pd.DataFrame({"run": ["run_old", "RUN_F", "RUN_A", "RUN_X", "RUN_D"],
                         "action": ["not_found"] * 4 + ["submit"]})
    out = rt.explain_not_found(plan, allsubs, tables, "theiaprok").set_index("run")["not_found_reason"]
    assert out["run_old"] == "submissions not usable: data table no longer exists x1"
    assert out["RUN_F"] == "submissions not usable: excluded workflow x1"
    assert out["RUN_A"] == "only other workflows succeeded: Phoenix_PE"
    assert out["RUN_X"] == "no data table or submission with this name in the workspaces"
    assert out["RUN_D"] == ""
    tables["ws2"].add("RUN_X")
    out = rt.explain_not_found(plan, allsubs, tables, "phoenix").set_index("run")["not_found_reason"]
    assert out["RUN_X"] == "data table exists (ws2) but no submission ran on it"


def test_default_uses_any_workflow_with_a_scheme():
    rx = rt.default_workflow_regex("all")
    assert set(rx.split("|")) >= {"phoenix", "theiaprok"}
    assert rt.default_workflow_regex("phoenix") == "phoenix"
    s = rt.plan_samples(_report(), _meta())
    plan = rt.plan_runs(s, _meta(), _cache(), set(), rx).set_index("run")
    # The newest usable submission for RUN_A is the TheiaProk one; BaseSpace stays excluded.
    assert plan.loc["RUN_A", "action"] == "submit" and plan.loc["RUN_A", "submission_id"] == "sub-a-tp"
    cache = _cache()
    cache.loc[len(cache)] = ["proj", "ws", "RUN_A", "Some_QC_Tool", "sub-a-qc", "500", ""]
    plan = rt.plan_runs(s, _meta(), cache, set(), rx).set_index("run")
    assert plan.loc["RUN_A", "submission_id"] == "sub-a-tp"   # no scheme for it: not used
