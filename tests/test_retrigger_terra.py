"""helpers/retrigger_terra.py: run planning and paced submission (no AWS)."""
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "helpers"))
import retrigger_terra as rt  # noqa: E402


def _report():
    return pd.DataFrame([
        {"gba_id": "S1", "gba_run": "RUN_A", "status": "unmatched"},
        {"gba_id": "S2", "gba_run": "RUN_A", "status": "other_run"},
        {"gba_id": "S3", "gba_run": "run_b", "status": "unmatched"},   # case differs from cache
        {"gba_id": "S4", "gba_run": "RUN_C", "status": "unmatched"},   # has metadata rows
        {"gba_id": "S5", "gba_run": "RUN_D", "status": "unmatched"},   # not in cache
        {"gba_id": "S6", "gba_run": "RUN_E", "status": "matched"},     # not a candidate
        {"gba_id": "S7", "gba_run": "", "status": "unmatched"},        # no run
    ])


def _cache():
    rows = [
        ("RUN_A", "TheiaProk_PE", "sub-a-old", "100", "skipped"),
        ("RUN_A", "TheiaProk_PE", "sub-a-new", "200", "failed"),
        ("RUN_A", "BaseSpace_Fetch", "sub-a-bs", "300", "complete"),  # excluded workflow
        ("Run_B", "TheiaProk_PE", "sub-b", "150", "queue"),
        ("RUN_C", "TheiaProk_PE", "sub-c", "150", "complete"),
    ]
    return pd.DataFrame([{"project": "proj", "workspace": "ws", "entity_type": e, "workflow_name": w,
                          "submission_id": s, "submission_time": t, "transfer_status": st}
                         for e, w, s, t, st in rows])


def _meta():
    return pd.DataFrame([{"run_key": "RUN_C", "files": 10, "uninspected": 4}])


def test_plan_classifies_runs():
    plan = rt.plan_runs(_report(), _meta(), _cache(), in_flight=set()).set_index("run")
    assert set(plan.index) == {"RUN_A", "run_b", "RUN_C", "RUN_D"}
    a = plan.loc["RUN_A"]
    assert a["action"] == "submit" and a["submission_id"] == "sub-a-new" and a["gba_samples"] == 2
    assert plan.loc["run_b", "action"] == "submit" and plan.loc["run_b", "submission_id"] == "sub-b"
    assert plan.loc["RUN_C", "action"] == "awaiting_inspection"
    assert plan.loc["RUN_D", "action"] == "not_in_cache"


def test_plan_in_flight_force_and_regex():
    name = rt.batch_job_name("proj", "ws", "sub-a-new")
    plan = rt.plan_runs(_report(), _meta(), _cache(), in_flight={name}, force_runs=["run_c"]).set_index("run")
    assert plan.loc["RUN_A", "action"] == "in_flight"
    assert plan.loc["RUN_C", "action"] == "submit"
    plan = rt.plan_runs(_report(), _meta(), _cache(), set(), workflow_regex="nomatch").set_index("run")
    assert plan.loc["RUN_A", "action"] == "not_in_cache"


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


def test_paced_submission_one_at_a_time(tmp_path):
    plan = rt.plan_runs(_report(), _meta(), _cache(), set())
    sleeps = []
    fb = FakeBatch(polls=3, preexisting=["gather-job"])
    out = rt.run_submissions(plan, _cache(), fb, "bkt", str(tmp_path / "p.csv"),
                             max_running=1, delay_min=2, sleep=sleeps.append)
    assert [e[0] for e in fb.events] == ["submit", "submit"]
    assert all(e[2] == 0 for e in fb.events)           # nothing else running at each submission
    assert 120 in sleeps                               # the 2-minute gap between jobs
    sub = out[out["action"] == "submitted"]
    assert len(sub) == 2 and set(sub["job_status"]) == {"SUCCEEDED"}
    saved = pd.read_csv(tmp_path / "p.csv", dtype=str, keep_default_na=False)
    assert (saved["action"] == "submitted").sum() == 2


def test_limit_and_gather_race(tmp_path):
    plan = rt.plan_runs(_report(), _meta(), _cache(), set())
    fb = FakeBatch(polls=0)
    out = rt.run_submissions(plan, _cache(), fb, "bkt", str(tmp_path / "p.csv"),
                             delay_min=0, limit=1, wait_at_end=False, sleep=lambda s: None)
    assert (out["action"] == "submitted").sum() == 1 and (out["action"] == "submit").sum() == 1
