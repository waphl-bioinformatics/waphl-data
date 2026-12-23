"""Searching a Terra workspace directly from the Transfer page: the cache notes, filtering, and the page."""
import pandas as pd
import pytest

from dashboard.transfer.prod2res_terra import search

S = {n: f"{n}0000000-0000-4000-8000-000000000000" for n in "abcdefg"}   # fake submission ids


def sub(key, wf, entity, date, status="Done", ok=True, etype=None):
    return {"submissionId": S[key], "methodConfigurationName": wf, "submissionDate": date, "status": status,
            "submitter": "me@doh.wa.gov", "workflowStatuses": {"Succeeded": 3} if ok else {"Failed": 3},
            "submissionEntity": {"entityType": etype or f"{entity}_set", "entityName": f"{entity}_batch"}}


SUBS = [
    sub("a", "TheiaProk_PHB", "Cor_240212", "2026-12-01T10:00:00Z"),         # older on the entity
    sub("b", "TheiaValidate", "Cor_240212", "2026-12-05T10:00:00Z"),         # newest -> tracked (cached)
    sub("c", "TheiaProk_PHB", "Cor_240301", "2026-12-06T10:00:00Z"),         # newest, not cached yet
    sub("d", "basespace_fetch", "Cor_240301", "2026-12-07T10:00:00Z"),       # excluded pattern
    sub("e", "TheiaProk_PHB", "Cor_240310", "2026-12-08T10:00:00Z", status="Running"),
    sub("f", "TheiaProk_PHB", "Cor_240311", "2026-12-09T10:00:00Z", ok=False),
    sub("g", "TheiaProk_PHB", "Old_2023", "2026-11-01T10:00:00Z"),           # entity table deleted
    {"submissionId": "broken"},                                              # malformed: skipped
]
ENTITIES = ["Cor_240212", "Cor_240301", "Cor_240310", "Cor_240311"]
CACHE = pd.DataFrame({"submission_id": [S["b"]], "transfer_status": ["complete"]})


def test_annotate_explains_every_missing_run():
    df = search.annotate(SUBS, ENTITIES, CACHE, ["basespace"])
    notes = dict(zip(df["submission_id"], df["note"]))
    assert df["submission_time"].is_monotonic_decreasing                      # newest first
    assert notes[S["b"]] == "In the cache" and df.set_index("submission_id").loc[S["b"], "transfer_status"] == "complete"
    assert notes[S["a"]].startswith("A newer submission on 'Cor_240212'") and "TheiaValidate" in notes[S["a"]]
    assert notes[S["c"]].startswith("Newest for its entity")
    assert "excluded pattern (basespace)" in notes[S["d"]]
    assert notes[S["e"]] == "Submission is Running"
    assert notes[S["f"]] == "No workflow succeeded"
    assert "'Old_2023' no longer exists" in notes[S["g"]]
    row = df.set_index("submission_id").loc[S["a"]]
    assert row["entity_type"] == "Cor_240212" and row["submitted"] == "2026-12-01 10:00 UTC"
    assert row["submission_time"] == int(pd.Timestamp("2026-12-01T10:00:00Z").timestamp())
    assert len(df) == 7                                                      # the malformed one is dropped


def test_filter_words_links_and_missing_only():
    df = search.annotate(SUBS, ENTITIES, CACHE, ["basespace"])
    assert set(search.filter_rows(df, "cor_240212")["submission_id"]) == {S["a"], S["b"]}
    assert set(search.filter_rows(df, "theiaprok 240212")["submission_id"]) == {S["a"]}    # every word
    assert set(search.filter_rows(df, "2026-12-06")["submission_id"]) == {S["c"]}
    link = f"https://app.terra.bio/#workspaces/proj/ws/job_history/{S['e']}"
    assert set(search.filter_rows(df, link)["submission_id"]) == {S["e"]}
    assert S["b"] not in set(search.filter_rows(df, "", missing_only=True)["submission_id"])
    assert search.annotate([], ENTITIES, CACHE).empty


# ---------------------------------------------------------------------------
# The page (headless, mock S3, Terra faked)
# ---------------------------------------------------------------------------
pytest.importorskip("moto.server")
pytest.importorskip("flask")


@pytest.fixture(scope="module")
def env():
    import os
    import dash_env as E
    from shared import data_processing as dp, io_ops
    restore = E.activate()
    cwd = os.getcwd()
    srv = E.start_server()
    E.seed()
    io_ops.write_delta(pd.DataFrame([{"project": "proj", "workspace": "ws", "entity_type": "Cor_240212",
                                      "workflow_name": "TheiaValidate", "submission_id": S["b"],
                                      "submission_time": 1764928800, "transfer_status": "complete"}]),
                       f"s3://res/{io_ops.TERRA_CACHE_PREFIX}", key_cols=dp.TERRA_CACHE_TABLE_MERGE_KEYS,
                       partition_by=dp.TERRA_CACHE_TABLE_PARTITIONS)
    yield E
    srv.stop()
    os.chdir(cwd)
    restore()


def test_page_search_and_fill(env, monkeypatch):
    from shared import config
    calls = []
    monkeypatch.setattr(search, "fetch", lambda p, w: calls.append((p, w)) or (SUBS, ENTITIES))
    monkeypatch.setattr(config, "use_google_credentials", lambda *a, **k: None)
    for k, v in {"P2RT_JOB_QUEUE": "q", "P2RT_JOB_DEFINITION": "d", "TERRA_PROJECT": "proj",
                 "TERRA_WORKSPACES": "ws"}.items():
        monkeypatch.setenv(k, v)

    at = env.app_test("transfer.py").run()
    at.selectbox(key="submodule_selector").select("Terra.bio").run()
    next(s for s in at.selectbox if s.label == "Select a Terra.bio workspace").select("ws").run()
    assert not at.exception, at.exception
    next(b for b in at.button if b.label == "Search Terra").click().run()
    assert calls == [("proj", "ws")] and not at.exception
    df = at.session_state["p2rt_search_df"]
    assert df.set_index("submission_id").loc[S["b"], "note"] == "In the cache"   # read the S3 cache

    at.text_input(key="p2rt_search_q").input("theiaprok cor_240212").run()
    assert any(c.value == "1 of 7 submission(s)" for c in at.caption)
    assert calls == [("proj", "ws")]                                            # filtering doesn't call Terra
    # tick the one row, as the editor would return it
    at.session_state["p2rt_search_editor"] = {"edited_rows": {0: {"select": True}}, "added_rows": [], "deleted_rows": []}
    next(b for b in at.button if b.label == "Use selected run").click().run()
    assert not at.exception, at.exception
    assert at.session_state["p2rt_submissionid"] == S["a"]
    assert at.session_state["p2rt_submissionentity"] == "Cor_240212"
    assert at.session_state["p2rt_workflow_name"] == "TheiaProk_PHB"
    assert at.session_state["p2rt_submissiontime"] == str(int(pd.Timestamp("2026-12-01T10:00:00Z").timestamp()))
