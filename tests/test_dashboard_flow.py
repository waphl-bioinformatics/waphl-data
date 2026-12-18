"""Headless end-to-end test of the inspect page against a mock S3 server.

Runs the real Streamlit page with streamlit.testing.AppTest. Skipped unless
moto's server extra is installed (pip install "moto[server]").
"""
import pandas as pd
import pytest

pytest.importorskip("moto.server")
pytest.importorskip("flask")


@pytest.fixture(scope="module")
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


def test_review_and_submit(env):
    from deltalake import DeltaTable
    at = env.app_test("inspect.py").run()
    at.selectbox(key="inspect_workflow_select").select("phoenix").run()
    _btn(at, "Check Queue").click().run()
    assert not at.exception
    assert {m.label: m.value for m in at.metric}["Results"] == "6"

    at.text_input(key="rv_search").input("00106").run()
    _btn(at, "Clear shown").click().run()
    at.text_input(key="rv_search").input("").run()
    _btn(at, "Submit").click().run()
    _btn(at, "Confirm submission").click().run()
    assert not at.exception

    res = DeltaTable("s3://res/tables/results").to_pandas()
    assert sorted(res["status"]) == ["accept"] * 3 + ["reject"] * 2      # 00106 went back to the queue
    assert str(res["inspected_at"].dtype).startswith("datetime64")
    # run_timestamp: the summary file's timestamp in the metadata table (100 here).
    assert (res["run_timestamp"] == pd.Timestamp(100, unit="s", tz="UTC")).all()
    assert len(at.session_state["review_base"]) == 1                       # queue reloaded automatically


def test_both_ticked_blocks_submit(env):
    at = env.app_test("inspect.py").run()
    at.selectbox(key="inspect_workflow_select").select("vaper").run()
    _btn(at, "Check Queue").click().run()
    b = at.session_state["review_base"].copy()
    b.loc[0, ["accept", "reject"]] = True
    at.session_state["review_base"] = b
    at.session_state["review_current"] = b[["accept", "reject"]]
    at.session_state["review_ver"] = at.session_state["review_ver"] + 1
    at.run()
    _btn(at, "Submit").click().run()
    assert any("both Accept and Reject" in e.value for e in at.error)
    assert not at.session_state["submit_requested"] if "submit_requested" in at.session_state else True
