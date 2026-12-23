"""Earlier accepted results on the Inspect page: the rule, and the page (headless, mock S3)."""
import pandas as pd
import pytest

from dashboard.inspect import existing

T = lambda s: pd.Timestamp(s, unit="s", tz="UTC")  # noqa: E731


def accepted(rows):
    df = pd.DataFrame(rows)
    for c in ("reference", "inspected_by"):
        if c not in df.columns:
            df[c] = "" if c == "reference" else "rev"
    df["inspected_at"] = pd.to_datetime(df.get("inspected_at", T(1000)), utc=True)
    df["run_timestamp"] = pd.to_datetime(df["run_timestamp"], utc=True)
    return df


def summary(run, ts):
    return f"s3://res/data/id=/workflow=phoenix/run={run}/file=S.tsv/timestamp={ts}/S.tsv"


def test_update_replace_older_and_none():
    acc = accepted([
        dict(id_alt="A", run="R1", run_timestamp=T(100)),                    # same run as the row -> update
        dict(id_alt="B", run="OLD", run_timestamp=T(50)),                    # older run -> replace
        dict(id_alt="C", run="NEW", run_timestamp=T(500)),                   # newer run -> older
        dict(id_alt="D", run="UNK", run_timestamp=None),                     # unknown time counts as oldest
        dict(id_alt="E", run="X1", run_timestamp=T(50)), dict(id_alt="E", run="X2", run_timestamp=T(400)),
    ])
    rows = pd.DataFrame([dict(id_alt=s, run="R1", reference="", summary=summary("R1", 100))
                         for s in ("A", "B", "C", "D", "E", "F")])
    out = existing.annotate(rows, acc, ts_by_current={})
    kinds = dict(zip(rows["id_alt"], out["_existing_kind"]))
    assert kinds == {"A": "update", "B": "replace", "C": "older", "D": "replace", "E": "older", "F": ""}
    assert out.loc[1, "_existing"].startswith("Replaces OLD") and out.loc[4, "_existing_run"] == "X2"   # newest one


def test_metadata_timestamp_wins_and_vaper_reference():
    acc = accepted([dict(id_alt="V", run="V0", reference="Flu A HA", run_timestamp=T(150))])
    rows = pd.DataFrame([
        dict(id_alt="V", run="V1", reference="Flu A HA", summary="s3://res/x/VAPER-summary.csv"),
        dict(id_alt="V", run="V1", reference="Flu A NA", summary="s3://res/x/VAPER-summary.csv"),
    ])
    out = existing.annotate(rows, acc, ts_by_current={"s3://res/x/VAPER-summary.csv": 200})
    assert list(out["_existing_kind"]) == ["replace", ""]                   # other reference: not the same result
    out = existing.annotate(rows, acc, ts_by_current={"s3://res/x/VAPER-summary.csv": 100})
    assert out.loc[0, "_existing_kind"] == "older"
    out = existing.annotate(rows, acc, ts_by_current={})                    # no run time for the row
    assert out.loc[0, "_existing_kind"] == "older"                          # unknown counts as oldest
    assert existing.annotate(rows, pd.DataFrame(), {})["_existing_kind"].eq("").all()


# ---------------------------------------------------------------------------
# The Inspect page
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
    base = dict(workflow_alt="phoenix", reference="", accept=True, reject=False, status="accept",
                inspected_by="earlier", inspected_at=T(1000))
    io_ops.write_delta(pd.DataFrame([
        dict(base, id="2026JQ-00101-WA-OLD", id_alt="2026JQ-00101", run="OLD", run_timestamp=T(50)),
        dict(base, id="2026JQ-00102-WA-NEW", id_alt="2026JQ-00102", run="NEW", run_timestamp=T(200)),
        dict(base, id="2026JQ-00103-WA-SH798-260528", id_alt="2026JQ-00103", run="WA-SH798-260528",
             run_timestamp=T(100)),
        dict(base, id="2026JQ-00104-WA-OLD", id_alt="2026JQ-00104", run="OLD", run_timestamp=T(50),
             accept=False, reject=True, status="reject"),                   # rejected: not an accepted result
    ]), "s3://res/tables/results", key_cols=dp.RESULTS_TABLE_MERGE_KEYS,
        partition_by=dp.RESULTS_TABLE_PARTITIONS, table="results")
    yield E
    srv.stop()
    os.chdir(cwd)
    restore()


def _btn(at, label):
    return next(b for b in at.button if b.label == label)


def test_inspect_flags_existing_results_and_warns_on_submit(env):
    from dashboard.inspect import utils
    utils.accepted_results.clear()
    at = env.app_test("inspect.py").run()
    at.selectbox(key="inspect_workflow_select").select("phoenix").run()
    _btn(at, "Check Queue").click().run()
    assert not at.exception
    b = at.session_state["review_base"].set_index("id_alt")
    assert b.loc["2026JQ-00101", "_existing_kind"] == "replace"
    assert b.loc["2026JQ-00102", "_existing_kind"] == "older"
    assert b.loc["2026JQ-00103", "_existing_kind"] == "update"
    assert b.loc["2026JQ-00104", "_existing_kind"] == ""                     # only a rejected result before
    assert b.loc["2026JQ-00101", "_existing"].startswith("Replaces OLD")

    _btn(at, "Submit").click().run()                                         # QC: 101/102 accepted, 103 rejected
    warnings = " ".join(w.value for w in at.warning)
    infos = " ".join(i.value for i in at.info)
    assert "1 accepted result(s) replace an earlier accepted result" in warnings and "2026JQ-00101 (was OLD)" in warnings
    assert "2026JQ-00102 (keeps NEW)" in infos
    assert "change from accepted to rejected" in infos                       # 103: accepted -> rejected
