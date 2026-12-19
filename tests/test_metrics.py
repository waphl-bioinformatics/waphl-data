"""Results Metrics page: the calculations (no AWS) and the page itself run
headlessly against a mock S3 server."""
import pandas as pd
import pytest

from dashboard.metrics import core

TS = lambda s: pd.Timestamp(s, tz="UTC")  # noqa: E731


def _rows():
    def r(i, run, run_ts, status, qc, species, depth, reason="", by="amy", at="2026-11-01", wf="phoenix"):
        return {"id": i, "id_alt": i, "run": run, "workflow_alt": wf, "reference": "",
                "accept": status == "accept", "reject": status == "reject", "status": status,
                "inspected_by": by, "inspected_at": TS(at), "run_timestamp": TS(run_ts) if run_ts else pd.NaT,
                "summary": f"s3://res/{run}/Phoenix_Summary.tsv", "qc_status": qc, "qc_reason": reason,
                "species": species, "read_depth": depth, "genome_length": 5_000_000}
    return [
        r("S1", "R1", "2026-09-03", "accept", "PASS", "Escherichia_coli", 90.0),
        r("S2", "R1", "2026-09-03", "reject", "PASS", "Escherichia coli", 15.0, by="bob"),
        r("S3", "R1", "2026-09-03", "reject", "FAIL", "Klebsiella pneumoniae", 22.6,
          reason="coverage_below_30(22.58);contamination"),
        r("S4", "R2", "2026-10-10", "accept", "FAIL", "Klebsiella pneumoniae", 31.0, reason="contamination"),
        r("S5", "R2", "2026-10-10", "accept", "PASS", "", 70.0),
        r("S6", "R3", None, "accept", "pass", "Escherichia coli", 60.0, at="2026-12-01"),   # no run time
    ]


def test_prepare_and_overview():
    d = core.prepare(pd.DataFrame(_rows()))
    assert d.loc[5, "run_date"] == TS("2026-12-01") and d.loc[5, "run_date_source"] == "inspected"
    assert list(d["qc"]) == ["PASS", "PASS", "FAIL", "FAIL", "PASS", "PASS"]
    assert d.loc[0, "species_name"] == "Escherichia coli" and d.loc[4, "species_name"] == "(none)"
    o = core.overview(d)
    assert (o["results"], o["runs"], o["samples"], o["accepted"], o["rejected"], o["no_run_time"]) == (6, 3, 6, 4, 2, 1)
    assert o["reject_rate"] == pytest.approx(2 / 6) and o["qc_pass_rate"] == pytest.approx(4 / 6)
    assert o["median_depth"] == pytest.approx((31 + 60) / 2)


def test_over_time_and_filters():
    d = core.prepare(pd.DataFrame(_rows()))
    t = core.over_time(d, "Month").set_index("period")
    assert t.loc[pd.Timestamp("2026-09-01"), ["results", "accepted", "rejected", "qc_fail"]].tolist() == [3, 1, 2, 1]
    assert t.loc[pd.Timestamp("2026-10-01"), "reject_rate"] == 0
    assert t.loc[pd.Timestamp("2026-12-01"), "results"] == 1
    import datetime as dt
    f = core.filter_frame(d, start=dt.date(2026, 10, 1), end=dt.date(2026, 12, 31), qc=["PASS"])
    assert sorted(f["id"]) == ["S5", "S6"]
    assert sorted(core.filter_frame(d, species=["Escherichia coli"])["id"]) == ["S1", "S2", "S6"]


def test_review_qc_species_reasons_runs():
    d = core.prepare(pd.DataFrame(_rows()))
    x = core.review_vs_qc(d)
    assert x.loc["reject", "PASS"] == 1 and x.loc["accept", "FAIL"] == 1 and x.loc["Total", "Total"] == 6
    dis = core.disagreements(d)
    assert list(dis["Rejected although QC passed"]["id"]) == ["S2"]
    assert list(dis["Accepted although QC failed"]["id"]) == ["S4"]

    sp = core.species_table(d, top=2).set_index("species")
    assert list(sp.index) == ["Escherichia coli", "Klebsiella pneumoniae", "Other"]
    assert sp.loc["Escherichia coli", "results"] == 3 and sp.loc["Escherichia coli", "reject_rate"] == pytest.approx(1 / 3)
    assert sp.loc["Klebsiella pneumoniae", "qc_fail_rate"] == 1.0

    assert core.split_reasons("coverage_below_30(22.58);contamination") == ["coverage_below_30", "contamination"]
    qr = core.qc_reasons(d).set_index("reason")
    assert qr.loc["contamination", "results"] == 2 and qr.loc["contamination", "rejected"] == 1
    assert qr.loc["coverage_below_30", "results"] == 1

    rt = core.run_table(d).set_index("run")
    assert rt.loc["R1", "results"] == 3 and rt.loc["R1", "reject_rate"] == pytest.approx(2 / 3)
    assert rt.loc["R2", "qc_pass_rate"] == 0.5 and rt.loc["R1", "main_species"] == "Escherichia coli"
    rv = core.reviewer_table(d).set_index("reviewer")
    assert rv.loc["amy", "results"] == 5 and rv.loc["bob", "reject_rate"] == 1.0
    assert core.numeric_columns(d) == ["read_depth", "genome_length"]
    assert core.numeric_summary(d, "read_depth").loc["accept", "count"] == 4


def test_empty_frames():
    d = core.prepare(pd.DataFrame(_rows())).iloc[0:0]
    assert core.over_time(d).empty and core.species_table(d).empty and core.run_table(d).empty
    assert core.qc_reasons(d).empty and core.overview(d)["results"] == 0


@pytest.fixture(scope="module")
def env():
    pytest.importorskip("moto.server")
    pytest.importorskip("flask")
    import os
    import dash_env as E
    restore = E.activate()
    cwd = os.getcwd()
    srv = E.start_server()
    E.seed()
    from shared import data_processing as dp, io_ops
    io_ops.write_delta(pd.DataFrame(_rows()), "s3://res/tables/results", key_cols=dp.RESULTS_TABLE_MERGE_KEYS,
                       partition_by=dp.RESULTS_TABLE_PARTITIONS, table="results")
    yield E
    srv.stop()
    os.chdir(cwd)
    restore()


def test_page_runs(env):
    at = env.app_test("metrics.py").run()
    assert not at.exception, at.exception
    metrics = {m.label: m.value for m in at.metric}
    assert metrics["Results"] == "6" and metrics["Runs"] == "3" and metrics["Rejected"] == "2"
    assert any("no run time yet" in c.value for c in at.caption)
    assert [t.label for t in at.tabs][:3] == ["Over time", "Review vs QC", "Species"]
    at.selectbox(key="mx_period").select("Week").run()
    assert not at.exception
    at.multiselect(key="mx_qc_phoenix").select("FAIL").run()
    assert not at.exception and {m.label: m.value for m in at.metric}["Results"] == "2"
    at.selectbox(key="mx_workflow").select("All workflows").run()
    assert not at.exception
