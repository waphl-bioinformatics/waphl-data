"""helpers/repair_results.py on a local 'bucket': real Delta tables, summary files and a data dir."""
import os
import sys

import pandas as pd
import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "helpers"))
import repair_results as rr  # noqa: E402
from shared import data_processing as dp, io_ops  # noqa: E402

NOW = pd.Timestamp("2026-12-23T12:00:00Z")


def put(base, sid, wf, run, name, ts, body=b"x"):
    key = f"data/id={sid}/workflow={wf}/run={run}/file={name}/timestamp={ts}/{name}"
    p = base / key
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(body if isinstance(body, bytes) else body.encode())
    return str(p)


def meta_row(sid, wf, run, name, ts, path, ftype, inspected=True, reportable=True):
    r = dp.standardize_data(dict(id=sid, workflow=wf, run=run, file=name, timestamp=ts, reportable=reportable,
                                 type=ftype, origin=f"s3://prod/{run}/{name}", current=path), dp.FILES_TABLE_KEYS)
    r.update(inspected=inspected)
    return r


def result_row(sid, run, wf="phoenix", reference="", **kw):
    base = dict(id=sid, id_alt=dp.assign_alt_id(sid, run) or sid, run=run, workflow_alt=wf, reference=reference,
                accept=True, reject=False, status="accept", inspected_by="reviewer",
                inspected_at=pd.Timestamp("2026-12-01T00:00:00Z"))
    base.update(kw)
    return base


@pytest.fixture
def bucket(tmp_path):
    b = tmp_path / "res"
    summ = ("ID\tAuto_QC_Outcome\tSpecies\tEstimated_Coverage\tGC_%\tGenome_Length\n"
            "A_T1\tPASS\tE. coli\t55.5\tabc\t5000000\n"
            "B\tFAIL\tK. pneumoniae\t20\t57.1\t5400000\n")
    a_sum = put(b, "A", "phoenix", "P1", "A_summaryline.tsv", 100, summ)
    a_asm = put(b, "A", "phoenix", "P1", "A.filtered.scaffolds.fa.gz", 100)
    put(b, "B", "phoenix", "P1", "B_summaryline.tsv", 200, summ)                    # only in the data dir
    log = put(b, "", "phoenix", "P1", "multiqc_report.html", 100)
    d_asm = str(b / "data/id=D/workflow=phoenix/run=P1/file=D.filtered.scaffolds.fa.gz/timestamp=100/D.filtered.scaffolds.fa.gz")
    put(b, "E", "phoenix", "P1", "E_summaryline.tsv", 100, summ)
    put(b, "E", "phoenix", "P1", "E_old_summaryline.tsv", 100, summ)                 # two candidates
    v_summ = ("id,reference,assembly_qc,species\nV,refA,PASS,Flu A\nV,refB,FAIL,Flu A\nW,no reference,FAIL,\n")
    v_sum = put(b, "", "vaper", "V1", "VAPER-summary.csv", 300, v_summ)
    put(b, "V", "vaper", "V1", "V_refA.fa.gz", 300)
    put(b, "V", "vaper", "V1", "V_refB.fa.gz", 300)

    meta = pd.DataFrame([
        meta_row("A", "phoenix", "P1", "A_summaryline.tsv", 100, a_sum, "summary"),
        meta_row("A", "phoenix", "P1", "A.filtered.scaffolds.fa.gz", 100, a_asm, "other", inspected=False,
                 reportable=False),                                                      # typed by an old scheme
        meta_row("", "phoenix", "P1", "multiqc_report.html", 100, log, "log"),
        meta_row("D", "phoenix", "P1", "D.filtered.scaffolds.fa.gz", 100, d_asm, "assembly"),  # object gone
        meta_row("", "vaper", "V1", "VAPER-summary.csv", 300, v_sum, "summary"),
    ])
    io_ops.write_delta(dp.clean_dataframe(meta), str(b / "tables/metadata"), key_cols=dp.FILES_TABLE_MERGE_KEYS,
                       partition_by=dp.FILES_TABLE_PARTITIONS, table="metadata", update_cols=[])
    results = pd.DataFrame([
        result_row("A", "P1", summary=a_sum, log=[log], raw_reads=["s3://r/A_R1.fastq.gz"], qc_status="PASS",
                   run_timestamp=pd.Timestamp("2026-11-01T00:00:00Z")),
        result_row("B", "P1", log=[log], raw_reads=["s3://r/B_R1.fastq.gz"], assembly=["s3://r/B.fa.gz"]),
        result_row("D", "P1", summary=a_sum, log=[log], raw_reads=["s3://r/D_R1.fastq.gz"]),
        result_row("E", "P1", log=[log], raw_reads=["s3://r/E_R1.fastq.gz"], assembly=["s3://r/E.fa.gz"]),
        result_row("V", "V1", wf="vaper", reference="refA", summary=v_sum, log=["s3://l"]),
        result_row("W", "V1", wf="vaper", reference="no reference", summary=v_sum, log=["s3://l"],
                   qc_status="FAIL", species=None),
        result_row("R", "P1", log=[log], raw_reads=["s3://r/R_R1.fastq.gz"], accept=False, reject=True,
                   status="reject"),                                     # rejected, with gaps
    ])
    io_ops.write_delta(results, str(b / "tables/results"), key_cols=dp.RESULTS_TABLE_MERGE_KEYS,
                       partition_by=dp.RESULTS_TABLE_PARTITIONS, table="results")
    return b


def statuses(report):
    return {(r.id, r.item): r.status for r in report.itertuples()}


def test_dry_run_checks_only_reads_assemblies_and_species(bucket, tmp_path):
    out = tmp_path / "report.csv"
    rc = rr.main(["--bucket", str(bucket), "--out", str(out)])
    report = pd.read_csv(out)
    st = statuses(report)
    assert set(report["item"]) <= {"raw_reads", "assembly", "species", "summary"}   # nothing else is checked
    assert st[("A", "assembly")] == "filled_from_metadata"          # typed "other", matched by pattern
    assert st[("A", "species")] == "filled"
    assert ("A", "summary") not in st                                # has one: not looked for
    assert st[("B", "summary")] == "filled_from_data_dir"           # looked for only to read the species
    assert st[("B", "species")] == "filled"
    assert st[("D", "assembly")] == "recorded_object_missing"
    assert st[("D", "species")] == "no_matching_row"
    assert st[("E", "summary")] == "ambiguous" and st[("E", "species")] == "no_summary"
    assert st[("V", "assembly")] == "filled_from_data_dir" and st[("V", "species")] == "filled"
    assert st[("V", "raw_reads")] == "not_found"
    assert ("W", "assembly") not in st and ("W", "species") not in st   # VAPER "no reference": neither expected
    assert st[("W", "raw_reads")] == "not_found"
    assert rc == 1                                                   # unresolved gaps remain
    res = io_ops.read_delta_as_pandas(str(bucket / "tables/results")).set_index("id")
    assert pd.isna(res.loc["A", "species"])                          # dry run wrote nothing


def test_apply_fills_results_and_metadata(bucket, tmp_path):
    rr.main(["--bucket", str(bucket), "--out", str(tmp_path / "r.csv"), "--apply"])
    res = io_ops.read_delta_as_pandas(str(bucket / "tables/results")).set_index(["id", "reference"])
    a = res.loc[("A", "")]
    assert a["species"] == "E. coli" and a["qc_status"] == "PASS"
    assert pd.isna(a["read_depth"]) and pd.isna(a["genome_length"])            # other values: not touched
    assert list(a["assembly"])[0].endswith("A.filtered.scaffolds.fa.gz")
    b = res.loc[("B", "")]
    assert b["summary"].endswith("B_summaryline.tsv") and b["species"] == "K. pneumoniae"
    assert pd.isna(b["qc_status"]) and pd.isna(b["run_timestamp"])
    assert list(res.loc[("V", "refA"), "assembly"])[0].endswith("V_refA.fa.gz")   # only the matching reference
    assert res.loc[("V", "refA"), "species"] == "Flu A"
    assert pd.isna(res.loc[("E", ""), "summary"])

    meta = io_ops.read_delta_as_pandas(str(bucket / "tables/metadata")).set_index("file")
    asm = meta.loc["A.filtered.scaffolds.fa.gz"]
    assert asm["type"] == "assembly" and asm["reportable"] and asm["inspected"] and asm["inspected_by"] == "repair_results"
    new = meta.loc["B_summaryline.tsv"]
    assert new["type"] == "summary" and new["origin"].startswith("recovered:") and new["id_alt"] == "B"
    assert meta.loc["V_refA.fa.gz", "type"] == "assembly" and "V_refB.fa.gz" not in meta.index
    assert len(meta) == 7                                              # 5 + B summary + V_refA assembly

    # Every path the results now reference is in the metadata table (validate R1).
    paths = set(meta["current"])
    for col in ("summary", "assembly"):
        for v in res[col].dropna():
            for p in ([v] if isinstance(v, str) else list(v)):
                if p.startswith(str(bucket)):
                    assert p in paths, p

    # Running again finds nothing new to fill.
    rr.main(["--bucket", str(bucket), "--out", str(tmp_path / "r2.csv")])
    again = pd.read_csv(tmp_path / "r2.csv")
    assert not again["status"].isin(["filled", "filled_from_metadata", "filled_from_data_dir"]).any()


def test_s3_store_lists_and_checks_objects():
    import boto3
    from moto import mock_aws
    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket="res")
        key = "data/id=A/workflow=phoenix/run=P1/file=A.fa.gz/timestamp=1/A.fa.gz"
        s3.put_object(Bucket="res", Key=key, Body=b"x")
        store = rr.Store("res")
        assert store.list("data/id=A/workflow=phoenix/run=P1/") == [f"s3://res/{key}"]
        assert store.exists(f"s3://res/{key}") and not store.exists("s3://res/data/missing")
        assert store.uri("tables/results") == "s3://res/tables/results"


def test_accepted_only_skips_rejected_results(bucket, tmp_path):
    rr.main(["--bucket", str(bucket), "--out", str(tmp_path / "all.csv")])
    assert "R" in set(pd.read_csv(tmp_path / "all.csv")["id"])                  # checked by default
    rr.main(["--bucket", str(bucket), "--out", str(tmp_path / "acc.csv"), "--accepted-only", "--apply"])
    report = pd.read_csv(tmp_path / "acc.csv")
    assert "R" not in set(report["id"])
    assert statuses(report)[("B", "summary")] == "filled_from_data_dir"         # accepted rows still repaired
    res = io_ops.read_delta_as_pandas(str(bucket / "tables/results")).set_index("id")
    assert pd.isna(res.loc["R", "summary"]) and res.loc["R", "status"] == "reject"
    assert pd.notna(res.loc["B", "summary"])


def test_overview_lists_rows_without_looking_anything_up(bucket, tmp_path, monkeypatch):
    def boom(*a, **k):
        raise AssertionError("--overview must not look anything up")
    for name in ("fill_file", "fill_values"):
        monkeypatch.setattr(rr.Repairer, name, boom)
    monkeypatch.setattr(rr.Store, "list", boom)
    monkeypatch.setattr(rr.Store, "exists", boom)
    before = io_ops.read_delta_as_pandas(str(bucket / "tables/results"))
    rc = rr.main(["--bucket", str(bucket), "--overview", "--out", str(tmp_path / "ov.csv")])
    ov = pd.read_csv(tmp_path / "ov.csv", keep_default_na=False).set_index("id")
    assert rc == 1
    assert set(ov.index) == {"A", "B", "D", "E", "V", "W", "R"}
    t = lambda sid, col: str(ov.loc[sid, col]) == "True"          # noqa: E731
    assert t("A", "missing_assembly") and t("A", "missing_species") and not t("A", "missing_raw_reads")
    assert t("B", "missing_species") and not t("B", "has_summary") and not t("B", "missing_assembly")
    assert t("V", "missing_raw_reads") and t("V", "missing_assembly") and t("V", "missing_species")
    assert t("W", "missing_raw_reads") and not t("W", "missing_assembly") and not t("W", "missing_species")
    assert ov.loc["R", "status"] == "reject" and ov.loc["A", "n_missing"] == 2
    assert not any(c.startswith("missing_") and c not in
                   ("missing_raw_reads", "missing_assembly", "missing_species") for c in ov.columns)
    after = io_ops.read_delta_as_pandas(str(bucket / "tables/results"))
    assert len(after) == len(before) and not (tmp_path / "repair_report.csv").exists()
    acc = rr.main(["--bucket", str(bucket), "--overview", "--accepted-only", "--out", str(tmp_path / "acc.csv")])
    assert acc == 1 and "R" not in set(pd.read_csv(tmp_path / "acc.csv")["id"])
    with pytest.raises(SystemExit):
        rr.main(["--bucket", str(bucket), "--overview", "--apply"])
