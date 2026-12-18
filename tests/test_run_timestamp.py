"""results.run_timestamp: the helper, adding the column to an existing table
in place, and the one-time backfill (local tables, no AWS)."""
import sys
from pathlib import Path

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "helpers"))
import backfill_run_timestamp as bf  # noqa: E402
from shared import data_processing as dp, io_ops, schemas  # noqa: E402

TS = lambda s: pd.Timestamp(s, unit="s", tz="UTC")  # noqa: E731


def test_run_timestamp_sources():
    m = {"s3://res/data/R1/Phoenix_Summary.tsv": 1748736000}
    assert dp.run_timestamp("s3://res/data/R1/Phoenix_Summary.tsv", None, m) == (TS(1748736000), "metadata")
    assert dp.run_timestamp("s3://res/data/x/file=S.tsv/timestamp=1700000000/S.tsv", None, m) == \
        (TS(1700000000), "summary_path")
    assert dp.run_timestamp("", ["gs://b/data/file=a.fa/timestamp=1600000000/a.fa"], m) == \
        (TS(1600000000), "assembly_path")
    assert dp.run_timestamp(None, [], m) == (None, "")
    files = pd.DataFrame({"current": ["a", "b"], "timestamp": [1, 2], "type": ["summary", "assembly"]})
    assert dp.summary_timestamps(files) == {"a": 1}


def _result(id_, summary, **kw):
    r = {"id": id_, "id_alt": id_, "run": "R1", "workflow_alt": "phoenix", "reference": "", "accept": True,
         "reject": False, "status": "accept", "inspected_by": "amy", "inspected_at": pd.Timestamp("2026-11-01", tz="UTC"),
         "summary": summary, "raw_reads": [], "assembly": [], "log": [], "files_reportable": [],
         "files_supplementary": [], "species": "E coli"}
    r.update(kw)
    return r


def _old_results_table(uri, rows):
    """A results table as it is today: the schema without run_timestamp."""
    old_schema = pa.schema([f for f in schemas.RESULTS_SCHEMA if f.name != "run_timestamp"])
    at = schemas.conform(pd.DataFrame(rows), "results").select(old_schema.names).cast(old_schema)
    write_deltalake(uri, at, partition_by=dp.RESULTS_TABLE_PARTITIONS)


def test_write_adds_the_column_in_place(tmp_path):
    uri = str(tmp_path / "results")
    _old_results_table(uri, [_result("S1", "s3://x/a.tsv")])
    assert "run_timestamp" not in {f.name for f in DeltaTable(uri).schema().fields}
    v0 = DeltaTable(uri).version()
    io_ops.write_delta(pd.DataFrame([_result("S2", "s3://x/b.tsv", run_timestamp=TS(5))]), uri,
                       key_cols=dp.RESULTS_TABLE_MERGE_KEYS, partition_by=dp.RESULTS_TABLE_PARTITIONS,
                       table="results")
    df = DeltaTable(uri).to_pandas().set_index("id")
    assert pd.isna(df.loc["S1", "run_timestamp"]) and df.loc["S2", "run_timestamp"] == TS(5)
    assert DeltaTable(uri).version() == v0 + 2           # add column + merge; no rewrite
    assert io_ops.add_missing_columns(uri, "results") == []


def test_backfill(tmp_path, capsys):
    b = tmp_path / "b"
    res_uri = str(b / "tables/results")
    _old_results_table(res_uri, [
        _result("S1", "s3://res/data/R1/Phoenix_Summary.tsv"),
        _result("S2", "s3://res/data/R2/file=Phoenix_Summary.tsv/timestamp=1700000000/Phoenix_Summary.tsv"),
        _result("S3", "", assembly=["gs://b/data/file=S3.fa/timestamp=1600000000/S3.fa"]),
        _result("S4", ""),
    ])
    meta = [{"id": "", "id_alt": "", "workflow": "phoenix", "workflow_alt": "phoenix", "run": "R1",
             "file": "Phoenix_Summary.tsv", "timestamp": 1748736000, "reportable": True, "type": "summary",
             "origin": "s3://src/R1/Phoenix_Summary.tsv", "current": "s3://res/data/R1/Phoenix_Summary.tsv",
             "inspected": True, "inspected_by": "amy", "inspected_at": pd.Timestamp("2026-11-01", tz="UTC")}]
    io_ops.write_delta(pd.DataFrame(meta), str(b / "tables/metadata"), key_cols=dp.FILES_TABLE_MERGE_KEYS,
                       partition_by=dp.FILES_TABLE_PARTITIONS, table="metadata")
    out = str(tmp_path / "plan.csv")
    before = DeltaTable(res_uri).to_pandas().set_index("id")

    assert bf.main(["--bucket", str(b), "--out", out]) == 0
    text = capsys.readouterr().out
    assert "to fill: 4" in text and "Dry run" in text
    plan = pd.read_csv(out, dtype=str, keep_default_na=False).set_index("id")
    assert plan["source"].to_dict() == {"S1": "metadata", "S2": "summary_path", "S3": "assembly_path",
                                        "S4": "not_found"}
    assert "run_timestamp" not in {f.name for f in DeltaTable(res_uri).schema().fields}   # dry run: no change

    assert bf.main(["--bucket", str(b), "--out", out, "--apply"]) == 0
    after = DeltaTable(res_uri).to_pandas().set_index("id")
    assert after.loc[["S1", "S2", "S3"], "run_timestamp"].tolist() == [TS(1748736000), TS(1700000000),
                                                                      TS(1600000000)]
    assert pd.isna(after.loc["S4", "run_timestamp"])
    pd.testing.assert_frame_equal(after.drop(columns="run_timestamp").sort_index(),
                                  before.sort_index()[after.drop(columns="run_timestamp").columns])

    capsys.readouterr()
    assert bf.main(["--bucket", str(b), "--out", out]) == 0
    assert "to fill: 1 (3 already set)" in capsys.readouterr().out
