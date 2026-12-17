import pandas as pd
import pytest
from deltalake import DeltaTable

from shared import data_processing as dp
from shared import io_ops


def _file(**kw):
    row = dict(id="S1", id_alt="S1", workflow="vaper", workflow_alt="vaper", run="R1", file="a.fa.gz",
               timestamp=100, reportable=True, type="assembly", origin="s3://p/a.fa.gz",
               current="s3://r/a.fa.gz", inspected=False)
    row.update(kw)
    return row


def _write(uri, rows, update_cols):
    io_ops.write_delta(pd.DataFrame(rows), uri, key_cols=dp.FILES_TABLE_MERGE_KEYS,
                       partition_by=dp.FILES_TABLE_PARTITIONS, table="metadata", update_cols=update_cols)


def test_reingest_never_resets_inspected(tmp_path):
    uri = str(tmp_path / "metadata")
    _write(uri, [_file()], dp.FILES_TABLE_INGEST_UPDATE_COLS)
    _write(uri, [_file(inspected=True, inspected_by="me", inspected_at=pd.Timestamp.now(tz="UTC"))],
           dp.FILES_TABLE_DASHBOARD_UPDATE_COLS)
    _write(uri, [_file(), _file(file="b.fa.gz", current="s3://r/b.fa.gz")], dp.FILES_TABLE_INGEST_UPDATE_COLS)
    df = DeltaTable(uri).to_pandas()
    assert len(df) == 2
    assert df.set_index("file").loc["a.fa.gz", "inspected"]


def test_retyped_row_updates_in_place(tmp_path):
    uri = str(tmp_path / "metadata")
    _write(uri, [_file(type="other", reportable=False)], [])
    _write(uri, [_file(type="assembly", inspected=True, inspected_by="me",
                       inspected_at=pd.Timestamp.now(tz="UTC"))], dp.FILES_TABLE_DASHBOARD_UPDATE_COLS)
    df = DeltaTable(uri).to_pandas()
    assert len(df) == 1 and df.iloc[0]["type"] == "assembly"


def test_missing_merge_key_raises(tmp_path):
    uri = str(tmp_path / "metadata")
    _write(uri, [_file()], [])
    with pytest.raises(ValueError, match="missing"):
        io_ops.write_delta(pd.DataFrame([_file()]).drop(columns=["origin"]), uri,
                           key_cols=dp.FILES_TABLE_MERGE_KEYS, table="metadata")


def test_results_resubmission_updates(tmp_path):
    uri = str(tmp_path / "results")
    row = dict(id="S1", id_alt="S1", run="R1", workflow_alt="vaper", reference="Flu_A_H1", accept=True,
               reject=False, status="accept", inspected_by="me", inspected_at=pd.Timestamp.now(tz="UTC"),
               assembly=["s3://r/S1_Flu_A_H1.fa.gz"])
    for status in ("accept", "reject"):
        r = dict(row, status=status, accept=status == "accept", reject=status == "reject")
        io_ops.write_delta(pd.DataFrame([r]), uri, key_cols=dp.RESULTS_TABLE_MERGE_KEYS,
                           partition_by=dp.RESULTS_TABLE_PARTITIONS, table="results")
    df = DeltaTable(uri).to_pandas()
    assert len(df) == 1 and df.iloc[0]["status"] == "reject"
