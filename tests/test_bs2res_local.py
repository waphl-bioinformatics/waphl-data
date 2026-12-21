"""helpers/bs2res_local.py against a fake BaseSpace: inspect and a local copy."""
import gzip
import os
import sys

import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "helpers"))
import bs2res_local as local  # noqa: E402
from test_bs2res_transfer import FakeBS, ds, fastq_files  # noqa: E402


def make_client():
    files = {"ds1": fastq_files("WA0000001", 1), "ds2": fastq_files("WA0000002", 2)}
    files["ds2"].append({"Name": "WA0000002_weird_name.fastq.gz", "Size": 1, "data": b"x"})
    return FakeBS([ds(1, "WA0000001", "g1"), ds(2, "WA0000002", "g1")], files)


def test_inspect_reports_groups_unmatched_files_and_sheet(capsys):
    rc = local.cmd_inspect(make_client(), "r1")
    out = capsys.readouterr().out
    assert "WA0000001 -> WA0000001_R1.fastq.gz" in out and "lanes [1, 2]" in out
    assert "don't match" in out and "WA0000002_weird_name.fastq.gz" in out
    assert "version 2, 2 sample(s)" in out and "fingerprint:" in out
    assert rc == 1                                    # the odd file name counts as a problem


def test_copy_writes_merged_fastqs_and_tables_locally(tmp_path, capsys):
    rc = local.cmd_copy(make_client(), "r1", tmp_path, samples=1)
    out = capsys.readouterr().out
    assert rc == 0 and "copying 1 of 2 sample(s)" in out
    r1 = list(tmp_path.glob("data/id=WA0000001/workflow=basespace/*/file=WA0000001_R1.fastq.gz/*/*"))
    assert len(r1) == 1 and gzip.decompress(r1[0].read_bytes()).count(b"\n") == 24
    assert not list(tmp_path.glob("data/id=WA0000002/**/*.fastq.gz"))
    assert not list(tmp_path.rglob("*.part"))
    meta = pd.read_csv(tmp_path / "metadata_rows.csv")
    assert set(meta[meta["type"] == "raw_reads"]["id"]) == {"WA0000001"}
    assert (tmp_path / "tables" / "metadata" / "_delta_log").is_dir()
    assert (tmp_path / "tables" / "samplesheet" / "_delta_log").is_dir()
