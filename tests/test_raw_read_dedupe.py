"""Reads already in the results bucket aren't copied again, and validate accepts the reference rows."""
import json

import boto3
import pandas as pd
from moto import mock_aws

from shared import config, data_processing as dp, io_ops
from validate import core as validate

BS = "data/id=S1/workflow=basespace/run=BSRUN/file=S1_R1.fastq.gz/timestamp=100/S1_R1.fastq.gz"


@mock_aws
def test_gather_references_stored_reads_instead_of_copying():
    from prod2res.gather import lambda_function as lf
    lf.S3 = boto3.client("s3", region_name="us-west-2")
    for b in ("prod-bucket", "res-bucket"):
        lf.S3.create_bucket(Bucket=b, CreateBucketConfiguration={"LocationConstraint": "us-west-2"})
    lf.S3.put_object(Bucket="res-bucket", Key=BS, Body=b"r1")
    lf.S3.put_object(Bucket="prod-bucket", Key="runs/P1/reads/S2_R1.fastq.gz", Body=b"r1")
    manifest = [{"sample": "S1", "fastq_1": f"s3://res-bucket/{BS}", "fastq_2": ""},
                {"sample": "S2", "fastq_1": "s3://prod-bucket/runs/P1/reads/S2_R1.fastq.gz", "fastq_2": ""}]
    scheme = {"workflow": "phoenix", "reportable_files": []}

    with config.override_env(DEST_BUCKET="res-bucket"):
        rows, jobs = lf.classify_keys({}, manifest, scheme, "P1", "prod-bucket")

    by_id = {r["id"]: r for r in rows}
    assert by_id["S1"]["current"] == by_id["S1"]["origin"] == f"s3://res-bucket/{BS}"
    assert by_id["S1"]["type"] == "raw_reads" and by_id["S1"]["reportable"]
    assert [j["SOURCE_KEY"] for j in jobs] == ["runs/P1/reads/S2_R1.fastq.gz"]   # only the outside read is copied


def _meta(**kw):
    row = dict(id="S1", id_alt="S1", workflow="basespace", workflow_alt="basespace", run="BSRUN",
               file="S1_R1.fastq.gz", timestamp=100, reportable=False, type="raw_reads",
               origin="basespace://main/runs/9/generations/g/S1/R1", current="", inspected=False)
    row.update(kw)
    return row


def test_validate_accepts_reference_rows_but_not_two_owners(tmp_path):
    base = tmp_path / "res"
    (base / BS).parent.mkdir(parents=True)
    (base / BS).write_bytes(b"r1")
    summ = "data/id=/workflow=phoenix/run=P1/file=Phoenix_Summary.tsv/timestamp=200/Phoenix_Summary.tsv"
    (base / summ).parent.mkdir(parents=True)
    (base / summ).write_text("ID\nS1\n")
    stored = f"{base}/{BS}"
    meta = pd.DataFrame([
        _meta(current=stored),
        # phoenix run P1 used the BaseSpace read: reference row, origin == current
        _meta(workflow="phoenix", workflow_alt="phoenix", run="P1", timestamp=150, reportable=True,
              origin=stored, current=stored, inspected=True),
        _meta(id="", id_alt="", workflow="phoenix", workflow_alt="phoenix", run="P1", file="Phoenix_Summary.tsv",
              timestamp=200, reportable=True, type="summary", origin="s3://prod/runs/P1/Phoenix_Summary.tsv",
              current=f"{base}/{summ}", inspected=True),
    ])
    io_ops.write_delta(dp.clean_dataframe(meta), f"{base}/{io_ops.FILES_PREFIX}", key_cols=dp.FILES_TABLE_MERGE_KEYS,
                       partition_by=dp.FILES_TABLE_PARTITIONS, table="metadata", update_cols=[])
    res = pd.DataFrame([dict(id="S1", id_alt="S1", run="P1", workflow_alt="phoenix", reference="", accept=True, reject=False,
                             status="accept", inspected_by="me", inspected_at="2026-12-19T00:00:00Z",
                             summary=f"{base}/{summ}", raw_reads=[stored], qc_status="PASS")])
    io_ops.write_delta(res, f"{base}/{io_ops.RESULTS_PREFIX}", key_cols=dp.RESULTS_TABLE_MERGE_KEYS,
                       partition_by=dp.RESULTS_TABLE_PARTITIONS, table="results")

    out = tmp_path / "report"
    errors, f = validate.run(str(base), schemes_dir="schemes", out=str(out))
    for code in ("M1", "M2", "M3", "M4", "R1", "R2", "R3", "R4", "S1"):
        assert f[code].empty, (code, f[code].to_dict("records"))

    # A second row that claims to own the same object is still a duplicate.
    dup = pd.DataFrame([_meta(current=stored, workflow="vaper", workflow_alt="vaper", origin="s3://prod/x.fq.gz")])
    io_ops.write_delta(dp.clean_dataframe(dup), f"{base}/{io_ops.FILES_PREFIX}", key_cols=dp.FILES_TABLE_MERGE_KEYS,
                       partition_by=dp.FILES_TABLE_PARTITIONS, table="metadata", update_cols=[])
    _, f = validate.run(str(base), schemes_dir="schemes", out=str(out))
    assert not f["M4"].empty
