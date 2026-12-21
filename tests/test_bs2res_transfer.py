"""bs2res gather planning and the copy job, against a fake BaseSpace and moto S3."""
import gzip
import boto3
import pandas as pd
import pytest
from deltalake import DeltaTable
from moto import mock_aws

from bs2res import basespace as bs
from bs2res.cp import core
from bs2res.gather import lambda_function as gather
from shared import data_processing as dp, io_ops

SHEET = b"[Header]\nFileFormatVersion,2\n[Reads]\nRead1Cycles,151\n[BCLConvert_Data]\nLane,Sample_ID,Index\n1,WA0000001,AAAA\n2,WA0000001,AAAA\n1,WA0000002,CCCC\n"


def fq(n, tag):
    return gzip.compress("".join(f"@{tag}{i}\nACGT\n+\nIIII\n" for i in range(n)).encode())


def ds(i, name, gen, created="2026-12-01T10:00:00Z", status="Complete"):
    return {"Id": f"ds{i}", "Name": name, "DateCreated": created,
            "AppSession": {"Id": gen, "ExecutionStatus": status, "DateCreated": created}}


class FakeBS:
    name = "main"

    def __init__(self, datasets, files, run_files=None):
        self._datasets, self._files = datasets, files
        self._run_files = run_files if run_files is not None else [
            {"Id": "f1", "Name": "SampleSheet.csv", "Path": "SampleSheet.csv", "data": SHEET},
            {"Id": "f2", "Name": "RunInfo.xml", "Path": "RunInfo.xml", "data": b"<RunInfo/>"},
            {"Id": "f3", "Name": "InterOp.xml", "Path": "InterOp.xml", "data": b"x"},
        ]

    def get_run(self, run_id):
        return {"Id": run_id, "ExperimentName": "241205_VH00123_0042", "Status": "Complete",
                "DateCreated": "2026-12-01T08:00:00Z"}

    def fastq_datasets(self, run_id, dataset_types=None):
        return self._datasets

    def run_files(self, run_id):
        return self._run_files

    def dataset_files(self, ds_id):
        return self._files[ds_id]

    def open_stream(self, f):
        yield f["data"]

    def read_bytes(self, f):
        return f["data"]


def fastq_files(sample, snum, reads_r2=None):
    out = []
    for lane in (1, 2):
        r1 = fq(3, f"{sample}L{lane}")
        r2 = fq(reads_r2 if reads_r2 is not None else 3, f"{sample}L{lane}")
        out += [{"Name": f"{sample}_S{snum}_L00{lane}_R1_001.fastq.gz", "Size": len(r1), "data": r1},
                {"Name": f"{sample}_S{snum}_L00{lane}_R2_001.fastq.gz", "Size": len(r2), "data": r2}]
    return out


# ---------------------------------------------------------------------------
# generations / fingerprints / planning
# ---------------------------------------------------------------------------
def test_latest_generation_prefers_requeue_and_skips_undetermined():
    d = [ds(1, "A", "g1", "2026-12-01T10:00:00Z"), ds(2, "B_L1", "g1", "2026-12-01T10:00:00Z"),
         ds(3, "A", "g2", "2026-12-05T10:00:00.1234567Z"), ds(4, "Undetermined", "g2", "2026-12-05T11:00:00Z")]
    g = bs.latest_generation(d)
    assert g["generation"] == "g2" and [x["Id"] for x in g["datasets"]] == ["ds3"] and g["complete"]
    assert bs.dataset_sample_name(d[1]) == "B"
    running = bs.latest_generation([ds(5, "A", "g3", status="Running")])
    assert not running["complete"]


def test_fingerprint_changes_with_sheet_or_datasets():
    a = bs.fingerprint("g1", ["ds2", "ds1"], "abc")
    assert a == bs.fingerprint("g1", ["ds1", "ds2"], "abc")
    assert a != bs.fingerprint("g1", ["ds1", "ds2"], "abd")
    assert a != bs.fingerprint("g1", ["ds1"], "abc")


def _cand(fp, run_id="r1"):
    return {"env": "main", "run_id": run_id, "run": "RUN", "generation": "g", "fingerprint": fp,
            "generation_time": "100"}


def test_plan_skips_done_caps_new_and_supersedes_old_generation():
    cache = pd.DataFrame([{**_cand("old"), "transfer_status": "queue"},
                          {**_cand("done", "r2"), "transfer_status": "complete"}]).astype(str)
    cands = [_cand("new"), _cand("done", "r2"), _cand("x", "r3"), _cand("y", "r4")]
    submit, rows = gather.plan(cands, cache, in_flight=set(), max_new=2)
    assert [c["fingerprint"] for c in submit] == ["new", "x"]
    status = {(r["run_id"], r["fingerprint"]): r["transfer_status"] for r in rows}
    assert status[("r1", "old")] == "skipped"            # requeue supersedes the waiting generation
    assert status[("r4", "y")] == "queue"
    assert ("r2", "done") not in status                  # finished generations are left alone

    submit, _ = gather.plan([_cand("done", "r2")], cache, in_flight=set(), force=True)
    assert len(submit) == 1                              # manual re-sync ignores the cache

    busy = {gather.job_name("main", "r1", "new")}
    submit, _ = gather.plan([_cand("new")], cache, in_flight=busy)
    assert submit == []


# ---------------------------------------------------------------------------
# copy job
# ---------------------------------------------------------------------------
@pytest.fixture
def s3():
    with mock_aws():
        c = boto3.client("s3", region_name="us-west-2")
        c.create_bucket(Bucket="res", CreateBucketConfiguration={"LocationConstraint": "us-west-2"})
        yield c


def test_transfer_merges_lanes_and_records_everything(s3, monkeypatch, tmp_path):
    written = {}
    monkeypatch.setattr(core, "write_tables", lambda b, m, s: written.update(meta=m, sheet=s))
    files = {"ds1": fastq_files("WA0000001", 1), "ds2": fastq_files("WA0000002", 2),
             "ds9": fastq_files("WA0000001", 1)}                      # old generation, must be ignored
    client = FakeBS([ds(1, "WA0000001", "g2", "2026-12-05T10:00:00Z"), ds(2, "WA0000002", "g2", "2026-12-05T10:00:00Z"),
                     ds(9, "WA0000001", "g1", "2026-12-01T10:00:00Z")], files)

    res = core.run_transfer(client, s3, "res", "r1", "g2", None)
    assert res["status"] == "complete" and res["ok"] == 2
    ts = res["timestamp"]
    key = f"data/id=WA0000001/workflow=basespace/run=241205_VH00123_0042/file=WA0000001_R1.fastq.gz/timestamp={ts}/WA0000001_R1.fastq.gz"
    body = s3.get_object(Bucket="res", Key=key)["Body"].read()
    assert body == files["ds1"][0]["data"] + files["ds1"][2]["data"]   # L001 then L002, gzip bytes joined
    assert gzip.decompress(body).count(b"\n") == 24

    meta = pd.DataFrame(written["meta"])
    reads = meta[meta["type"] == "raw_reads"]
    assert sorted(reads["file"]) == ["WA0000001_R1.fastq.gz", "WA0000001_R2.fastq.gz",
                                     "WA0000002_R1.fastq.gz", "WA0000002_R2.fastq.gz"]
    assert set(meta["workflow_alt"]) == {"basespace"} and not meta["reportable"].any()
    run_level = meta[meta["id"] == ""]
    assert set(run_level["type"]) == {"samplesheet", "run_info", "manifest"}
    assert "InterOp.xml" not in set(meta["file"])
    assert all(c.startswith("s3://res/data/") for c in meta["current"])

    sheet = pd.DataFrame(written["sheet"])
    row = sheet.set_index("id").loc["WA0000001"]
    assert list(row["lanes"]) == ["1", "2"] and row["generation"] == "g2" and row["timestamp"] == ts
    assert row["samplesheet"].endswith("SampleSheet.csv")

    # Both tables accept these rows as typed (written locally instead of to S3).
    io_ops.write_delta(dp.clean_dataframe(meta), str(tmp_path / "metadata"), key_cols=dp.FILES_TABLE_MERGE_KEYS,
                       partition_by=dp.FILES_TABLE_PARTITIONS, table="metadata", update_cols=[])
    io_ops.write_delta(sheet, str(tmp_path / "samplesheet"), key_cols=dp.SAMPLESHEET_TABLE_MERGE_KEYS,
                       partition_by=dp.SAMPLESHEET_TABLE_PARTITIONS, table="samplesheet")
    assert len(DeltaTable(str(tmp_path / "samplesheet")).to_pandas()) == 2


def test_read_count_mismatch_is_not_recorded(s3, monkeypatch):
    written = {}
    monkeypatch.setattr(core, "write_tables", lambda b, m, s: written.update(meta=m, sheet=s))
    files = {"ds1": fastq_files("WA0000001", 1), "ds2": fastq_files("WA0000002", 2, reads_r2=2)}
    client = FakeBS([ds(1, "WA0000001", "g1"), ds(2, "WA0000002", "g1")], files, run_files=[])
    res = core.run_transfer(client, s3, "res", "r1", None, None)
    assert res["status"] == "partial"
    assert "R2 has" in res["failed"][0]["error"]
    assert {r["id"] for r in written["meta"] if r["type"] == "raw_reads"} == {"WA0000001"}
    assert written["sheet"] == []                                    # no sample sheet on this run
    keys = [o["Key"] for o in s3.list_objects_v2(Bucket="res", Prefix="data/id=WA0000002/").get("Contents", [])]
    assert keys == []                                                # failed sample's merged files removed


@pytest.mark.parametrize("upload_status, done", [
    ("Complete", True), ("Completed", True), ("complete", True), (None, True),
    ("Uploading", False), ("Pending", False), ("Aborted", False), ("Failed", False),
])
def test_generation_complete_accepts_finished_upload_statuses(upload_status, done):
    d = ds(1, "A", "g1", status="Complete")
    if upload_status is not None:
        d["UploadStatus"] = upload_status
    assert bs.latest_generation([d])["complete"] is done
