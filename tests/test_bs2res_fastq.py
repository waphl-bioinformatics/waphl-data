import gzip
import io

import boto3
import pytest
from moto import mock_aws

from bs2res import fastq


def fq(names, seq="ACGT"):
    return "".join(f"@{n}\n{seq}\n+\nIIII\n" for n in names).encode()


def test_parse_names():
    assert fastq.parse_fastq_name("S-1_S3_L002_R1_001.fastq.gz") == \
        {"sample": "S-1", "snum": 3, "lane": 2, "read": "R1", "chunk": 1}
    assert fastq.parse_fastq_name("x/y/Samp_S1_R2_001.fastq.gz")["lane"] == 0   # no lane splitting
    assert fastq.parse_fastq_name("Samp_S1_L001_I1_001.fastq.gz")["read"] == "I1"
    assert fastq.parse_fastq_name("notes.txt") is None


def test_group_orders_lanes_and_drops_index_reads_and_duplicates():
    files = [{"name": f"A_S1_L00{lane}_{r}_001.fastq.gz", "sample": "A"}
             for lane in (3, 1, 2) for r in ("R1", "R2", "I1")]
    files.append({"name": "A_S1_L001_R1_001.fastq.gz", "sample": "A"})       # listed twice
    g = fastq.group_files(files)
    assert set(g["A"]) == {"R1", "R2"}
    assert [f["lane"] for f in g["A"]["R1"]] == [1, 2, 3]


def test_sanitize_and_merged_name():
    assert fastq.sanitize("a b/c=d") == "a_b_c_d"
    assert fastq.merged_name("2026JQ-00101", "R1") == "2026JQ-00101_R1.fastq.gz"


def test_read_counter_handles_multi_member_gzip():
    data = gzip.compress(fq(["a", "b"])) + gzip.compress(fq(["c"]))
    c = fastq.ReadCounter()
    for i in range(0, len(data), 7):                 # tiny chunks cross member boundaries
        c.feed(data[i:i + 7])
    assert c.reads == 3


@mock_aws
def test_stream_merge_multipart_and_size_check():
    s3 = boto3.client("s3", region_name="us-west-2")
    s3.create_bucket(Bucket="res", CreateBucketConfiguration={"LocationConstraint": "us-west-2"})
    lanes = [gzip.compress(fq([f"r{l}_{i}" for i in range(3)])) for l in range(2)]
    srcs = [{"name": f"L{i}", "size": len(b), "data": b} for i, b in enumerate(lanes)]

    def open_stream(src):
        b = src["data"]
        yield from (b[i:i + 5] for i in range(0, len(b), 5))

    res = fastq.stream_merge_to_s3(s3, "res", "k/x_R1.fastq.gz", srcs, open_stream)
    body = s3.get_object(Bucket="res", Key="k/x_R1.fastq.gz")["Body"].read()
    assert body == lanes[0] + lanes[1]
    assert gzip.decompress(body).count(b"\n") == 24
    assert res["reads"] == 6 and res["bytes"] == res["expected_bytes"]

    srcs[1]["size"] += 1                              # truncated download -> aborted, nothing written
    with pytest.raises(IOError):
        fastq.stream_merge_to_s3(s3, "res", "k/bad.fastq.gz", srcs, open_stream)
    assert "Contents" not in s3.list_objects_v2(Bucket="res", Prefix="k/bad")
