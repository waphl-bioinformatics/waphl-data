import os

import boto3
import numpy as np
import pandas as pd
from moto import mock_aws

from shared import notify


def test_publish_without_topic_is_a_noop(monkeypatch):
    monkeypatch.delenv("NOTIFY_TOPIC_ARN", raising=False)
    assert notify.publish("hello", "body") is False


@mock_aws
def test_publish_to_topic(monkeypatch):
    arn = boto3.client("sns", region_name="us-west-2").create_topic(Name="t")["TopicArn"]
    monkeypatch.setenv("NOTIFY_TOPIC_ARN", arn)
    assert notify.publish("x" * 200, "body") is True   # long subject is trimmed, not rejected


def test_gba_export_keeps_text_format():
    os.environ.setdefault("RES_BUCKET", "res-bucket")
    from interim_gba.lambda_function import to_legacy_text
    df = pd.DataFrame({
        "raw_reads": [np.array(["s3://b/a", "s3://b/b"]), None],
        "genome_length": [5123456.0, np.nan],
        "inspected_at": pd.to_datetime(["2026-12-17T10:00:00Z", "2026-12-17T11:00:00Z"], utc=True),
    })
    out = to_legacy_text(df)
    assert out.loc[0, "raw_reads"] == "['s3://b/a', 's3://b/b']"
    assert out.to_csv(index=False).splitlines()[1].split(",")[-2] == "5123456"
    assert out.loc[0, "inspected_at"].startswith("2026-12-17T10:00:00")


def test_gba_export_reads_phoenix_and_theiaprok(tmp_path):
    os.environ.setdefault("RES_BUCKET", "res-bucket")
    from deltalake import write_deltalake
    from interim_gba import lambda_function as gba
    from shared import config
    workflows = config.build_settings({}, environ={}).interim_gba.workflows
    assert workflows == ["phoenix", "theiaprok"]                  # default without a setting
    rows = pd.DataFrame({"id": ["a", "b", "c", "d"], "run": ["R1"] * 4,
                         "workflow_alt": ["phoenix", "theiaprok", "vaper", "phoenix"]})
    for name, parts in (("partitioned", ["workflow_alt"]), ("flat", None)):
        uri = str(tmp_path / name)
        write_deltalake(uri, rows, partition_by=parts)
        out = gba.read_table(uri, workflows)
        assert sorted(out["id"]) == ["a", "b", "d"], name
        assert sorted(gba.read_table(uri, "theiaprok")["id"]) == ["b"]
