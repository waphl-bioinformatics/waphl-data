import json
import os

import boto3
import pytest
from moto import mock_aws

os.environ.setdefault("DEST_BUCKET", "res-bucket")


@mock_aws
def test_copy_failure_raises_so_sqs_retries():
    from prod2res.cp import lambda_function as lf
    lf.s3 = boto3.client("s3", region_name="us-west-2")
    for b in ("prod-bucket", "res-bucket"):
        lf.s3.create_bucket(Bucket=b, CreateBucketConfiguration={"LocationConstraint": "us-west-2"})
    lf.s3.put_object(Bucket="prod-bucket", Key="runs/R1/a.txt", Body=b"x")
    batch = [
        {"SOURCE_BUCKET": "prod-bucket", "SOURCE_KEY": "runs/R1/a.txt", "DEST_BUCKET": "res-bucket", "DEST_KEY": "data/a.txt"},
        {"SOURCE_BUCKET": "prod-bucket", "SOURCE_KEY": "runs/R1/missing.txt", "DEST_BUCKET": "res-bucket", "DEST_KEY": "data/m.txt"},
    ]
    event = {"Records": [{"messageId": "m1", "body": json.dumps(batch)}]}
    with pytest.raises(RuntimeError, match="1 of 2 copies failed"):
        lf.handler(event, None)
    assert lf.s3.get_object(Bucket="res-bucket", Key="data/a.txt")["Body"].read() == b"x"
    assert lf.s3.get_object(Bucket="res-bucket", Key="errors/m1.csv")


@mock_aws
def test_copy_success_returns():
    from prod2res.cp import lambda_function as lf
    lf.s3 = boto3.client("s3", region_name="us-west-2")
    for b in ("prod-bucket", "res-bucket"):
        lf.s3.create_bucket(Bucket=b, CreateBucketConfiguration={"LocationConstraint": "us-west-2"})
    lf.s3.put_object(Bucket="prod-bucket", Key="k", Body=b"y")
    event = {"Records": [{"messageId": "m2", "body": json.dumps(
        [{"SOURCE_BUCKET": "prod-bucket", "SOURCE_KEY": "k", "DEST_BUCKET": "res-bucket", "DEST_KEY": "data/k"}])}]}
    lf.handler(event, None)
    assert lf.s3.get_object(Bucket="res-bucket", Key="data/k")["Body"].read() == b"y"
