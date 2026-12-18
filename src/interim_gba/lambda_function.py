#!/usr/bin/env python3
import os
import sys
import io
import boto3
import pandas as pd
from typing import Any

import numpy as np

from shared import io_ops, schemas

# ----- Global Setup ----- #
RES_BUCKET = os.environ.get("RES_BUCKET")

SESSION = boto3.session.Session()
S3      = SESSION.client("s3")

RESULTS_PREFIX = io_ops.RESULTS_PREFIX

SOURCE_TABLE_URI   = f"s3://{RES_BUCKET}/{RESULTS_PREFIX}"
# Comma-separated workflow_alt values to export (env WORKFLOW_ALT_VALUE).
WORKFLOW_ALT_VALUES = [w.strip() for w in os.environ.get("WORKFLOW_ALT_VALUE", "phoenix,theiaprok").split(",")
                       if w.strip()]
OUTPUT_KEY         = os.environ.get("OUTPUT_KEY", "tables/gba.csv")

# ----- Utility ----- #
def log_print(msg: Any) -> None:
    print(str(msg), flush=True)

def storage_options() -> dict:
    """Storage options for deltalake S3 access (credentials come from the role)."""
    region = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
    return {"AWS_REGION": region} if region else {}

# ----- Core Logic ----- #
def read_table(uri: str, workflow_alts) -> pd.DataFrame:
    """Read a Delta table filtered to the given workflow_alt values."""
    workflow_alts = [workflow_alts] if isinstance(workflow_alts, str) else list(workflow_alts)
    log_print(f"Reading {uri} where workflow_alt in {workflow_alts}")
    df = io_ops.read_delta_as_pandas(
        uri,
        filters=[("workflow_alt", "in", workflow_alts)],
        storage_options=storage_options(),
    )
    counts = df["workflow_alt"].value_counts().to_dict() if "workflow_alt" in df.columns else {}
    log_print(f"Rows read: {len(df)} {counts}")
    return df

def to_legacy_text(df: pd.DataFrame) -> pd.DataFrame:
    """Keep the CSV's text format now that the results table is typed:
    file lists as Python list text (as v2.1 stored them), timestamps as ISO
    8601, and integer columns without a trailing '.0' when they hold nulls."""
    df = df.copy()
    for f in schemas.RESULTS_FIELDS:
        if f.name not in df.columns:
            continue
        col = df[f.name]
        if f.type == schemas.STRING_LIST:
            df[f.name] = col.map(lambda v: str([str(x) for x in v]) if isinstance(v, (list, tuple, np.ndarray)) else v)
        elif f.type == schemas.TIMESTAMP:
            df[f.name] = pd.to_datetime(col, utc=True).map(lambda t: t.isoformat() if pd.notna(t) else None)
        elif f.type == schemas.INT64:
            df[f.name] = pd.to_numeric(col, errors="coerce").astype("Int64")
    return df

def write_csv(df: pd.DataFrame, bucket: str, key: str) -> str:
    """Serialize a DataFrame to CSV and upload it to S3."""
    buf = io.StringIO()
    df.to_csv(buf, index=False)
    body = buf.getvalue().encode("utf-8")
    S3.put_object(Bucket=bucket, Key=key, Body=body, ContentType="text/csv")
    uri = f"s3://{bucket}/{key}"
    log_print(f"Wrote CSV ({len(body)} bytes, {len(df)} rows) to {uri}")
    return uri

# ----- Lambda Handler ----- #
def handler(event, context):
    try:
        df = read_table(SOURCE_TABLE_URI, WORKFLOW_ALT_VALUES)
    except Exception as e:
        log_print(f"Delta read failed: {e}")
        sys.exit(1)

    try:
        write_csv(to_legacy_text(df), RES_BUCKET, OUTPUT_KEY)
    except Exception as e:
        log_print(f"CSV write failed: {e}")
        sys.exit(1)

# ----- Optional Local Test ----- #
if __name__ == "__main__":
    handler({}, None)