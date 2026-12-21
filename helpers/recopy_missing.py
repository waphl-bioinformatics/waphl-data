#!/usr/bin/env python3
"""
Find metadata-table files whose copy under data/ is missing, and re-copy them
from their recorded `origin`.

Paths and the metadata table are not changed: each missing object is
re-created at exactly the `current` path the table already records.

For every metadata row:
  exists            `current` is in the results bucket
  would_copy        missing; origin exists (dry run)
  copied            missing; re-copied from origin (--apply)
  needs_restore     missing; origin is archived (Glacier Flexible Retrieval,
                    Deep Archive, Intelligent-Tiering archive tiers) and must
                    be restored before it can be copied (rerun with --restore)
  restore_requested restore started (--apply --restore); rerun later to copy
  restore_in_progress  a restore is already running; rerun later
  origin_missing    missing, and the origin no longer exists
  not_copyable      origin isn't s3:// or gs:// (e.g. Terra's generated
                    /tmp/terra_rows/... tables) and can't be fetched again
  failed            the copy raised an error (see `error`)

`source_changed` is True when the origin's last-modified time no longer
equals the row's `timestamp`: the origin was rewritten after the original
transfer, so the copy will be today's version of the file, not the one first
transferred. Use --skip-changed to leave those alone. (Applies to Nextflow
rows, whose timestamp is the source's last-modified time; Terra rows use the
submission time, so it's not reported for gs:// origins.)

Archived sources take two passes:
  1. --apply --restore   copies what it can and requests restores for the rest.
                         Files still waiting are saved to a pending manifest
                         (default s3://<bucket>/reports/recopy/pending.csv).
  2. --apply             if the manifest exists, only those files are processed
                         (no metadata scan or data/ listing): restored ones are
                         copied, ones still restoring stay in the manifest, and
                         expired restores are requested again automatically. The manifest is
                         rewritten with what's left and deleted when empty.
                         Use --rescan to ignore it and scan everything.

Restores default to Expedited (typically 1-5 minutes) for 1 day. Deep Archive
has no Expedited tier, so those use Standard (up to 12 h); if AWS has no
Expedited capacity at that moment, the request falls back to Standard. A
restored copy is only readable for --restore-days, so run pass 2 within
that window. Restores are charged per request and per GB, and Expedited
costs the most. Copies are written as STANDARD unless --dest-storage-class
is given; your results bucket's lifecycle rules then apply as usual.

Usage (repo root, AWS credentials that can read the source buckets and
write the results bucket's data/; s3:RestoreObject on the source bucket for
--restore):
  PYTHONPATH=src python helpers/recopy_missing.py --bucket <res-bucket>                 # dry run
  PYTHONPATH=src python helpers/recopy_missing.py --bucket <res-bucket> --workflow-alt phoenix --apply
  PYTHONPATH=src python helpers/recopy_missing.py --bucket <res-bucket> --apply --restore
  PYTHONPATH=src python helpers/recopy_missing.py --bucket <res-bucket> --apply     # minutes later: uses the manifest
  PYTHONPATH=src python helpers/recopy_missing.py --bucket <res-bucket> --apply \\
      --gcs-credentials <local key file or secret name>   # default: the stack's credentials secret

Writes a per-file report (default ./recopy_report.csv; rows that exist are
left out unless --report-all). Exit code 1 if anything is still missing.
"""
from __future__ import annotations

import argparse
import os
import sys
import tempfile
import threading
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed

import boto3
import pandas as pd
from boto3.s3.transfer import TransferConfig
from botocore.exceptions import ClientError
from deltalake import DeltaTable

DATA_PREFIX = "data/"
FILES_PREFIX = "tables/metadata"
COPY_CONFIG = TransferConfig(multipart_threshold=1024 ** 3, multipart_chunksize=256 * 1024 ** 2)
_local = threading.local()


def s3():
    if not hasattr(_local, "s3"):
        _local.s3 = boto3.client("s3")
    return _local.s3


def split_uri(uri: str):
    scheme, rest = uri.split("://", 1)
    bucket, _, key = rest.partition("/")
    return scheme, bucket, key


# ---------- existence ----------
def list_keys(bucket: str, prefix: str) -> set:
    keys = set()
    for page in s3().get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        keys.update(o["Key"] for o in page.get("Contents", []))
    return keys


def head_s3(bucket, key):
    try:
        return s3().head_object(Bucket=bucket, Key=key)
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
            return None
        raise


class GCS:
    def __init__(self, credentials: str | None, project: str | None):
        # A local key file or a secret name/ARN; else the stack's credentials
        # secret; else application default credentials.
        from shared import config
        info = config.google_credentials_info(source=credentials)
        creds = None
        if info is not None:
            import google.auth
            creds, _ = google.auth.load_credentials_from_dict(info)
        from google.cloud import storage  # only needed for gs:// origins
        self.client = storage.Client(project=project, credentials=creds)

    def blob(self, uri):
        _, bucket, key = split_uri(uri)
        b = self.client.bucket(bucket).blob(key)
        return b if b.exists() else None


# ---------- archive (Glacier) handling ----------
ARCHIVE_CLASSES = {"GLACIER", "DEEP_ARCHIVE"}
INT_ARCHIVE = {"ARCHIVE_ACCESS", "DEEP_ARCHIVE_ACCESS"}


def archive_state(head) -> str:
    """'' (readable now), 'archived', 'restoring' or 'restored'."""
    sc = head.get("StorageClass", "STANDARD")
    archived = sc in ARCHIVE_CLASSES or head.get("ArchiveStatus") in INT_ARCHIVE
    restore = head.get("Restore") or ""
    if 'ongoing-request="true"' in restore:
        return "restoring"
    if 'ongoing-request="false"' in restore:
        return "restored"
    return "archived" if archived else ""


def request_restore(bucket, key, head, days, tier):
    """Start a restore. Returns (status, tier used)."""
    if head.get("StorageClass") == "INTELLIGENT_TIERING":
        tiers = [None]  # Intelligent-Tiering archive tiers take no Days/tier; restored to the frequent tier
    elif tier == "Expedited" and head.get("StorageClass") == "DEEP_ARCHIVE":
        tiers = ["Standard"]  # Deep Archive has no Expedited tier
    elif tier == "Expedited":
        tiers = ["Expedited", "Standard"]  # fall back when Expedited capacity is unavailable
    else:
        tiers = [tier]
    for i, t in enumerate(tiers):
        req = {} if t is None else {"Days": days, "GlacierJobParameters": {"Tier": t}}
        try:
            s3().restore_object(Bucket=bucket, Key=key, RestoreRequest=req)
            return "restore_requested", t or "IntelligentTiering"
        except ClientError as e:
            code = e.response.get("Error", {}).get("Code")
            if code == "RestoreAlreadyInProgress":
                return "restore_in_progress", ""
            if code == "GlacierExpeditedRetrievalNotAvailable" and i + 1 < len(tiers):
                continue
            raise
    return "failed", ""


# ---------- copy ----------
def recopy(row, dest_bucket, gcs, apply, skip_changed, restore=None, dest_class=None):
    origin, current = str(row["origin"]), str(row["current"])
    rec = {"current": current, "origin": origin, "workflow_alt": row.get("workflow_alt", ""),
           "run": row.get("run", ""), "id": row.get("id", ""), "type": row.get("type", ""),
           "storage_class": "", "restore_tier": "", "source_changed": "", "status": "", "error": "",
           "timestamp": row.get("timestamp", "")}
    extra = {"StorageClass": dest_class} if dest_class else None
    _, _, dest_key = split_uri(current)
    try:
        if origin.startswith("s3://"):
            _, sb, sk = split_uri(origin)
            head = head_s3(sb, sk)
            if head is None:
                rec["status"] = "origin_missing"
                return rec
            changed = int(head["LastModified"].timestamp()) != int(row["timestamp"])
            rec["source_changed"] = changed
            rec["storage_class"] = head.get("StorageClass", "STANDARD") + (
                f"/{head['ArchiveStatus']}" if head.get("ArchiveStatus") else "")
            if changed and skip_changed:
                rec["status"] = "skipped_changed"
                return rec
            state = archive_state(head)
            if state == "restoring":
                rec["status"] = "restore_in_progress"
                return rec
            if state == "archived":
                if apply and restore:
                    rec["status"], rec["restore_tier"] = request_restore(sb, sk, head, restore["days"], restore["tier"])
                else:
                    rec["status"] = "needs_restore"
                return rec
            if apply:
                s3().copy({"Bucket": sb, "Key": sk}, dest_bucket, dest_key, Config=COPY_CONFIG, ExtraArgs=extra)
        elif origin.startswith("gs://"):
            if gcs is None:
                rec.update(status="failed", error="gs:// origin: Google credentials unavailable (stack secret, --gcs-credentials, or gcloud login)")
                return rec
            blob = gcs.blob(origin)
            if blob is None:
                rec["status"] = "origin_missing"
                return rec
            if apply:
                with blob.open("rb") as fh:  # stream; no local disk needed
                    s3().upload_fileobj(fh, dest_bucket, dest_key, Config=COPY_CONFIG, ExtraArgs=extra)
        else:
            rec["status"] = "not_copyable"
            return rec
        rec["status"] = "copied" if apply else "would_copy"
    except Exception as e:  # report and continue with the rest
        rec.update(status="failed", error=str(e)[:300])
    return rec


# ---------- pending manifest ----------
MANIFEST_COLS = ["current", "origin", "workflow_alt", "run", "id", "type", "timestamp"]
PENDING = {"restore_requested", "restore_in_progress", "needs_restore", "failed"}


def read_manifest(path):
    if path.startswith("s3://"):
        _, b, k = split_uri(path)
        if head_s3(b, k) is None:
            return None
        return pd.read_csv(s3().get_object(Bucket=b, Key=k)["Body"], dtype=str, keep_default_na=False)
    return pd.read_csv(path, dtype=str, keep_default_na=False) if os.path.exists(path) else None


def write_manifest(path, df):
    if path.startswith("s3://"):
        _, b, k = split_uri(path)
        if df.empty:
            s3().delete_object(Bucket=b, Key=k)
        else:
            s3().put_object(Bucket=b, Key=k, Body=df.to_csv(index=False).encode(), ContentType="text/csv")
    elif df.empty:
        if os.path.exists(path):
            os.remove(path)
    else:
        df.to_csv(path, index=False)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bucket", required=True, help="results bucket name")
    ap.add_argument("--metadata-uri", help="metadata Delta table (default s3://<bucket>/tables/metadata)")
    ap.add_argument("--workflow-alt", help="only this workflow_alt")
    ap.add_argument("--run", help="only this run")
    ap.add_argument("--apply", action="store_true", help="actually copy (default is a dry run)")
    ap.add_argument("--skip-changed", action="store_true",
                    help="don't copy when the origin was modified after the original transfer")
    ap.add_argument("--restore", action="store_true",
                    help="with --apply: request restores for archived (Glacier) origins")
    ap.add_argument("--restore-days", type=int, default=1, help="days a restored copy stays readable (default 1)")
    ap.add_argument("--restore-tier", default="Expedited", choices=["Expedited", "Standard", "Bulk"],
                    help="restore speed/cost (default Expedited; Deep Archive falls back to Standard)")
    ap.add_argument("--manifest", help="pending-files manifest (default s3://<bucket>/reports/recopy/pending.csv)")
    ap.add_argument("--rescan", action="store_true", help="ignore the pending manifest and scan the whole table")
    ap.add_argument("--dest-storage-class", help="storage class for re-copied objects (default STANDARD)")
    ap.add_argument("--gcs-credentials", help="Google credentials for gs:// origins: a local JSON key or a secret "
                                              "name/ARN (default: the stack's credentials secret)")
    ap.add_argument("--gcs-project", help="Google Cloud project for gs:// origins")
    ap.add_argument("--workers", type=int, default=16)
    ap.add_argument("--report", default="recopy_report.csv")
    ap.add_argument("--report-all", action="store_true", help="include rows that already exist")
    a = ap.parse_args(argv)

    manifest_path = a.manifest or f"s3://{a.bucket}/reports/recopy/pending.csv"
    pending = None if a.rescan else read_manifest(manifest_path)
    present_count = None

    if pending is not None and len(pending):
        # Rerun: only the files left over from the last run.
        if a.workflow_alt or a.run:
            print("NOTE: --workflow-alt/--run are ignored while a pending manifest exists (use --rescan)")
        print(f"pending manifest {manifest_path}: {len(pending):,} file(s)")
        pending["timestamp"] = pd.to_numeric(pending["timestamp"], errors="coerce").fillna(0).astype("int64")
        done = pending["current"].map(lambda c: head_s3(*split_uri(c)[1:]) is not None)
        if done.any():
            print(f"  {int(done.sum()):,} already present (copied since the last run)")
        meta = pending
        missing = pending[~done]
    else:
        uri = a.metadata_uri or f"s3://{a.bucket}/{FILES_PREFIX}"
        filters = [("workflow_alt", "=", a.workflow_alt)] if a.workflow_alt else None
        meta = DeltaTable(uri).to_pandas(filters=filters, columns=MANIFEST_COLS)
        if a.run:
            meta = meta[meta["run"].astype(str) == a.run]
        meta = meta.drop_duplicates("current").reset_index(drop=True)
        print(f"metadata rows to check: {len(meta):,}" + (f" (workflow_alt={a.workflow_alt})" if a.workflow_alt else ""))

        # One listing of data/ instead of a HEAD per row.
        print(f"listing s3://{a.bucket}/{DATA_PREFIX} ...")
        present = list_keys(a.bucket, DATA_PREFIX)
        keys = meta["current"].map(lambda c: split_uri(str(c))[2] if "://" in str(c) else "")
        wrong_bucket = meta["current"].map(lambda c: "://" not in str(c) or split_uri(str(c))[1] != a.bucket)
        missing = meta[~keys.isin(present) & ~wrong_bucket]
        present_count = len(meta) - len(missing) - int(wrong_bucket.sum())
        print(f"present: {present_count:,}   missing: {len(missing):,}"
              + (f"   not in this bucket (skipped): {int(wrong_bucket.sum()):,}" if wrong_bucket.any() else ""))

    gcs = None
    if missing["origin"].astype(str).str.startswith("gs://").any():
        try:
            gcs = GCS(a.gcs_credentials, a.gcs_project)
        except Exception as e:
            print(f"WARNING: no Google Cloud access ({e}); gs:// origins will be reported as failed")

    results = []
    with ThreadPoolExecutor(max_workers=a.workers) as pool:
        # Files from the pending manifest are there because restores were asked for,
        # so an expired 1-day restore is simply requested again.
        from_manifest = pending is not None and len(pending) > 0
        restore = {"days": a.restore_days, "tier": a.restore_tier} if (a.restore or from_manifest) else None
        futs = [pool.submit(recopy, r, a.bucket, gcs, a.apply, a.skip_changed, restore, a.dest_storage_class)
                for _, r in missing.iterrows()]
        for i, f in enumerate(as_completed(futs), 1):
            results.append(f.result())
            if i % 500 == 0:
                print(f"  {i:,}/{len(futs):,}")

    report = pd.DataFrame(results, columns=["current", "origin", "workflow_alt", "run", "id", "type", "timestamp",
                                            "storage_class", "restore_tier", "source_changed", "status", "error"])
    if a.apply:
        left = report[report["status"].isin(PENDING)][MANIFEST_COLS]
        write_manifest(manifest_path, left)
        manifest_note = (f"pending manifest: {len(left):,} file(s) saved to {manifest_path}" if len(left)
                         else f"pending manifest: nothing left; {manifest_path} removed (if it existed)")
    else:
        manifest_note = "pending manifest: unchanged (dry run)"
    if a.report_all:
        ok = meta[~meta.index.isin(missing.index)].assign(status="exists")
        report = pd.concat([ok, report], ignore_index=True)
    report.to_csv(a.report, index=False)

    counts = Counter(report["status"])
    print("\n" + ("APPLIED" if a.apply else "DRY RUN (nothing copied; rerun with --apply)"))
    for s in ("copied", "would_copy", "needs_restore", "restore_requested", "restore_in_progress",
              "skipped_changed", "origin_missing", "not_copyable", "failed"):
        if counts.get(s):
            print(f"  {s:<16}{counts[s]:>8,}")
    changed = int((report["source_changed"] == True).sum())  # noqa: E712
    if changed:
        print(f"\n  {changed:,} origin(s) were modified after the original transfer; "
              "their copy is the current version of the file (see source_changed).")
    by_wf = report[report["status"] != "exists"].groupby(["workflow_alt", "status"]).size()
    if len(by_wf):
        print("\nby workflow:\n" + by_wf.to_string())
    if counts.get("needs_restore"):
        print(f"\n  {counts['needs_restore']:,} archived origin(s) need a restore first: rerun with --apply --restore.")
    if counts.get("restore_requested") or counts.get("restore_in_progress"):
        tiers = Counter(report.loc[report["status"] == "restore_requested", "restore_tier"])
        tier_note = ", ".join(f"{t} {n:,}" for t, n in tiers.items() if t) or "already running"
        print(f"\n  Restores running ({tier_note}). Rerun with --apply once they finish: "
              "Expedited ~1-5 min, Standard 3-5 h (Deep Archive up to 12 h). "
              f"Restored copies are readable for {a.restore_days} day(s).")
    print(f"\n{manifest_note}")
    print(f"report: {a.report}")

    still_missing = len(report[report["status"].isin(["origin_missing", "not_copyable", "failed", "would_copy",
                                                      "skipped_changed", "needs_restore", "restore_requested",
                                                      "restore_in_progress"])])
    return 1 if still_missing else 0


if __name__ == "__main__":
    sys.exit(main())