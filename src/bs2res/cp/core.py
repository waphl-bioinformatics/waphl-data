#!/usr/bin/env python3
"""
BaseSpace -> results bucket copy job (AWS Batch, one job per run generation).

1. Loads the run and its FASTQ datasets for the generation chosen by gather.
2. Copies run-level files (sample sheet, RunInfo.xml, RunParameters.xml).
3. Merges each biosample's lane files into <sample>_R1.fastq.gz / _R2.fastq.gz,
   streamed straight into S3, and checks R1 and R2 hold the same read count.
4. Records everything in the metadata table (workflow=basespace,
   type=raw_reads), the parsed sample sheet in tables/samplesheet/, and a
   per-run manifest JSON; then marks the generation in the BaseSpace cache.

Every file of a generation shares one timestamp (the generation time), so a
requeue lands under new paths and never overwrites the previous generation.

Environment: BS_ENV, BS_RUN_ID, BS_RUN_NAME, BS_GENERATION, BS_GENERATION_TIME,
BS_FINGERPRINT, DEST_BUCKET, BASESPACE_SECRET_ARN, NOTIFY_TOPIC_ARN (optional).
"""
from __future__ import annotations

import json
import os
import sys
import traceback
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Dict, List, Optional, Tuple

import boto3
import pandas as pd

from bs2res import basespace as bs
from bs2res import fastq, samplesheet
from shared import data_processing, io_ops, notify
from shared.aws_ops import log_print

WORKFLOW = "basespace"
MAX_WORKERS = int(os.environ.get("MAX_WORKERS", "4"))
COUNT_READS = os.environ.get("COUNT_READS", "true").lower() not in ("0", "false", "no")
PART_SIZE = int(os.environ.get("PART_SIZE_MB", "64")) * 1024 * 1024
READS = tuple(r.strip().upper() for r in os.environ.get("BS_READS", "R1,R2").split(",") if r.strip())

RAW_PREFIX = io_ops.RAW_PREFIX


# ---------------------------------------------------------------------------
# Paths and rows
# ---------------------------------------------------------------------------
def dest_key(sample: str, run: str, filename: str, ts: int) -> str:
    return (f"{RAW_PREFIX}/id={sample}/workflow={WORKFLOW}/run={run}/"
            f"file={filename}/timestamp={ts}/{filename}")


def meta_row(sample: str, run: str, filename: str, ts: int, ftype: str, origin: str, bucket: str) -> Dict[str, Any]:
    row = {
        "id": sample, "workflow": WORKFLOW, "run": run, "file": filename, "timestamp": ts,
        "reportable": False,          # read sets are tracked, not reviewed on Inspect Results
        "type": ftype, "origin": origin,
        "current": f"s3://{bucket}/{dest_key(sample, run, filename, ts)}",
    }
    return data_processing.standardize_data(row, default_columns=data_processing.FILES_TABLE_KEYS)


def origin_uri(env: str, run_id: str, what: str) -> str:
    return f"basespace://{env}/runs/{run_id}/{what}"


def run_level_type(name: str) -> str:
    low = name.lower()
    if low.startswith("samplesheet"):
        return "samplesheet"
    if low.endswith("_manifest.json"):
        return "manifest"
    return "run_info"


def samplesheet_rows(sheet: Dict[str, Any], *, env: str, run_id: str, run: str, generation: str, ts: int,
                     sheet_path: str, samples_seen: Dict[str, str]) -> List[Dict[str, Any]]:
    """One row per sample sheet sample, keyed by the id used in the metadata table.

    `samples_seen` maps BaseSpace biosample name -> metadata id (sanitized).
    Samples in the sheet with no transferred reads are still recorded.
    """
    by_lower = {k.lower(): v for k, v in samples_seen.items()}
    rows = []
    for rec in sheet.get("samples", []):
        sid = rec["id"]
        meta_id = samples_seen.get(sid) or by_lower.get(sid.lower()) \
            or samples_seen.get(rec.get("sample_name") or "") or fastq.sanitize(sid)
        rows.append({
            "env": env, "run_id": run_id, "run": run, "generation": generation, "timestamp": ts,
            "id": meta_id, "id_alt": data_processing.assign_alt_id(meta_id, run) or "",
            "sample_name": rec.get("sample_name") or sid, "project": rec.get("project"),
            "lanes": rec.get("lanes") or None, "index": rec.get("index"), "index2": rec.get("index2"),
            "description": rec.get("description"), "applications": rec.get("applications") or None,
            "samplesheet_version": sheet.get("version"), "samplesheet": sheet_path,
            "header": json.dumps(sheet.get("header") or {}, sort_keys=True),
            "reads": json.dumps(sheet.get("reads") or {}, sort_keys=True),
            "settings": json.dumps(sheet.get("settings") or {}, sort_keys=True),
            "extras": json.dumps(rec.get("extras") or {}, sort_keys=True),
            "parser_version": sheet.get("parser_version"),
        })
    return rows


# ---------------------------------------------------------------------------
# Transfer
# ---------------------------------------------------------------------------
def s3_size(s3, bucket: str, key: str) -> Optional[int]:
    try:
        return int(s3.head_object(Bucket=bucket, Key=key)["ContentLength"])
    except Exception:
        return None


def copy_run_files(client, s3, bucket, run, run_id, ts, files) -> Tuple[List[dict], Optional[str], Optional[str]]:
    """Copy the sample sheet and run XMLs. Returns (meta rows, sheet text, sheet path)."""
    rows, sheet_text, sheet_path = [], None, None
    sheet = bs.pick_samplesheet(files)
    wanted = [f for f in files if f.get("Name") in bs.RUN_LEVEL_FILES]
    if sheet:
        wanted.insert(0, sheet)
    for f in wanted:
        name = fastq.sanitize(f["Name"])
        data = client.read_bytes(f)
        key = dest_key("", run, name, ts)
        s3.put_object(Bucket=bucket, Key=key, Body=data)
        row = meta_row("", run, name, ts, run_level_type(name), origin_uri(client.name, run_id, f"files/{f.get('Id')}"), bucket)
        rows.append(row)
        if f is sheet:
            sheet_text = data.decode("utf-8-sig", "replace")
            sheet_path = row["current"]
    return rows, sheet_text, sheet_path


def merge_sample(client, s3, bucket, run, ts, sample_id, by_read) -> Dict[str, Any]:
    """Merge one sample's lane files per read. Returns a manifest entry."""
    out = {"id": sample_id, "files": {}, "ok": True, "error": None}
    for read, files in sorted(by_read.items()):
        name = fastq.merged_name(sample_id, read)
        key = dest_key(sample_id, run, name, ts)
        expected = sum(int(f["size"]) for f in files if f.get("size") is not None)
        entry = {"name": name, "key": key, "lanes": [f["lane"] for f in files],
                 "sources": [f["name"] for f in files], "expected_bytes": expected}
        existing = s3_size(s3, bucket, key)
        if existing is not None and existing == expected and not COUNT_READS:
            entry.update(bytes=existing, reads=None, skipped=True)
        else:
            res = fastq.stream_merge_to_s3(s3, bucket, key, files, lambda f: client.open_stream(f["file"]),
                                           part_size=PART_SIZE, count_reads=COUNT_READS)
            entry.update(res, skipped=False)
            if res["bytes"] != expected:
                out.update(ok=False, error=f"{name}: {res['bytes']} bytes written, {expected} expected")
        out["files"][read] = entry
    counts = {r: e.get("reads") for r, e in out["files"].items() if r in ("R1", "R2")}
    if len(counts) == 2 and None not in counts.values() and counts["R1"] != counts["R2"]:
        out.update(ok=False, error=f"R1 has {counts['R1']} reads, R2 has {counts['R2']}")
    if "R1" not in out["files"]:
        out.update(ok=False, error="no R1 files")
    return out


def collect_fastqs(client, datasets) -> Dict[str, Dict[str, List[Dict[str, Any]]]]:
    files = []
    for ds in datasets:
        sample = bs.dataset_sample_name(ds)
        for f in client.dataset_files(ds["Id"]):
            files.append({"name": f.get("Name"), "size": f.get("Size"), "sample": sample,
                          "dataset_id": ds.get("Id"), "file": f})
    return fastq.group_files(files, reads=READS)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def run_transfer(client, s3, bucket: str, run_id: str, generation: Optional[str], ts: Optional[int],
                 run: Optional[str] = None) -> Dict[str, Any]:
    run_obj = client.get_run(run_id)
    run = fastq.sanitize(run or bs.run_name(run_obj))
    gens = [d for d in client.fastq_datasets(run_id)]
    latest = bs.latest_generation(gens)
    if generation:
        datasets = [d for d in gens if str(bs.appsession_of(d).get("Id")) == str(generation)
                    and not bs.dataset_sample_name(d).lower().startswith(bs.UNDETERMINED)]
    else:
        datasets = latest["datasets"] if latest else []
        generation = latest["generation"] if latest else ""
    if not datasets:
        raise RuntimeError(f"No FASTQ datasets for run {run_id} generation {generation}")
    ts = int(ts or max(bs.to_epoch(d.get("DateCreated")) for d in datasets))
    log_print(f"Run {run} ({run_id}) generation {generation}: {len(datasets)} dataset(s), timestamp {ts}")

    meta_rows, sheet_text, sheet_path = copy_run_files(client, s3, bucket, run, run_id, ts, client.run_files(run_id))

    groups = collect_fastqs(client, datasets)
    ids = {name: fastq.sanitize(name) for name in groups}
    clash = [i for i in set(ids.values()) if list(ids.values()).count(i) > 1]
    if clash:
        raise RuntimeError(f"Biosample names collide after sanitizing: {clash}")
    log_print(f"Merging lanes for {len(groups)} sample(s)")

    results = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futs = {pool.submit(merge_sample, client, s3, bucket, run, ts, ids[name], by_read): name
                for name, by_read in groups.items()}
        for fut in as_completed(futs):
            name = futs[fut]
            try:
                results.append({**fut.result(), "biosample": name})
            except Exception as e:
                log_print(f"ERROR merging {name}: {e}")
                results.append({"id": ids[name], "biosample": name, "ok": False, "error": str(e), "files": {}})

    for r in sorted(results, key=lambda x: x["id"]):
        if not r["ok"]:
            log_print(f"  {r['id']}: FAILED ({r['error']}) -- not recorded")
            # Don't leave merged files without metadata rows (validate M2).
            for e in r["files"].values():
                if e.get("key"):
                    s3.delete_object(Bucket=bucket, Key=e["key"])
            continue
        for read, e in sorted(r["files"].items()):
            meta_rows.append(meta_row(r["id"], run, e["name"], ts, "raw_reads",
                                      origin_uri(client.name, run_id, f"generations/{generation}/{r['biosample']}/{read}"),
                                      bucket))

    sheet_rows: List[Dict[str, Any]] = []
    sheet = None
    if sheet_text:
        sheet = samplesheet.parse_and_normalize(sheet_text)
        for w in sheet["warnings"]:
            log_print(f"  sample sheet: {w}")
        sheet_rows = samplesheet_rows(sheet, env=client.name, run_id=run_id, run=run, generation=generation,
                                      ts=ts, sheet_path=sheet_path, samples_seen=ids)
    else:
        log_print("  no sample sheet found for this run")

    manifest = {
        "env": client.name, "run_id": run_id, "run": run, "generation": generation, "timestamp": ts,
        "run_info": {k: run_obj.get(k) for k in ("Name", "ExperimentName", "Status", "DateCreated",
                                                 "InstrumentName", "InstrumentType", "FlowcellBarcode")},
        "samplesheet": sheet_path, "samplesheet_version": sheet.get("version") if sheet else None,
        "samplesheet_warnings": sheet.get("warnings") if sheet else [],
        "samples": sorted(results, key=lambda x: x["id"]),
    }
    man_name = f"{run}_manifest.json"
    s3.put_object(Bucket=bucket, Key=dest_key("", run, man_name, ts),
                  Body=json.dumps(manifest, indent=2, default=str).encode())
    meta_rows.append(meta_row("", run, man_name, ts, "manifest", origin_uri(client.name, run_id, f"generations/{generation}"), bucket))

    write_tables(bucket, meta_rows, sheet_rows)
    ok = [r for r in results if r["ok"]]
    status = "complete" if results and len(ok) == len(results) else ("partial" if ok else "failed")
    return {"status": status, "run": run, "generation": generation, "timestamp": ts,
            "samples": len(results), "ok": len(ok), "failed": [r for r in results if not r["ok"]],
            "meta_rows": meta_rows, "manifest": manifest}


def write_tables(bucket: str, meta_rows: List[dict], sheet_rows: List[dict]) -> None:
    if meta_rows:
        df = data_processing.clean_dataframe(pd.DataFrame(meta_rows))
        io_ops.write_delta(df=df, uri=f"s3://{bucket}/{io_ops.FILES_PREFIX}",
                           key_cols=data_processing.FILES_TABLE_MERGE_KEYS,
                           partition_by=data_processing.FILES_TABLE_PARTITIONS, table="metadata",
                           update_cols=data_processing.FILES_TABLE_INGEST_UPDATE_COLS)
        log_print(f"Wrote {len(df)} metadata row(s)")
    if sheet_rows:
        io_ops.write_delta(df=pd.DataFrame(sheet_rows), uri=f"s3://{bucket}/{io_ops.SAMPLESHEET_PREFIX}",
                           key_cols=data_processing.SAMPLESHEET_TABLE_MERGE_KEYS,
                           partition_by=data_processing.SAMPLESHEET_TABLE_PARTITIONS, table="samplesheet")
        log_print(f"Wrote {len(sheet_rows)} sample sheet row(s)")


def write_cache_status(bucket: str, status: str) -> None:
    row = {
        "env": os.environ.get("BS_ENV", ""), "run_id": os.environ.get("BS_RUN_ID", ""),
        "run": os.environ.get("BS_RUN_NAME", ""), "generation": os.environ.get("BS_GENERATION", ""),
        "fingerprint": os.environ.get("BS_FINGERPRINT", ""),
        "generation_time": os.environ.get("BS_GENERATION_TIME", ""), "transfer_status": status,
    }
    if not row["fingerprint"]:
        log_print("No BS_FINGERPRINT: manual run, cache not updated")
        return
    df = pd.DataFrame([row])[data_processing.BASESPACE_CACHE_TABLE_KEYS].astype(str)
    io_ops.write_delta(df=df, uri=f"s3://{bucket}/{io_ops.BASESPACE_CACHE_PREFIX}",
                       key_cols=data_processing.BASESPACE_CACHE_TABLE_MERGE_KEYS,
                       partition_by=data_processing.BASESPACE_CACHE_TABLE_PARTITIONS)
    log_print(f"Cache status: {status}")


def notify_result(env: str, run_id: str, result: Dict[str, Any]) -> None:
    failed = [f"{r['id']}: {r['error']}" for r in result.get("failed", [])]
    body = "\n\n".join(x for x in [
        f"BaseSpace run transferred.\n\n"
        f"Environment: {env}\n"
        f"Run:         {result.get('run')} ({run_id})\n"
        f"Generation:  {result.get('generation')}\n"
        f"Status:      {result['status']}\n"
        f"Samples:     {result.get('ok', 0)} of {result.get('samples', 0)} recorded",
        notify.list_block("Samples not recorded", failed),
    ] if x)
    notify.publish(f"BaseSpace transfer {result['status']}: {result.get('run')}", body)


def main() -> int:
    bucket = os.environ.get("DEST_BUCKET")
    env_name, run_id = os.environ.get("BS_ENV"), os.environ.get("BS_RUN_ID")
    if not (bucket and env_name and run_id):
        log_print("DEST_BUCKET, BS_ENV and BS_RUN_ID are required")
        return 2
    gen = os.environ.get("BS_GENERATION") or None
    ts = int(os.environ["BS_GENERATION_TIME"]) if os.environ.get("BS_GENERATION_TIME") else None
    try:
        client = bs.BaseSpace(bs.get_environment(env_name))
        result = run_transfer(client, boto3.client("s3"), bucket, run_id, gen, ts,
                              run=os.environ.get("BS_RUN_NAME") or None)
    except Exception as e:
        traceback.print_exc()
        result = {"status": "failed", "run": os.environ.get("BS_RUN_NAME"), "generation": gen,
                  "failed": [{"id": "(run)", "error": str(e)}]}
    write_cache_status(bucket, result["status"])
    notify_result(env_name, run_id, result)
    log_print(f"Transfer finished with status: {result['status']}")
    return 0 if result["status"] != "failed" else 1


if __name__ == "__main__":
    sys.exit(main())
