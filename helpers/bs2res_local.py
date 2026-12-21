#!/usr/bin/env python3
"""
Run the BaseSpace sync (bs2res) on this machine, step by step, to see where it fails.

Uses the same code as the gather Lambda and the copy Batch job, against the
real BaseSpace API, but writes nothing to AWS: no Batch jobs, no cache, no
results bucket. `copy` writes merged FASTQs and the tables to a local folder.

  PYTHONPATH=src python helpers/bs2res_local.py runs    [--env main] [--days 30]
  PYTHONPATH=src python helpers/bs2res_local.py inspect --env main --run 338786472
  PYTHONPATH=src python helpers/bs2res_local.py copy    --env main --run 338786472 --out ./bs2res-test --samples 2

  runs     list the runs gather would check
  inspect  every step gather and the copy job take for one run, without copying:
           run details, FASTQ generations, dataset files grouped by sample and
           read, files that don't match the Illumina naming pattern, the
           sample sheet, and the fingerprint
  copy     the copy job for one run, into --out (data/..., tables/metadata,
           tables/samplesheet, the run manifest). --samples N copies only the
           first N samples, so a test doesn't download a whole run.

BaseSpace tokens: --basespace-file (local JSON, same format as the secret),
else BASESPACE_ENVIRONMENTS, else the stack's secret (needs WAPHL_STACK and AWS
credentials). Settings (dataset types, run statuses, ...) come from the stack's
config when WAPHL_STACK is set, else the defaults; --dataset-types overrides.
"""
from __future__ import annotations

import argparse
import os
import sys
import time
import traceback
from pathlib import Path

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from bs2res import basespace as bs  # noqa: E402
from bs2res import fastq, samplesheet  # noqa: E402
from shared import config  # noqa: E402


# ---------------------------------------------------------------------------
# Output helpers
# ---------------------------------------------------------------------------
def step(title: str) -> None:
    print(f"\n== {title}")


def fail(what: str, e: Exception) -> None:
    print(f"   FAILED: {what}: {e}")
    if os.environ.get("BS2RES_LOCAL_TRACEBACK"):
        traceback.print_exc()


def human(n) -> str:
    n = float(n or 0)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024:
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} PB"


# ---------------------------------------------------------------------------
# A folder that stands in for the results bucket
# ---------------------------------------------------------------------------
class LocalS3:
    """The S3 calls the copy job makes, writing to a local folder."""

    def __init__(self, root: Path):
        self.root = Path(root)
        self._uploads = {}

    def _path(self, key: str) -> Path:
        p = self.root / key
        p.parent.mkdir(parents=True, exist_ok=True)
        return p

    def create_multipart_upload(self, Bucket, Key, **kw):
        uid = f"u{len(self._uploads) + 1}"
        tmp = self._path(Key + f".{uid}.part")
        tmp.write_bytes(b"")
        self._uploads[uid] = (Key, tmp)
        return {"UploadId": uid}

    def upload_part(self, Bucket, Key, UploadId, PartNumber, Body):
        with open(self._uploads[UploadId][1], "ab") as fh:
            fh.write(Body)
        return {"ETag": f'"{PartNumber}"'}

    def complete_multipart_upload(self, Bucket, Key, UploadId, MultipartUpload):
        key, tmp = self._uploads.pop(UploadId)
        os.replace(tmp, self._path(key))

    def abort_multipart_upload(self, Bucket, Key, UploadId):
        key, tmp = self._uploads.pop(UploadId, (None, None))
        if tmp and Path(tmp).exists():
            Path(tmp).unlink()

    def put_object(self, Bucket, Key, Body, **kw):
        self._path(Key).write_bytes(Body if isinstance(Body, bytes) else Body.encode())

    def head_object(self, Bucket, Key):
        p = self.root / Key
        if not p.exists():
            raise FileNotFoundError(Key)
        return {"ContentLength": p.stat().st_size}

    def delete_object(self, Bucket, Key):
        p = self.root / Key
        if p.exists():
            p.unlink()


# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------
def client_for(env_name: str) -> bs.BaseSpace:
    envs = bs.load_environments()
    names = [e["name"] for e in envs]
    if env_name not in names:
        raise SystemExit(f"Environment {env_name!r} isn't configured; configured: {names}")
    return bs.BaseSpace(bs.get_environment(env_name, envs))


def cmd_runs(client, days: int) -> int:
    since = int(time.time()) - days * 86400
    statuses = tuple(config.settings().bs2res.run_statuses)
    step(f"Runs created in the last {days} days with status {list(statuses)} ({client.name}, {client.api})")
    try:
        all_runs = client.list_runs(since=since, statuses=())
    except Exception as e:
        fail("listing runs (v1pre3/users/current/runs)", e)
        return 1
    if not all_runs:
        print("   none: the token's user can't see any runs created in that window")
        return 0
    for r in all_runs:
        mark = "  " if str(r.get("Status")) in statuses else "x "
        print(f"   {mark}{r.get('Id'):>12}  {bs.run_name(r):40}  {r.get('Status', ''):12}  {r.get('DateCreated', '')}")
    print("   (x = skipped by gather: status not in bs2res.run_statuses)")
    return 0


def cmd_inspect(client, run_id: str) -> int:
    problems = 0

    step("Run")
    try:
        run = client.get_run(run_id)
        print(f"   name {bs.run_name(run)!r}, status {run.get('Status')}, created {run.get('DateCreated')}")
        if str(run.get("Status")) not in config.settings().bs2res.run_statuses:
            print(f"   NOTE: gather skips runs whose status isn't in {config.settings().bs2res.run_statuses}")
    except Exception as e:
        fail("v1pre3/runs/{id}", e)
        return 1

    types = config.settings().bs2res.dataset_types
    step(f"FASTQ datasets (v2/datasets?inputruns={run_id}&datasettypes={types})")
    try:
        datasets = client.fastq_datasets(run_id)
    except Exception as e:
        fail("listing datasets", e)
        return 1
    if not datasets:
        print("   none. Check without the type filter:")
        try:
            any_types = sorted({str((d.get("DatasetType") or {}).get("Id")) for d in client.fastq_datasets(run_id, dataset_types="")})
            print(f"   dataset types on this run: {any_types or 'none at all'}")
            print("   If a FASTQ type is listed, set it: helpers/waphl_config.py set bs2res.dataset_types=<type>")
        except Exception as e:
            fail("listing datasets without a type", e)
        return 1
    gens = {}
    for d in datasets:
        a = bs.appsession_of(d)
        gens.setdefault(str(a.get("Id") or "none"), []).append(d)
    for gid, items in gens.items():
        a = bs.appsession_of(items[0])
        print(f"   generation {gid}: {len(items)} dataset(s), app {a.get('Name')!r}, "
              f"status {a.get('ExecutionStatus')!r}, created {a.get('DateCreated')}")
    latest = bs.latest_generation(datasets)
    if not latest:
        print("   no usable generation (only Undetermined or deleted datasets)")
        return 1
    print(f"   newest: {latest['generation']} (complete: {latest['complete']}, timestamp {latest['time']})")
    statuses = {}
    for d in latest["datasets"]:
        statuses[bs.dataset_status(d) or "(none)"] = statuses.get(bs.dataset_status(d) or "(none)", 0) + 1
    print("   dataset upload statuses: " + ", ".join(f"{k} x{v}" for k, v in sorted(statuses.items())))
    if not latest["complete"]:
        problems += 1
        print("   NOTE: gather waits until this generation is complete (app session status / UploadStatus)")

    step("Dataset files, grouped by sample and read")
    files = []
    unmatched = []
    for d in latest["datasets"]:
        sample = bs.dataset_sample_name(d)
        try:
            dfiles = client.dataset_files(d["Id"])
        except Exception as e:
            fail(f"v2/datasets/{d['Id']}/files", e)
            problems += 1
            continue
        if not dfiles:
            print(f"   {sample}: dataset {d['Id']} ({d.get('Name')}) has no .fastq.gz files")
            problems += 1
        for f in dfiles:
            if not fastq.parse_fastq_name(f.get("Name", "")):
                unmatched.append(f"{sample}: {f.get('Name')}")
            files.append({"name": f.get("Name"), "size": f.get("Size"), "sample": sample})
    groups = fastq.group_files(files, reads=config.settings().bs2res.reads)
    for sample, by_read in sorted(groups.items()):
        parts = []
        for read, fl in sorted(by_read.items()):
            parts.append(f"{read}: {len(fl)} file(s), lanes {sorted({f['lane'] for f in fl})}, "
                         f"{human(sum(int(f['size'] or 0) for f in fl))}")
        missing = [r for r in config.settings().bs2res.reads if r not in by_read]
        print(f"   {sample} -> {fastq.merged_name(sample, 'R1')}  |  " + "; ".join(parts)
              + (f"  | MISSING {missing}" if missing else ""))
        problems += bool(missing)
    if unmatched:
        problems += 1
        print(f"   {len(unmatched)} file(s) don't match <Sample>_S<n>[_L<lane>]_<R1|R2|I1|I2>_<chunk>.fastq.gz "
              "and would be skipped:")
        for u in unmatched[:20]:
            print(f"     {u}")
    if not groups:
        print("   nothing to merge")
        return 1

    step("Run files and sample sheet (v2/runs/{id}/files)")
    md5 = ""
    try:
        rfiles = client.run_files(run_id)
        print(f"   {len(rfiles)} file(s): {', '.join(sorted(str(f.get('Name')) for f in rfiles)[:15])}")
        sheet_file = bs.pick_samplesheet(rfiles)
        if not sheet_file:
            print("   no SampleSheet*.csv: transfers still work, but no sample sheet metadata is recorded")
        else:
            import hashlib
            raw = client.read_bytes(sheet_file)
            md5 = hashlib.md5(raw).hexdigest()
            sheet = samplesheet.parse_and_normalize(raw.decode("utf-8-sig", "replace"))
            print(f"   {sheet_file.get('Name')}: version {sheet['version']}, {len(sheet['samples'])} sample(s), "
                  f"apps {sorted(sheet['settings'])}")
            for w in sheet["warnings"]:
                print(f"   warning: {w}")
            missing = [s for s in groups if not samplesheet.find_sample(sheet, s)]
            if missing:
                print(f"   NOTE: {len(missing)} transferred sample(s) not in the sheet: {missing[:10]}")
    except Exception as e:
        fail("reading run files / sample sheet", e)
        problems += 1

    step("Result")
    fp = bs.fingerprint(latest["generation"], [d.get("Id") for d in latest["datasets"]], md5)
    print(f"   run name in paths: {fastq.sanitize(bs.run_name(run))}")
    print(f"   fingerprint: {fp}")
    print("   OK: gather would submit this run" if not problems
          else f"   {problems} problem(s) above")
    return 0 if not problems else 1


def cmd_copy(client, run_id: str, out: Path, samples: int | None) -> int:
    from bs2res.cp import core
    from shared import data_processing as dp, io_ops
    import pandas as pd

    out = Path(out).resolve()
    out.mkdir(parents=True, exist_ok=True)
    s3 = LocalS3(out)

    original_collect = core.collect_fastqs

    def limited(client_, datasets):
        groups = original_collect(client_, datasets)
        if samples:
            keep = sorted(groups)[:samples]
            print(f"   copying {len(keep)} of {len(groups)} sample(s): {keep}")
            groups = {k: groups[k] for k in keep}
        return groups

    def write_local(bucket, meta_rows, sheet_rows):
        if meta_rows:
            df = dp.clean_dataframe(pd.DataFrame(meta_rows))
            io_ops.write_delta(df, str(out / "tables" / "metadata"), key_cols=dp.FILES_TABLE_MERGE_KEYS,
                               partition_by=dp.FILES_TABLE_PARTITIONS, table="metadata",
                               update_cols=dp.FILES_TABLE_INGEST_UPDATE_COLS)
            df.to_csv(out / "metadata_rows.csv", index=False)
        if sheet_rows:
            sdf = pd.DataFrame(sheet_rows)
            io_ops.write_delta(sdf, str(out / "tables" / "samplesheet"), key_cols=dp.SAMPLESHEET_TABLE_MERGE_KEYS,
                               partition_by=dp.SAMPLESHEET_TABLE_PARTITIONS, table="samplesheet")
            sdf.to_csv(out / "samplesheet_rows.csv", index=False)

    core.collect_fastqs, core.write_tables = limited, write_local
    step(f"Copy job for run {run_id} into {out}")
    try:
        result = core.run_transfer(client, s3, "local", run_id, None, None)
    except Exception as e:
        fail("copy job", e)
        traceback.print_exc()
        return 1
    finally:
        core.collect_fastqs = original_collect

    step("Result")
    print(f"   status {result['status']}: {result['ok']} of {result['samples']} sample(s) recorded")
    for f in result["failed"]:
        print(f"   FAILED {f['id']}: {f['error']}")
    for r in result["manifest"]["samples"]:
        for read, e in sorted(r.get("files", {}).items()):
            print(f"   {r['id']} {read}: {human(e.get('bytes'))}, {e.get('reads')} reads, lanes {e.get('lanes')}")
    print(f"   files under {out}/data, tables under {out}/tables, rows also in metadata_rows.csv / samplesheet_rows.csv")
    return 0 if result["status"] != "failed" else 1


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--basespace-file", help="local BaseSpace environments JSON (same format as the secret)")
    ap.add_argument("--dataset-types", help="override setting bs2res.dataset_types")
    ap.add_argument("--traceback", action="store_true", help="print full tracebacks for failures")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("runs")
    p.add_argument("--env", default=None, help="environment name (default: the first configured)")
    p.add_argument("--days", type=int, default=None, help="default: setting bs2res.lookback_days")
    for name in ("inspect", "copy"):
        p = sub.add_parser(name)
        p.add_argument("--env", default=None)
        p.add_argument("--run", required=True, help="BaseSpace run ID")
        if name == "copy":
            p.add_argument("--out", default="bs2res-test", help="local folder (default ./bs2res-test)")
            p.add_argument("--samples", type=int, help="copy only the first N samples")
            p.add_argument("--no-count-reads", action="store_true", help="skip the R1/R2 read-count check (faster)")
    a = ap.parse_args(argv)

    if a.traceback:
        os.environ["BS2RES_LOCAL_TRACEBACK"] = "1"
    if a.basespace_file:
        os.environ[config.BASESPACE_LOCAL_ENV] = Path(a.basespace_file).read_text()
    if a.dataset_types is not None:
        os.environ["BASESPACE_DATASET_TYPES"] = a.dataset_types
    if getattr(a, "no_count_reads", False):
        os.environ["COUNT_READS"] = "false"

    env_name = a.env or bs.load_environments()[0]["name"]
    client = client_for(env_name)
    if a.cmd == "runs":
        return cmd_runs(client, a.days or config.settings().bs2res.lookback_days)
    if a.cmd == "inspect":
        return cmd_inspect(client, a.run)
    return cmd_copy(client, a.run, Path(a.out), a.samples)


if __name__ == "__main__":
    sys.exit(main())
