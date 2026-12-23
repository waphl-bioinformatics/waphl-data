#!/usr/bin/env python3
"""
One-off: recover historic_amd raw reads that were stored without a run folder.

Reads repair_overview.csv (from `repair_results.py --overview`) and, for each
row missing raw reads whose run is historic_amd, looks in the data dir for
the sample's FASTQ files written without the run= level:

    data/id=<sample>/workflow=<w>/file=<f>/[timestamp=<ts>/]<f>      (misplaced)
    data/id=<sample>/workflow=<w>/run=historic_amd/file=<f>/timestamp=<ts>/<f>

Every workflow folder of the sample's id and id_alt is searched, but only for
workflows that belong to the row's workflow (phoenix rows: phoenix folders).
Only raw reads are copied:

  - a file the metadata table records as type raw_reads counts;
  - a file it records as any other type doesn't;
  - an unrecorded file counts only if its name looks like a raw read file:
    <sample>_R1/_R2 or _1/_2 (optionally _001), .fastq/.fq, optionally .gz,
    with no processing marker (trim, clean, filtered, unclassified, host,
    paired/unpaired, ...).

The newest copy of each file name is used. When the misplaced path has no
timestamp= folder, the object's last-modified time is used for the new one.

With --apply each file is copied to the proper run path (the misplaced copy is
left where it is) and a metadata row is added for the copy (type raw_reads,
reportable, inspected by recover_misplaced_reads, origin
"recovered:<misplaced path>"). Copies already recorded in the metadata table
are skipped. The results table isn't touched: run repair_results.py again
afterwards and it fills raw_reads from these metadata rows.

Dry run by default: writes recover_misplaced_reads.csv with what it found and
would copy. The metadata table's version is printed before writing (to undo:
DeltaTable(uri).restore(version); the copied objects stay in place).

Usage (repo root; AWS credentials for the results bucket):
  PYTHONPATH=src python helpers/recover_misplaced_reads.py --bucket <res-bucket>
  PYTHONPATH=src python helpers/recover_misplaced_reads.py --bucket <res-bucket> --apply
"""
from __future__ import annotations

import argparse
import os
import re
import shutil
import sys
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent
for p in (Path.cwd() / "src", HERE.parent / "src", HERE):
    if p.is_dir() and str(p) not in sys.path:
        sys.path.insert(0, str(p))

from shared import data_processing as dp, file_typing, io_ops  # noqa: E402
from repair_results import Store  # noqa: E402

RUN = "historic_amd"
BY = "recover_misplaced_reads"
# data/id=<id>/workflow=<w>/file=<f>/[timestamp=<ts>/]<name>  -- no run= level
MISPLACED_RX = re.compile(r"(?:^|/)data/id=(?P<id>[^/]*)/workflow=(?P<workflow>[^/]*)/file=(?P<file>[^/]*)/"
                          r"(?:timestamp=(?P<ts>\d+)/)?(?P<name>[^/]+)$")
RAW_NAME_RX = re.compile(r"[._-]R?[12](?:_001)?\.(?:fastq|fq)(?:\.gz)?$", re.IGNORECASE)
PROCESSED_RX = re.compile(r"trim|clean|filter|unclassified|classified|host|unpaired|paired|merged|"
                          r"kraken|subsampl|downsampl|dedup|qc", re.IGNORECASE)


def truthy(v) -> bool:
    return str(v).strip().lower() in ("true", "1", "yes")


def raw_reads_verdict(path: str, name: str, recorded_types: dict) -> str:
    """'raw_reads' to copy, else why not: what the metadata table says, or the name."""
    t = recorded_types.get(path)
    if t:
        return "raw_reads" if t == file_typing.READS_TYPE else f"recorded as {t}"
    if not RAW_NAME_RX.search(name):
        return "name isn't an R1/R2 read file"
    if PROCESSED_RX.search(name):
        return "name looks processed"
    return "raw_reads"


def last_modified(store: Store, path: str) -> int:
    if store.local:
        return int(os.path.getmtime(path))
    b, _, k = path[5:].partition("/")
    return int(store.s3.head_object(Bucket=b, Key=k)["LastModified"].timestamp())


def find_misplaced(store: Store, ids, workflow_alt: str):
    """Newest copy of each FASTQ stored without a run folder, for these ids, in
    workflow folders that belong to workflow_alt."""
    found = {}
    for sid in dict.fromkeys(i for i in ids if i):
        for path in store.list(f"{io_ops.RAW_PREFIX}/id={sid}/"):
            m = MISPLACED_RX.search(path.replace(os.sep, "/"))
            if not m or m.group("name") != m.group("file") or not file_typing.READS_RX.search(m.group("file")):
                continue
            if dp.assign_alt_workflow(m.group("workflow")) != workflow_alt:
                continue
            ts = int(m.group("ts")) if m.group("ts") else last_modified(store, path)
            rec = {"id": m.group("id"), "workflow": m.group("workflow"), "file": m.group("file"),
                   "timestamp": ts, "path": path, "had_timestamp": bool(m.group("ts"))}
            prev = found.get(rec["file"])
            if prev is None or rec["timestamp"] > prev["timestamp"]:
                found[rec["file"]] = rec
    return sorted(found.values(), key=lambda r: r["file"])


def copy(store: Store, src: str, dst: str) -> None:
    if store.local:
        os.makedirs(os.path.dirname(dst), exist_ok=True)
        shutil.copy2(src, dst)
        return
    sb, _, sk = src[5:].partition("/")
    db, _, dk = dst[5:].partition("/")
    store.s3.copy({"Bucket": sb, "Key": sk}, db, dk)      # managed copy: handles files over 5 GB


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bucket", required=True, help="results bucket (or a local folder)")
    ap.add_argument("--overview", default="repair_overview.csv", help="from repair_results.py --overview")
    ap.add_argument("--out", default="recover_misplaced_reads.csv")
    ap.add_argument("--apply", action="store_true", help="copy the reads and add metadata rows (default: dry run)")
    a = ap.parse_args(argv)

    ov = pd.read_csv(a.overview, dtype=str, keep_default_na=False)
    todo = ov[ov["missing_raw_reads"].map(truthy) & (ov["run"] == RUN)]
    print(f"{len(todo)} row(s) missing raw reads in {RUN} (of {len(ov)} in {a.overview})")
    if todo.empty:
        return 0

    store = Store(a.bucket)
    meta_uri = store.uri(io_ops.FILES_PREFIX)
    meta = io_ops.read_delta_as_pandas(meta_uri, filters=[("workflow_alt", "in", sorted(set(todo["workflow_alt"])))])
    for c in ("id", "id_alt", "workflow", "workflow_alt", "run", "current", "type"):
        meta[c] = meta[c].where(meta[c].notna(), "").astype(str)
    recorded = set(meta["current"])
    recorded_types = dict(zip(meta["current"], meta["type"]))
    now = pd.Timestamp.now(tz="UTC")

    report, new_rows, copies = [], {}, []
    for r in todo.itertuples(index=False):
        base = {"workflow_alt": r.workflow_alt, "run": r.run, "id": r.id, "id_alt": r.id_alt}
        raw = []
        for h in find_misplaced(store, [r.id, r.id_alt], r.workflow_alt):
            why = raw_reads_verdict(h["path"], h["file"], recorded_types)
            if why == "raw_reads":
                raw.append(h)
            else:
                report.append(base | {"status": "not_raw_reads", "detail": why, "source": h["path"],
                                      "destination": ""})
        if not raw:
            report.append(base | {"status": "not_found", "detail": "no misplaced raw read files for this sample",
                                  "source": "", "destination": ""})
            continue
        # The workflow folder the sample's historic_amd rows already use, else the misplaced file's.
        mine = meta[(meta["workflow_alt"] == r.workflow_alt) & (meta["run"] == r.run)
                    & ((meta["id"] == r.id) | (meta["id_alt"] == r.id_alt))]
        workflow = next((w for w in mine["workflow"] if w), "")
        for h in raw:
            w = workflow or h["workflow"]
            dst = store.uri(f"{io_ops.RAW_PREFIX}/id={r.id}/workflow={w}/run={r.run}/file={h['file']}/"
                            f"timestamp={h['timestamp']}/{h['file']}")
            detail = "" if h["had_timestamp"] else "timestamp from the object's last-modified time"
            if dst in recorded or dst in new_rows:
                report.append(base | {"status": "already_recorded", "detail": detail, "source": h["path"],
                                      "destination": dst})
                continue
            row = dp.standardize_data({
                "id": r.id, "workflow": w, "run": r.run, "file": h["file"], "timestamp": h["timestamp"],
                "reportable": True, "type": file_typing.READS_TYPE,
                "origin": f"recovered:{h['path']}", "current": dst,
            }, default_columns=dp.FILES_TABLE_KEYS)
            row.update(inspected=True, inspected_by=BY, inspected_at=now)
            new_rows[dst] = row
            copies.append((h["path"], dst))
            report.append(base | {"status": "copied" if a.apply else "would_copy", "detail": detail,
                                  "source": h["path"], "destination": dst})

    rep = pd.DataFrame(report, columns=["workflow_alt", "run", "id", "id_alt", "status", "detail",
                                        "source", "destination"])
    rep.to_csv(a.out, index=False)
    print("\nBy status:")
    print(rep.groupby("status").size().rename("files/rows").to_string())
    n_samples = rep[rep["status"].isin(["copied", "would_copy"])]["id"].nunique()
    print(f"\n{len(copies)} file(s) for {n_samples} sample(s) {'copied' if a.apply else 'to copy'}. Report: {a.out}")

    if not a.apply:
        print("Dry run: add --apply to copy and record them.")
        return 0
    if not copies:
        return 0
    for i, (src, dst) in enumerate(copies, 1):
        copy(store, src, dst)
        if i % 50 == 0 or i == len(copies):
            print(f"  copied {i}/{len(copies)}")
    try:
        from deltalake import DeltaTable
        print(f"metadata table version before writing: {DeltaTable(meta_uri).version()}")
    except Exception:
        pass
    df = dp.clean_dataframe(pd.DataFrame(list(new_rows.values())))
    io_ops.write_delta(df, meta_uri, key_cols=dp.FILES_TABLE_MERGE_KEYS, partition_by=dp.FILES_TABLE_PARTITIONS,
                       table="metadata", update_cols=dp.FILES_TABLE_INGEST_UPDATE_COLS)
    print(f"added {len(df)} metadata row(s). Run repair_results.py again to fill raw_reads in the results table.")
    return 0


if __name__ == "__main__":
    sys.exit(main())