#!/usr/bin/env python3
"""
One-off: recover raw reads for historic ARLN rows from the older run names.

Reads repair_overview.csv (from `repair_results.py --overview`) and, for each
row missing raw reads whose run is one of the historic ARLN runs below, looks
in the data dir for that sample's reads under the old run name:

    historic-arln_z-drive-samples  ->  z-drive-samples
    historic-arln_sra-samples      ->  sra-samples

Any workflow folder is searched (data/id=<sample>/workflow=*/run=<old run>/),
for the sample's id and its id_alt. Only raw reads are copied:

  - a file the metadata table records as type raw_reads counts;
  - a file it records as any other type doesn't;
  - an unrecorded file counts only if its name looks like a raw read file:
    <sample>_R1/_R2 or _1/_2 (optionally _001), .fastq/.fq, optionally .gz,
    with no processing marker (trim, clean, filtered, unclassified, host,
    paired/unpaired, ...).

Skipped FASTQ files are listed in the report as not_raw_reads. The newest copy
of each file name is used.

With --apply each file found is copied to the historic run's path

    data/id=<id>/workflow=<workflow>/run=<historic run>/file=<f>/timestamp=<ts>/<f>

(same file name and timestamp; <workflow> is the one the sample's historic
rows already use in the metadata table, else the source's), and a metadata row
is added for the copy (type raw_reads, reportable, inspected by
recover_historic_reads, origin "recovered:<source path>"). Copies that are
already recorded in the metadata table are skipped. The results table isn't
touched: run repair_results.py again afterwards and it fills raw_reads from
these metadata rows.

Dry run by default: writes recover_historic_reads.csv with what it found and
would copy. The metadata table's version is printed before writing (to undo:
DeltaTable(uri).restore(version); the copied objects stay in place).

Usage (repo root; AWS credentials for the results bucket):
  PYTHONPATH=src python helpers/recover_historic_reads.py --bucket <res-bucket>
  PYTHONPATH=src python helpers/recover_historic_reads.py --bucket <res-bucket> --apply
"""
from __future__ import annotations

import argparse
import os
import shutil
import sys
from pathlib import Path

import re

import pandas as pd

HERE = Path(__file__).resolve().parent
for p in (Path.cwd() / "src", HERE.parent / "src", HERE):
    if p.is_dir() and str(p) not in sys.path:
        sys.path.insert(0, str(p))

from shared import data_processing as dp, file_typing, io_ops  # noqa: E402
from repair_results import Store, _KEY_RX  # noqa: E402

# historic run -> the run name its reads were stored under
RUN_MAP = {
    "historic-arln_z-drive-samples": "z-drive-samples",
    "historic-arln_sra-samples": "sra-samples",
}
BY = "recover_historic_reads"
RAW_NAME_RX = re.compile(r"[._-]R?[12](?:_001)?\.(?:fastq|fq)(?:\.gz)?$", re.IGNORECASE)
PROCESSED_RX = re.compile(r"trim|clean|filter|unclassified|classified|host|unpaired|paired|merged|"
                          r"kraken|subsampl|downsampl|dedup|qc", re.IGNORECASE)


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


def truthy(v) -> bool:
    return str(v).strip().lower() in ("true", "1", "yes")


def find_reads(store: Store, ids, old_run: str):
    """Newest copy of each FASTQ file for these sample ids under old_run, any workflow."""
    found = {}
    for sid in dict.fromkeys(i for i in ids if i):
        for path in store.list(f"{io_ops.RAW_PREFIX}/id={sid}/"):
            m = _KEY_RX.search(path.replace(os.sep, "/"))
            if not m or m.group("run") != old_run or m.group("name") != m.group("file"):
                continue
            if not file_typing.READS_RX.search(m.group("file")):
                continue
            rec = {"id": m.group("id"), "workflow": m.group("workflow"), "file": m.group("file"),
                   "timestamp": int(m.group("ts")), "path": path}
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
    ap.add_argument("--out", default="recover_historic_reads.csv")
    ap.add_argument("--apply", action="store_true", help="copy the reads and add metadata rows (default: dry run)")
    a = ap.parse_args(argv)

    ov = pd.read_csv(a.overview, dtype=str, keep_default_na=False)
    todo = ov[ov["missing_raw_reads"].map(truthy) & ov["run"].isin(RUN_MAP)]
    print(f"{len(todo)} row(s) missing raw reads in {', '.join(RUN_MAP)} (of {len(ov)} in {a.overview})")
    if todo.empty:
        return 0

    store = Store(a.bucket)
    meta_uri = store.uri(io_ops.FILES_PREFIX)
    meta = io_ops.read_delta_as_pandas(meta_uri, filters=[("workflow_alt", "in", sorted(set(todo["workflow_alt"])))])
    for c in ("id", "id_alt", "workflow", "workflow_alt", "run", "current"):
        meta[c] = meta[c].where(meta[c].notna(), "").astype(str)
    recorded = set(meta["current"])
    # What the metadata table says the files under the old run names are.
    old_meta = io_ops.read_delta_as_pandas(meta_uri, filters=[("run", "in", sorted(set(RUN_MAP.values())))],
                                           columns=["current", "type"])
    recorded_types = dict(zip(old_meta["current"].astype(str), old_meta["type"].fillna("").astype(str)))
    now = pd.Timestamp.now(tz="UTC")

    report, new_rows, copies = [], {}, []
    for r in todo.itertuples(index=False):
        old_run = RUN_MAP[r.run]
        base = {"workflow_alt": r.workflow_alt, "run": r.run, "id": r.id, "id_alt": r.id_alt,
                "searched_run": old_run}
        hits = find_reads(store, [r.id, r.id_alt], old_run)
        raw = []
        for h in hits:
            why = raw_reads_verdict(h["path"], h["file"], recorded_types)
            if why == "raw_reads":
                raw.append(h)
            else:
                report.append(base | {"status": "not_raw_reads", "source": h["path"], "destination": "",
                                      "detail": why})
        hits = raw
        if not hits:
            report.append(base | {"status": "not_found", "source": "", "destination": "",
                                  "detail": "no raw read files under the old run name"})
            continue
        # The workflow folder the sample's historic rows already use, else the source's.
        mine = meta[(meta["workflow_alt"] == r.workflow_alt) & (meta["run"] == r.run)
                    & ((meta["id"] == r.id) | (meta["id_alt"] == r.id_alt))]
        workflow = next((w for w in mine["workflow"] if w), "")
        for h in hits:
            w = workflow or h["workflow"]
            dst = store.uri(f"{io_ops.RAW_PREFIX}/id={r.id}/workflow={w}/run={r.run}/file={h['file']}/"
                            f"timestamp={h['timestamp']}/{h['file']}")
            if dst in recorded or dst in new_rows:
                report.append(base | {"status": "already_recorded", "source": h["path"], "destination": dst})
                continue
            if dp.assign_alt_workflow(w) != r.workflow_alt:
                report.append(base | {"status": "workflow_mismatch", "source": h["path"], "destination": dst})
                continue
            row = dp.standardize_data({
                "id": r.id, "workflow": w, "run": r.run, "file": h["file"], "timestamp": h["timestamp"],
                "reportable": True, "type": file_typing.READS_TYPE,
                "origin": f"recovered:{h['path']}", "current": dst,
            }, default_columns=dp.FILES_TABLE_KEYS)
            row.update(inspected=True, inspected_by=BY, inspected_at=now)
            new_rows[dst] = row
            copies.append((h["path"], dst))
            report.append(base | {"status": "copied" if a.apply else "would_copy", "source": h["path"],
                                  "destination": dst})

    rep = pd.DataFrame(report, columns=["workflow_alt", "run", "id", "id_alt", "searched_run", "status",
                                        "detail", "source", "destination"])
    rep.to_csv(a.out, index=False)
    print("\nBy status:")
    print(rep.groupby(["run", "status"]).size().rename("files/rows").to_string())
    n_samples = rep[rep["status"].isin(["copied", "would_copy"])][["id", "run"]].drop_duplicates().shape[0]
    print(f"\n{len(copies)} file(s) for {n_samples} sample(s) {'to copy' if not a.apply else 'copied'}. Report: {a.out}")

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