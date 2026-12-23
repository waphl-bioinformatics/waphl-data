#!/usr/bin/env python3
"""
One-off: find raw reads that are in the data dir but not where the results
expect them, copy them to the right place and record them in the metadata
table. Replaces recover_historic_reads.py, recover_misplaced_reads.py and
recover_runlevel_reads.py.

Reads repair_overview.csv (from `repair_results.py --overview`) and, for every
row missing raw reads, looks for the sample's reads in these places, best
first, and uses the first place that has any:

  1. same run   data/id=<id|id_alt>/workflow=<any>/run=<run>/...
                e.g. under a BaseSpace fetch workflow for a phoenix row, or
                already in place but never recorded
  2. old run    data/id=<id|id_alt>/workflow=<any>/run=<old name>/...
                the run under an older name: historic-arln_z-drive-samples ->
                z-drive-samples / z-drive_samples / z-drive-sample; the
                "historic[-_]arln/amd[-_]" prefix is dropped and case,
                punctuation and a trailing "s" are ignored
  3. run level  data/id=/workflow=<row's workflow>/run=<run or old name>/...
                read files named after the sample (see "Names" below)
  4. no run     data/id=<id|id_alt>/workflow=<any>/file=<f>/...
                stored without a run folder (historic_amd, historic_amd-retry);
                the run can't be confirmed, so this is only used when nothing
                else is found -- check these in the dry run

Only raw reads are copied:

  - a file the metadata table records as type raw_reads counts;
  - a file it records as any other type doesn't;
  - an unrecorded file counts only if its name looks like a raw read file
    (..._R1/_R2 or _1/_2, optionally _001, .fastq/.fq, optionally .gz) with no
    processing marker (trim, clean, filtered, unclassified, host,
    paired/unpaired, ...) after the sample name.

Within the place used, the newest copy of each file name is taken. A path
without a timestamp= folder gets the object's last-modified time.

Names (run-level files only; files in the sample's own folder belong to it by
their folder). A read file may be named as this pipeline names them
(S1_R1.fastq.gz) or straight off the sequencer
(S1-WA-M8782-230804_S12_L001_R1_001.fastq.gz). The name is reduced to its
sample part (the _S<n>, _L<nnn>, _R1/_R2/_1/_2 and _001 parts removed) and
matched to the run's rows, best match first:

  exact     same as the id or id_alt, ignoring case and punctuation
  id rule   the pipeline's id_alt rule gives the row's id_alt from the name
            (2026JQ-00101-WA-SH798 -> 2026JQ-00101, WA1234567-rerun -> WA1234567)
  partial   one name starts with the other, word by word (S1-rerun ~ S1);
            needs at least two words when the file's name is the shorter one

A file goes to the sample it matches best (then the longer matching name); a
tie is reported as ambiguous and not copied. --no-partial leaves partial
matches out.

Destination:

    data/id=<id>/workflow=<w>/run=<run>/file=<f>/timestamp=<ts>/<f>

<w> is the row's workflow folder: the one the sample's metadata rows use, else
the run's, else the found folder's if it belongs to the row's workflow, else
the workflow's name (phoenix). A file already at its destination isn't copied,
only recorded. With --apply files are copied (originals stay where they are)
and a metadata row is added for each (type raw_reads, reportable, inspected by
recover_raw_reads, origin "recovered:<original path>"). Destinations already in
the metadata table are skipped, so it's safe to run again. The results table
isn't touched: run repair_results.py afterwards and it fills raw_reads from
these metadata rows.

The report (recover_raw_reads.csv) has one line per file or row: status,
where it was found (place) and how it matched (detail), source, destination.
The metadata table's version is printed before writing (to undo:
DeltaTable(uri).restore(version); copied objects stay in place).

Usage (repo root; AWS credentials for the results bucket):
  PYTHONPATH=src python helpers/recover_raw_reads.py --bucket <res-bucket>            # dry run
  PYTHONPATH=src python helpers/recover_raw_reads.py --bucket <res-bucket> --apply
"""
from __future__ import annotations

import argparse
import os
import re
import shutil
import sys
from collections import defaultdict
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent
for p in (Path.cwd() / "src", HERE.parent / "src", HERE):
    if p.is_dir() and str(p) not in sys.path:
        sys.path.insert(0, str(p))

from shared import data_processing as dp, file_typing, io_ops  # noqa: E402
from repair_results import Store  # noqa: E402

BY = "recover_raw_reads"
PLACES = ["same run", "old run", "run level", "no run"]          # best first

# data/id=<id>/workflow=<w>/[run=<run>/]file=<f>/[timestamp=<ts>/]<name>
PATH_RX = re.compile(r"(?:^|/)data/id=(?P<id>[^/]*)/workflow=(?P<workflow>[^/]*)/(?:run=(?P<run>[^/]*)/)?"
                     r"file=(?P<file>[^/]*)/(?:timestamp=(?P<ts>\d+)/)?(?P<name>[^/]+)$")
RAW_NAME_RX = re.compile(r"[._-]R?[12](?:_001)?\.(?:fastq|fq)(?:\.gz)?$", re.IGNORECASE)
READ_SUFFIX_RX = re.compile(r"(?:_S\d+)?(?:_L\d{3})?[._-]R?[12](?:_001)?\.(?:fastq|fq)(?:\.gz)?$", re.IGNORECASE)
PROCESSED_RX = re.compile(r"trim|clean|filter|unclassified|classified|host|unpaired|paired|merged|"
                          r"kraken|subsampl|downsampl|dedup|qc", re.IGNORECASE)
HISTORIC_PREFIX_RX = re.compile(r"^historic[-_]+(?:arln|amd)?[-_]*", re.IGNORECASE)
MATCH_LEVELS = {"exact": 3, "id rule": 2, "partial": 1}


def truthy(v) -> bool:
    return str(v).strip().lower() in ("true", "1", "yes")


def _norm(x: str) -> str:
    return re.sub(r"[^a-z0-9]", "", str(x).lower())


def _words(x: str):
    return [w for w in re.split(r"[^a-z0-9]+", str(x).lower()) if w]


def run_key(run: str) -> str:
    """Comparable form of a run name: case, punctuation and a trailing 's' ignored."""
    n = _norm(run)
    return n[:-1] if n.endswith("s") else n


def old_run_keys(run: str) -> set:
    """Keys an older name of this run could have (the historic prefix dropped)."""
    stripped = HISTORIC_PREFIX_RX.sub("", run)
    return {k for k in (run_key(run), run_key(stripped)) if k}


def sample_name(filename: str) -> str:
    return READ_SUFFIX_RX.sub("", filename)


def match(stem: str, sample_id: str, id_alt: str, run: str):
    """(level, matched name) for how well a file's sample name matches a row, or (0, "")."""
    names = sorted((n for n in dict.fromkeys([sample_id, id_alt]) if n), key=len, reverse=True)
    for n in names:
        if _norm(stem) and _norm(stem) == _norm(n):
            return MATCH_LEVELS["exact"], n
    alt = dp.assign_alt_id(stem, run) or ""
    if id_alt and alt and _norm(alt) == _norm(id_alt):
        return MATCH_LEVELS["id rule"], id_alt
    sw = _words(stem)
    for n in names:
        nw = _words(n)
        if nw and sw[:len(nw)] == nw:
            return MATCH_LEVELS["partial"], n
        if len(sw) >= 2 and nw[:len(sw)] == sw:
            return MATCH_LEVELS["partial"], n
    return 0, ""


def raw_reads_verdict(path: str, name: str, recorded_types: dict, sample: str = "") -> str:
    """'raw_reads' to copy, else why not. Processing markers are looked for after
    the sample id when the name starts with it (a sample called QC-1 is fine)."""
    t = recorded_types.get(path)
    if t:
        return "raw_reads" if t == file_typing.READS_TYPE else f"recorded as {t}"
    if not RAW_NAME_RX.search(name):
        return "name isn't an R1/R2 read file"
    rest = name[len(sample):] if sample and name.lower().startswith(sample.lower()) else name
    if PROCESSED_RX.search(rest):
        return "name looks processed"
    return "raw_reads"


def last_modified(store: Store, path: str) -> int:
    if store.local:
        return int(os.path.getmtime(path))
    b, _, k = path[5:].partition("/")
    return int(store.s3.head_object(Bucket=b, Key=k)["LastModified"].timestamp())


def parse(store: Store, path: str):
    m = PATH_RX.search(path.replace(os.sep, "/"))
    if not m or m.group("name") != m.group("file") or not file_typing.READS_RX.search(m.group("file")):
        return None
    ts = int(m.group("ts")) if m.group("ts") else None
    return {"id": m.group("id"), "workflow": m.group("workflow"), "run": m.group("run"), "file": m.group("file"),
            "timestamp": ts, "had_timestamp": ts is not None, "path": path}


def sample_folder_files(store: Store, ids, run: str):
    """FASTQs in the sample's own folders, with their place (same run, old run or no run)."""
    keys = old_run_keys(run)
    out = []
    for sid in dict.fromkeys(i for i in ids if i):
        for path in store.list(f"{io_ops.RAW_PREFIX}/id={sid}/"):
            f = parse(store, path)
            if f is None:
                continue
            if f["run"] is None:
                f["place"], f["how"] = "no run", f"no run folder (workflow={f['workflow']})"
            elif f["run"] == run:
                f["place"], f["how"] = "same run", f"the sample's folder, workflow={f['workflow']}"
            elif run_key(f["run"]) in keys:
                f["place"], f["how"] = "old run", f"old run name {f['run']}, workflow={f['workflow']}"
            else:
                continue
            out.append(f)
    return out


def run_level_files(store: Store, workflows, runs):
    out = []
    for w in workflows:
        for rn in runs:
            for path in store.list(f"{io_ops.RAW_PREFIX}/id=/workflow={w}/run={rn}/"):
                f = parse(store, path)
                if f is not None and f["id"] == "":
                    f["place"] = "run level"
                    out.append(f)
    return out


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
    ap.add_argument("--out", default="recover_raw_reads.csv")
    ap.add_argument("--no-partial", dest="partial", action="store_false",
                    help="match run-level file names only exactly or by the id rule, not partially")
    ap.add_argument("--apply", action="store_true", help="copy the reads and add metadata rows (default: dry run)")
    a = ap.parse_args(argv)

    ov = pd.read_csv(a.overview, dtype=str, keep_default_na=False)
    todo = ov[ov["missing_raw_reads"].map(truthy)]
    print(f"{len(todo)} row(s) missing raw reads (of {len(ov)} in {a.overview}), "
          f"{todo[['workflow_alt', 'run']].drop_duplicates().shape[0]} run(s)")
    if todo.empty:
        return 0

    store = Store(a.bucket)
    meta_uri = store.uri(io_ops.FILES_PREFIX)
    meta = io_ops.read_delta_as_pandas(meta_uri, filters=[("workflow_alt", "in", sorted(set(todo["workflow_alt"])))])
    for c in ("id", "id_alt", "workflow", "workflow_alt", "run", "current", "type"):
        meta[c] = meta[c].where(meta[c].notna(), "").astype(str)
    # What the metadata table says every file is, whatever its workflow or run.
    types = io_ops.read_delta_as_pandas(meta_uri, columns=["current", "type"])
    recorded_types = dict(zip(types["current"].astype(str), types["type"].fillna("").astype(str)))
    recorded = set(recorded_types)
    raw_workflows = meta.groupby("workflow_alt")["workflow"].agg(lambda s: sorted(set(s) - {""})).to_dict()
    now = pd.Timestamp.now(tz="UTC")

    report, new_rows, copies = [], {}, []
    for (wf_alt, run), rows in todo.groupby(["workflow_alt", "run"], sort=True):
        # Run-level folders: this run, and any older names of it that exist.
        folders = list(dict.fromkeys(raw_workflows.get(wf_alt, []) + [wf_alt]))
        keys = old_run_keys(run)
        old_names = {f["run"] for r in rows.itertuples(index=False)
                     for f in sample_folder_files(store, [r.id, r.id_alt], run) if f["place"] == "old run"}
        runlevel = run_level_files(store, folders, [run] + sorted(old_names))
        runlevel = [f for f in runlevel if f["run"] == run or run_key(f["run"]) in keys]
        owners, how = defaultdict(list), {}
        for f in runlevel:
            stem = sample_name(f["file"])
            scores = {}
            for r in rows.itertuples(index=False):
                level, name = match(stem, r.id, r.id_alt, run)
                if level and (level, len(name)) > scores.get(r.id, (0, 0))[:2]:
                    scores[r.id] = (level, len(name), name)
            if not a.partial:
                scores = {k: v for k, v in scores.items() if v[0] > MATCH_LEVELS["partial"]}
            if scores:
                top = max(v[:2] for v in scores.values())
                owners[f["path"]] = sorted(k for k, v in scores.items() if v[:2] == top)
                lvl = next(k for k, v in MATCH_LEVELS.items() if v == top[0])
                how[f["path"]] = {k: (f"run-level file, matched by {lvl}: '{stem}' ~ '{v[2]}'", v[2])
                                  for k, v in scores.items() if v[:2] == top}

        in_run = meta[(meta["workflow_alt"] == wf_alt) & (meta["run"] == run)]
        for r in rows.itertuples(index=False):
            base = {"workflow_alt": wf_alt, "run": run, "id": r.id, "id_alt": r.id_alt}
            cands = [dict(f, sample=r.id) for f in sample_folder_files(store, [r.id, r.id_alt], run)]
            for f in runlevel:
                if r.id not in owners.get(f["path"], []):
                    continue
                if len(owners[f["path"]]) > 1:
                    report.append(base | {"status": "ambiguous", "place": "run level", "source": f["path"],
                                          "destination": "", "detail": "name matches samples "
                                          + ", ".join(owners[f["path"]])})
                    continue
                cands.append(dict(f, how=how[f["path"]][r.id][0], sample=how[f["path"]][r.id][1]))
            # Keep raw reads only, then use the best place that has any.
            raw = []
            for f in cands:
                why = raw_reads_verdict(f["path"], f["file"], recorded_types, f["sample"])
                if why == "raw_reads":
                    raw.append(f)
                else:
                    report.append(base | {"status": "not_raw_reads", "place": f["place"], "detail": why,
                                          "source": f["path"], "destination": ""})
            if not raw:
                if not any(x["id"] == r.id and x["run"] == run and x["status"] == "ambiguous" for x in report):
                    report.append(base | {"status": "not_found", "place": "", "source": "", "destination": "",
                                          "detail": "no raw read files for this sample in any searched place"})
                continue
            place = min((f["place"] for f in raw), key=PLACES.index)
            for f in raw:
                if f["timestamp"] is None:
                    f["timestamp"] = last_modified(store, f["path"])
            newest = {}
            for f in (f for f in raw if f["place"] == place):
                if f["file"] not in newest or f["timestamp"] > newest[f["file"]]["timestamp"]:
                    newest[f["file"]] = f
            mine_meta = in_run[(in_run["id"] == r.id) | (in_run["id_alt"] == r.id_alt)]
            workflow = next((w for w in list(mine_meta["workflow"]) + list(in_run["workflow"]) if w), "")
            for f in sorted(newest.values(), key=lambda f: f["file"]):
                own = f["workflow"] if dp.assign_alt_workflow(f["workflow"]) == wf_alt else ""
                w = workflow or own or wf_alt
                dst = store.uri(f"{io_ops.RAW_PREFIX}/id={r.id}/workflow={w}/run={run}/file={f['file']}/"
                                f"timestamp={f['timestamp']}/{f['file']}")
                in_place = os.path.normpath(dst) == os.path.normpath(f["path"]) if store.local else dst == f["path"]
                detail = "; ".join(x for x in (f["how"], "" if f["had_timestamp"] else
                                               "timestamp from the object's last-modified time") if x)
                if dst in recorded or dst in new_rows:
                    report.append(base | {"status": "already_recorded", "place": place, "detail": detail,
                                          "source": f["path"], "destination": dst})
                    continue
                row = dp.standardize_data({
                    "id": r.id, "workflow": w, "run": run, "file": f["file"], "timestamp": f["timestamp"],
                    "reportable": True, "type": file_typing.READS_TYPE,
                    "origin": f"recovered:{f['path']}", "current": dst,
                }, default_columns=dp.FILES_TABLE_KEYS)
                # Link it to the results row: its id_alt can differ from what the id would give
                # (sample02 -> WA0903936).
                row.update(id_alt=r.id_alt or row.get("id_alt"), inspected=True, inspected_by=BY, inspected_at=now)
                new_rows[dst] = row
                if not in_place:
                    copies.append((f["path"], dst))
                status = ("recorded" if a.apply else "would_record") if in_place else \
                         ("copied" if a.apply else "would_copy")
                report.append(base | {"status": status, "place": place, "detail": detail,
                                      "source": f["path"], "destination": dst})

    rep = pd.DataFrame(report, columns=["workflow_alt", "run", "id", "id_alt", "status", "place", "detail",
                                        "source", "destination"])
    rep.to_csv(a.out, index=False)
    print("\nBy status and place:")
    print(rep.groupby(["status", "place"]).size().rename("files/rows").to_string())
    found = rep[rep["status"].isin(["copied", "would_copy", "recorded", "would_record"])]
    n_samples = found[["id", "run"]].drop_duplicates().shape[0]
    n_rows = todo[["id", "run"]].drop_duplicates().shape[0]
    print(f"\nReads found for {n_samples} of {n_rows} sample(s): {len(copies)} file(s) to copy, "
          f"{len(new_rows)} metadata row(s) to add. Report: {a.out}")
    if (found["place"] == "no run").any():
        print("Check the 'no run' files in the report: their run can't be confirmed from the path.")

    if not a.apply:
        print("Dry run: add --apply to copy and record them.")
        return 0
    if not new_rows:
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