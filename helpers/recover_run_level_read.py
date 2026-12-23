#!/usr/bin/env python3
"""
One-off: recover raw reads that are in the data dir for the right run but in
the wrong place.

Reads repair_overview.csv (from `repair_results.py --overview`) and, for each
row still missing raw reads (except the historic runs the other one-off
scripts handle), looks for the sample's reads in two places for the same run:

  1. the sample's own folder, under another workflow -- e.g. reads fetched by
     a BaseSpace fetch workflow for a phoenix row:
       data/id=<id or id_alt>/workflow=BaseSpace_Fetch_.../run=<run>/file=<f>/...
  2. the run-level folder (id= empty), under the row's workflow, for read
     files named after the sample:
       data/id=/workflow=<w>/run=<run>/file=<sample>_R1.fastq.gz/...

and copies them to where the row's workflow keeps them:

    data/id=<id>/workflow=<w>/run=<run>/file=<f>/timestamp=<ts>/<f>

Files in the sample's own folder belong to it by their folder. Run-level files
are matched to samples by name:

Read files may be named as this pipeline names them (S1_R1.fastq.gz,
S1_1.fq.gz) or straight off the sequencer (S1-rerun_S12_L001_R1_001.fastq.gz),
and a sequencer sample name can differ a little from the id. The file name is
reduced to its sample name (the _S<n>, _L<nnn>, _R1/_R2/_1/_2 and _001 parts
removed) and matched to the run's rows, best match first:

  exact     same name as the id or id_alt, ignoring case and punctuation
            (2026jq_00101 = 2026JQ-00101)
  id rule   the pipeline's id_alt rule gives the row's id_alt from the name
            (2026JQ-00101-WA-SH798 -> 2026JQ-00101, WA1234567-rerun -> WA1234567)
  partial   one name starts with the other, word by word (S1-rerun ~ S1,
            or 2026JQ-00101 ~ 2026JQ-00101-WA-SH798); needs at least two words
            when the file's name is the shorter one

A file goes to the sample it matches best; at the same level, the longer
matching name wins. If two samples still tie, it's reported as ambiguous and
not copied. The report says how each file matched (detail column), so check
the partial matches in the dry run; --no-partial leaves them out.
Every workflow folder of the row's workflow is searched (the raw workflow names
in the metadata table, e.g. phoenix_v2, plus the workflow itself).

Only raw reads are copied:

  - a file the metadata table records as type raw_reads counts;
  - a file it records as any other type doesn't;
  - an unrecorded file counts only if its name looks like a raw read file:
    <sample>_R1/_R2 or _1/_2 (optionally _001), .fastq/.fq, optionally .gz,
    with no processing marker (trim, clean, filtered, unclassified, host,
    paired/unpaired, ...).

The newest copy of each file name is used. When the path has no timestamp=
folder, the object's last-modified time is used for the new one. A file name
that matches two samples equally well is reported (ambiguous) and not copied.

With --apply each file is copied under its sample and workflow (the original
is left where it is) and a metadata row is added for the copy (type raw_reads,
reportable, inspected by recover_runlevel_reads, origin
"recovered:<original path>"). Copies already recorded in the metadata table
are skipped. The results table isn't touched: run repair_results.py again
afterwards and it fills raw_reads from these metadata rows.

Dry run by default: writes recover_runlevel_reads.csv with what it found and
would copy. The metadata table's version is printed before writing (to undo:
DeltaTable(uri).restore(version); the copied objects stay in place).

Usage (repo root; AWS credentials for the results bucket):
  PYTHONPATH=src python helpers/recover_runlevel_reads.py --bucket <res-bucket>
  PYTHONPATH=src python helpers/recover_runlevel_reads.py --bucket <res-bucket> --apply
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

# Handled by recover_historic_reads.py and recover_misplaced_reads.py.
SKIP_RUNS = {}
BY = "recover_runlevel_reads"
# data/id=/workflow=<w>/run=<run>/file=<f>/[timestamp=<ts>/]<name>  -- run-level (id empty)
RUNLEVEL_RX = re.compile(r"(?:^|/)data/id=/workflow=(?P<workflow>[^/]*)/run=(?P<run>[^/]*)/file=(?P<file>[^/]*)/"
                         r"(?:timestamp=(?P<ts>\d+)/)?(?P<name>[^/]+)$")
RAW_NAME_RX = re.compile(r"[._-]R?[12](?:_001)?\.(?:fastq|fq)(?:\.gz)?$", re.IGNORECASE)
PROCESSED_RX = re.compile(r"trim|clean|filter|unclassified|classified|host|unpaired|paired|merged|"
                          r"kraken|subsampl|downsampl|dedup|qc", re.IGNORECASE)


def truthy(v) -> bool:
    return str(v).strip().lower() in ("true", "1", "yes")


def raw_reads_verdict(path: str, name: str, recorded_types: dict, sample: str = "") -> str:
    """'raw_reads' to copy, else why not: what the metadata table says, or the name.
    Processing markers are looked for after the matched sample id when the name
    starts with it, so a sample called QC-1 isn't mistaken for processed reads."""
    t = recorded_types.get(path)
    if t:
        return "raw_reads" if t == file_typing.READS_TYPE else f"recorded as {t}"
    if not RAW_NAME_RX.search(name):
        return "name isn't an R1/R2 read file"
    rest = name[len(sample):] if sample and name.lower().startswith(sample.lower()) else name
    if PROCESSED_RX.search(rest):
        return "name looks processed"
    return "raw_reads"


# The read-file part of a name: [_S<n>][_L<nnn>]_R1|_R2|_1|_2[_001].fastq|.fq[.gz]
READ_SUFFIX_RX = re.compile(r"(?:_S\d+)?(?:_L\d{3})?[._-]R?[12](?:_001)?\.(?:fastq|fq)(?:\.gz)?$", re.IGNORECASE)
MATCH_LEVELS = {"exact": 3, "id rule": 2, "partial": 1}


def sample_name(filename: str) -> str:
    """The sample part of a read file name (S1-rerun_S12_L001_R1_001.fastq.gz -> S1-rerun)."""
    return READ_SUFFIX_RX.sub("", filename)


def _norm(x: str) -> str:
    return re.sub(r"[^a-z0-9]", "", str(x).lower())


def _words(x: str):
    return [w for w in re.split(r"[^a-z0-9]+", str(x).lower()) if w]


def match(stem: str, sample_id: str, id_alt: str, run: str):
    """(level, matched name) for how well a file's sample name matches a row, or (0, "")."""
    names = [n for n in dict.fromkeys([sample_id, id_alt]) if n]
    for n in sorted(names, key=len, reverse=True):
        if _norm(stem) and _norm(stem) == _norm(n):
            return MATCH_LEVELS["exact"], n
    alt = dp.assign_alt_id(stem, run) or ""
    if id_alt and alt and _norm(alt) == _norm(id_alt):
        return MATCH_LEVELS["id rule"], id_alt
    sw = _words(stem)
    for n in sorted(names, key=len, reverse=True):
        nw = _words(n)
        if nw and sw[:len(nw)] == nw:                      # the file's name extends the id: S1-rerun ~ S1
            return MATCH_LEVELS["partial"], n
        if len(sw) >= 2 and nw[:len(sw)] == sw:            # the file's name is the start of the id
            return MATCH_LEVELS["partial"], n
    return 0, ""


def last_modified(store: Store, path: str) -> int:
    if store.local:
        return int(os.path.getmtime(path))
    b, _, k = path[5:].partition("/")
    return int(store.s3.head_object(Bucket=b, Key=k)["LastModified"].timestamp())


def runlevel_fastqs(store: Store, workflow: str, run: str):
    """Newest copy of each FASTQ in the run's run-level folder."""
    found = {}
    for path in store.list(f"{io_ops.RAW_PREFIX}/id=/workflow={workflow}/run={run}/"):
        m = RUNLEVEL_RX.search(path.replace(os.sep, "/"))
        if not m or m.group("name") != m.group("file") or not file_typing.READS_RX.search(m.group("file")):
            continue
        ts = int(m.group("ts")) if m.group("ts") else last_modified(store, path)
        rec = {"workflow": workflow, "file": m.group("file"), "timestamp": ts, "path": path,
               "had_timestamp": bool(m.group("ts"))}
        prev = found.get(rec["file"])
        if prev is None or rec["timestamp"] > prev["timestamp"]:
            found[rec["file"]] = rec
    return list(found.values())


# data/id=<id>/workflow=<w>/run=<run>/file=<f>/[timestamp=<ts>/]<name>
SAMPLE_RX = re.compile(r"(?:^|/)data/id=(?P<id>[^/]+)/workflow=(?P<workflow>[^/]*)/run=(?P<run>[^/]*)/"
                       r"file=(?P<file>[^/]*)/(?:timestamp=(?P<ts>\d+)/)?(?P<name>[^/]+)$")


def other_workflow_fastqs(store: Store, ids, run: str, workflow_alt: str):
    """FASTQs in the sample's own folders for this run, under workflows other than workflow_alt."""
    out = []
    for sid in dict.fromkeys(i for i in ids if i):
        for path in store.list(f"{io_ops.RAW_PREFIX}/id={sid}/"):
            m = SAMPLE_RX.search(path.replace(os.sep, "/"))
            if not m or m.group("run") != run or m.group("name") != m.group("file"):
                continue
            if not file_typing.READS_RX.search(m.group("file")):
                continue
            if dp.assign_alt_workflow(m.group("workflow")) == workflow_alt:
                continue                    # the row's own workflow: repair_results already looks there
            ts = int(m.group("ts")) if m.group("ts") else last_modified(store, path)
            out.append({"workflow": m.group("workflow"), "file": m.group("file"), "timestamp": ts, "path": path,
                        "had_timestamp": bool(m.group("ts")),
                        "how": f"in the sample's folder under workflow={m.group('workflow')}"})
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
    ap.add_argument("--out", default="recover_runlevel_reads.csv")
    ap.add_argument("--no-partial", dest="partial", action="store_false",
                    help="only match file names exactly or by the id rule, not partially")
    ap.add_argument("--apply", action="store_true", help="copy the reads and add metadata rows (default: dry run)")
    a = ap.parse_args(argv)

    ov = pd.read_csv(a.overview, dtype=str, keep_default_na=False)
    todo = ov[ov["missing_raw_reads"].map(truthy) & ~ov["run"].isin(SKIP_RUNS)]
    print(f"{len(todo)} row(s) missing raw reads outside {', '.join(sorted(SKIP_RUNS))} (of {len(ov)} in {a.overview}), "
          f"{todo[['workflow_alt', 'run']].drop_duplicates().shape[0]} run(s)")
    if todo.empty:
        return 0

    store = Store(a.bucket)
    meta_uri = store.uri(io_ops.FILES_PREFIX)
    meta = io_ops.read_delta_as_pandas(meta_uri, filters=[("workflow_alt", "in", sorted(set(todo["workflow_alt"])))])
    for c in ("id", "id_alt", "workflow", "workflow_alt", "run", "current", "type"):
        meta[c] = meta[c].where(meta[c].notna(), "").astype(str)
    recorded = set(meta["current"])
    # What the metadata table says each file in these runs is, whatever its workflow.
    runs_meta = io_ops.read_delta_as_pandas(meta_uri, filters=[("run", "in", sorted(set(todo["run"])))],
                                            columns=["current", "type"])
    recorded_types = dict(zip(runs_meta["current"].astype(str), runs_meta["type"].fillna("").astype(str)))
    raw_workflows = meta.groupby("workflow_alt")["workflow"].agg(lambda s: sorted(set(s) - {""})).to_dict()
    now = pd.Timestamp.now(tz="UTC")

    report, new_rows, copies = [], {}, []
    for (wf_alt, run), rows in todo.groupby(["workflow_alt", "run"], sort=True):
        folders = list(dict.fromkeys(raw_workflows.get(wf_alt, []) + [wf_alt]))
        files = [f for w in folders for f in runlevel_fastqs(store, w, run)]
        # Which of this run's rows each file belongs to: the best match level,
        # then the longest matching name; a remaining tie is ambiguous.
        owners, how = defaultdict(list), {}
        for f in files:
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
                level_name = next(k for k, v in MATCH_LEVELS.items() if v == top[0])
                how[f["path"]] = {k: (f"matched by {level_name}: '{stem}' ~ '{v[2]}'", v[2])
                                  for k, v in scores.items() if v[:2] == top}
        for r in rows.itertuples(index=False):
            base = {"workflow_alt": wf_alt, "run": run, "id": r.id, "id_alt": r.id_alt}
            mine = [f for f in files if r.id in owners.get(f["path"], [])]
            for f in mine:
                f["how"], f["sample"] = how[f["path"]][r.id]
            mine += [dict(f, sample=r.id) for f in other_workflow_fastqs(store, [r.id, r.id_alt], run, wf_alt)]
            raw = []
            for f in mine:
                if len(set(owners.get(f["path"], [r.id]))) > 1:
                    report.append(base | {"status": "ambiguous", "source": f["path"], "destination": "",
                                          "detail": f"name matches samples {', '.join(sorted(set(owners[f['path']])))}"})
                    continue
                why = raw_reads_verdict(f["path"], f["file"], recorded_types, f["sample"])
                if why == "raw_reads":
                    raw.append(f)
                else:
                    report.append(base | {"status": "not_raw_reads", "detail": why, "source": f["path"],
                                          "destination": ""})
            if not raw:
                if not any(rep["id"] == r.id and rep["run"] == run and rep["status"] == "ambiguous" for rep in report):
                    report.append(base | {"status": "not_found", "source": "", "destination": "",
                                          "detail": "no raw read files for this sample in the run's folders"})
                continue
            # The same file name found twice (both places, or several workflows): the newest copy.
            newest = {}
            for f in raw:
                if f["file"] not in newest or f["timestamp"] > newest[f["file"]]["timestamp"]:
                    newest[f["file"]] = f
            raw = sorted(newest.values(), key=lambda f: f["file"])
            # The row's workflow folder: the one the sample's rows use, else the run's, else a
            # run-level file's, else the workflow's own name -- never the other workflow's.
            in_run = meta[(meta["workflow_alt"] == wf_alt) & (meta["run"] == run)]
            mine_meta = in_run[(in_run["id"] == r.id) | (in_run["id_alt"] == r.id_alt)]
            workflow = next((w for w in list(mine_meta["workflow"]) + list(in_run["workflow"]) if w), "")
            for f in raw:
                own = f["workflow"] if dp.assign_alt_workflow(f["workflow"]) == wf_alt else ""
                w = workflow or own or wf_alt
                dst = store.uri(f"{io_ops.RAW_PREFIX}/id={r.id}/workflow={w}/run={run}/file={f['file']}/"
                                f"timestamp={f['timestamp']}/{f['file']}")
                detail = "; ".join(x for x in (f["how"], "" if f["had_timestamp"] else
                                               "timestamp from the object's last-modified time") if x)
                if dst in recorded or dst in new_rows:
                    report.append(base | {"status": "already_recorded", "detail": detail, "source": f["path"],
                                          "destination": dst})
                    continue
                row = dp.standardize_data({
                    "id": r.id, "workflow": w, "run": run, "file": f["file"], "timestamp": f["timestamp"],
                    "reportable": True, "type": file_typing.READS_TYPE,
                    "origin": f"recovered:{f['path']}", "current": dst,
                }, default_columns=dp.FILES_TABLE_KEYS)
                row.update(inspected=True, inspected_by=BY, inspected_at=now)
                new_rows[dst] = row
                copies.append((f["path"], dst))
                report.append(base | {"status": "copied" if a.apply else "would_copy", "detail": detail,
                                      "source": f["path"], "destination": dst})

    rep = pd.DataFrame(report, columns=["workflow_alt", "run", "id", "id_alt", "status", "detail",
                                        "source", "destination"])
    rep.to_csv(a.out, index=False)
    print("\nBy status:")
    print(rep.groupby("status").size().rename("files/rows").to_string())
    found = rep[rep["status"].isin(["copied", "would_copy"])]
    if not found.empty:
        print("\nRuns with reads found:")
        print(found.groupby(["workflow_alt", "run"])["id"].nunique().rename("samples").to_string())
    n_samples = found[["id", "run"]].drop_duplicates().shape[0]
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