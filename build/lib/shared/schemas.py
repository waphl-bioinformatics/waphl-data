"""
Typed schemas for the metadata (files) and results Delta tables.

Every write to these tables goes through `conform()`, which casts a DataFrame
to the table's Arrow schema. Values that can't be cast raise SchemaError with
a per-column report; nothing is silently turned into null.

Key columns are never null: run-level files use "" for id/id_alt, and
non-VAPER results use "" for reference. A Delta MERGE compares keys with "=",
and NULL = NULL never matches, so a null key would insert a duplicate on
every write.

Adding a scheme: every key in its `summary_columns` must appear in
RESULTS_SUMMARY_FIELDS (tests/test_schemas.py enforces this).
"""
from __future__ import annotations

import ast
import json
import math
from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Optional

import numpy as np
import pandas as pd
import pyarrow as pa

STRING = pa.string()
BOOL = pa.bool_()
INT64 = pa.int64()
FLOAT64 = pa.float64()
TIMESTAMP = pa.timestamp("us", tz="UTC")
STRING_LIST = pa.list_(pa.string())

# Text that means "no value" in pipeline summaries and older table rows.
NA_TOKENS = frozenset({"", "na", "n/a", "nan", "none", "null", "<na>", "nat"})


@dataclass(frozen=True)
class Field:
    name: str
    type: pa.DataType
    nullable: bool = True
    default: Any = None  # filled in for missing columns and null values


class SchemaError(ValueError):
    """Raised when values can't be cast. `report` maps column -> problem dict."""

    def __init__(self, table: str, report: Dict[str, Dict[str, Any]]):
        self.table = table
        self.report = report
        lines = [f"{table}: {len(report)} column(s) failed type checks"]
        for col, info in report.items():
            lines.append(f"  - {col}: {info['problem']} ({info['count']} row(s)); e.g. {info['examples']}")
        super().__init__("\n".join(lines))


# ---------------------------------------------------------------------------
# Metadata (files) table
# ---------------------------------------------------------------------------
METADATA_FIELDS: List[Field] = [
    Field("id", STRING, nullable=False, default=""),
    Field("id_alt", STRING, nullable=False, default=""),
    Field("workflow", STRING, nullable=False, default=""),
    Field("workflow_alt", STRING, nullable=False, default=""),
    Field("run", STRING, nullable=False),
    Field("file", STRING, nullable=False),
    Field("timestamp", INT64, nullable=False),
    Field("reportable", BOOL, nullable=False, default=False),
    Field("type", STRING, nullable=False, default="other"),
    Field("origin", STRING, nullable=False),
    Field("current", STRING, nullable=False),
    Field("inspected", BOOL, nullable=False, default=False),
    Field("inspected_by", STRING),
    Field("inspected_at", TIMESTAMP),
]

# ---------------------------------------------------------------------------
# Results table
# ---------------------------------------------------------------------------
RESULTS_FILE_FIELDS: List[Field] = [
    Field("summary", STRING),           # always a single path
    Field("raw_reads", STRING_LIST),
    Field("assembly", STRING_LIST),
    Field("log", STRING_LIST),
    # Written by v2.0 (Mar-Jul 2026); kept so older rows lose nothing.
    Field("files_reportable", STRING_LIST),
    Field("files_supplementary", STRING_LIST),
]

RESULTS_SUMMARY_FIELDS: List[Field] = [
    Field("qc_status", STRING),
    Field("qc_reason", STRING),
    Field("read_depth", FLOAT64),
    Field("genome_length", INT64),
    Field("genome_fraction", FLOAT64),
    Field("number_contigs", INT64),
    Field("gc_ratio", FLOAT64),
    Field("species", STRING),
    Field("species_confidence", STRING),
    Field("segment", STRING),
    Field("subtype_1", STRING),
    Field("subtype_2", STRING),
    Field("amr_genes_beta_lactam", STRING),
    Field("amr_genes_other", STRING),
    Field("plasmid_replicons", STRING),
    Field("hypervirulence_genes", STRING),
]

RESULTS_FIELDS: List[Field] = [
    Field("id", STRING, nullable=False),
    Field("id_alt", STRING, nullable=False, default=""),
    Field("run", STRING, nullable=False),
    Field("workflow_alt", STRING, nullable=False),
    Field("reference", STRING, nullable=False, default=""),
    Field("accept", BOOL, nullable=False),
    Field("reject", BOOL, nullable=False),
    Field("status", STRING, nullable=False),
    Field("inspected_by", STRING, nullable=False),
    Field("inspected_at", TIMESTAMP, nullable=False),
    # When the run was made: the timestamp of the result's summary file in the
    # metadata table (AWS: the trigger file's S3 time, i.e. when the run
    # finished; Terra: the submission time). Added in place to existing tables.
    Field("run_timestamp", TIMESTAMP),
    *RESULTS_FILE_FIELDS,
    *RESULTS_SUMMARY_FIELDS,
]

RESULTS_STATUS_VALUES = frozenset({"accept", "reject"})

# ---------------------------------------------------------------------------
# Sample sheet table (bs2res): one row per sample per BaseSpace FASTQ
# generation. Fields that don't map to a column are kept as JSON text in
# `extras`, so no sample sheet field is ever dropped.
# ---------------------------------------------------------------------------
SAMPLESHEET_FIELDS: List[Field] = [
    Field("env", STRING, nullable=False),
    Field("run_id", STRING, nullable=False),
    Field("run", STRING, nullable=False),
    Field("generation", STRING, nullable=False),     # BaseSpace app session of the FASTQ generation
    Field("timestamp", INT64, nullable=False),       # same value as the metadata rows of that generation
    Field("id", STRING, nullable=False),
    Field("id_alt", STRING, nullable=False, default=""),
    Field("sample_name", STRING),                    # Sample_Name / original BaseSpace name
    Field("project", STRING),
    Field("lanes", STRING_LIST),
    Field("index", STRING),
    Field("index2", STRING),
    Field("description", STRING),
    Field("applications", STRING_LIST),              # v2 apps with a *_Data row for this sample
    Field("samplesheet_version", STRING),
    Field("samplesheet", STRING),                    # `current` path of the sample sheet file
    Field("header", STRING),                         # JSON: [Header] section
    Field("reads", STRING),                          # JSON: read structure
    Field("settings", STRING),                       # JSON: settings per application
    Field("extras", STRING),                         # JSON: every other field for this sample
    Field("parser_version", STRING),
]

# ---------------------------------------------------------------------------
# Launches table (dashboard): one row per sample per launch (or manifest
# written without launching). `fastq_*` are results-bucket paths.
# ---------------------------------------------------------------------------
LAUNCH_FIELDS: List[Field] = [
    Field("launch_id", STRING, nullable=False),
    Field("workflow", STRING, nullable=False),       # pipeline launched (workflow_alt)
    Field("workflow_run", STRING, nullable=False),   # production run: <prod>/workflow/<workflow>/runs/<workflow_run>/
    Field("id", STRING, nullable=False),
    Field("id_alt", STRING, nullable=False, default=""),
    Field("run", STRING, nullable=False),            # BaseSpace run the reads came from
    Field("timestamp", INT64, nullable=False),       # read set generation
    Field("fastq_1", STRING, nullable=False),
    Field("fastq_2", STRING),
    Field("manifest", STRING, nullable=False),       # s3:// path of the run's manifest.csv
    Field("seqera_workflow_id", STRING),             # null when only the manifest was written
    Field("launched_by", STRING, nullable=False),
    Field("launched_at", TIMESTAMP, nullable=False),
    Field("note", STRING),
]

# ---------------------------------------------------------------------------
# Queue table (dashboard): whether a read set is waiting to be run. A read
# set with no row is in the queue (new BaseSpace reads join automatically);
# launching takes samples out; people can take samples out or put them back.
# ---------------------------------------------------------------------------
QUEUE_FIELDS: List[Field] = [
    Field("id", STRING, nullable=False),
    Field("run", STRING, nullable=False),            # BaseSpace run
    Field("timestamp", INT64, nullable=False),       # read set generation
    Field("id_alt", STRING, nullable=False, default=""),
    Field("queued", BOOL, nullable=False),
    Field("changed_by", STRING, nullable=False),
    Field("changed_at", TIMESTAMP, nullable=False),
    Field("reason", STRING),                         # e.g. "launched phoenix_20261221-1500", or a note
    Field("launch_id", STRING),                      # set when a launch took it out
]


def to_arrow_schema(fields: Iterable[Field]) -> pa.Schema:
    # Nullability is enforced by conform(); the Arrow/Delta schema stays
    # nullable so MERGE sources and targets always line up.
    return pa.schema([pa.field(f.name, f.type, nullable=True) for f in fields])


METADATA_SCHEMA = to_arrow_schema(METADATA_FIELDS)
RESULTS_SCHEMA = to_arrow_schema(RESULTS_FIELDS)
SAMPLESHEET_SCHEMA = to_arrow_schema(SAMPLESHEET_FIELDS)
LAUNCH_SCHEMA = to_arrow_schema(LAUNCH_FIELDS)
QUEUE_SCHEMA = to_arrow_schema(QUEUE_FIELDS)
FIELDS_BY_TABLE = {"metadata": METADATA_FIELDS, "results": RESULTS_FIELDS,
                   "samplesheet": SAMPLESHEET_FIELDS, "launches": LAUNCH_FIELDS,
                   "queue": QUEUE_FIELDS}
SCHEMA_BY_TABLE = {"metadata": METADATA_SCHEMA, "results": RESULTS_SCHEMA,
                   "samplesheet": SAMPLESHEET_SCHEMA, "launches": LAUNCH_SCHEMA,
                   "queue": QUEUE_SCHEMA}
LIST_COLUMNS = {f.name for f in RESULTS_FIELDS if f.type == STRING_LIST}


# ---------------------------------------------------------------------------
# Value casting
# ---------------------------------------------------------------------------
class _Bad:
    """Marker for a value that couldn't be cast."""


BAD = _Bad()


def is_missing(v: Any) -> bool:
    if v is None or v is pd.NA or v is pd.NaT:
        return True
    if isinstance(v, float) and math.isnan(v):
        return True
    if isinstance(v, np.floating) and np.isnan(v):
        return True
    if isinstance(v, str) and v.strip().lower() in NA_TOKENS:
        return True
    return False


def _to_string(v):
    if isinstance(v, (list, tuple, dict, set, np.ndarray)):
        return BAD
    if isinstance(v, (bytes, bytearray)):
        return v.decode("utf-8", "replace")
    if isinstance(v, (float, np.floating)) and float(v).is_integer():
        return str(int(v))  # 3.0 from a float column -> "3"
    return str(v).strip()


def _to_bool(v):
    if isinstance(v, (bool, np.bool_)):
        return bool(v)
    if isinstance(v, (int, np.integer)) and v in (0, 1):
        return bool(v)
    s = str(v).strip().lower()
    if s in ("true", "t", "1", "yes"):
        return True
    if s in ("false", "f", "0", "no"):
        return False
    return BAD


def _to_int(v):
    if isinstance(v, (bool, np.bool_)):
        return BAD
    try:
        f = float(str(v).replace(",", "").strip())
    except ValueError:
        return BAD
    if not math.isfinite(f) or not f.is_integer():
        return BAD
    return int(f)


def _to_float(v):
    if isinstance(v, (bool, np.bool_)):
        return BAD
    try:
        f = float(str(v).replace(",", "").strip())
    except ValueError:
        return BAD
    return f if math.isfinite(f) else BAD


def _to_timestamp(v):
    try:
        ts = pd.Timestamp(v)
    except (ValueError, TypeError):
        return BAD
    if ts is pd.NaT:
        return BAD
    return ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")


def parse_path_list(v):
    """Any stored representation of a file list -> list[str].

    Accepts native lists/arrays, JSON array text, Python list text (the
    v2.1 `astype("string")` format), or a single bare path.
    """
    if isinstance(v, (list, tuple, np.ndarray)):
        items = list(v)
    elif isinstance(v, str):
        s = v.strip()
        if s.startswith("["):
            items = None
            for loader in (json.loads, ast.literal_eval):
                try:
                    items = loader(s)
                    break
                except (ValueError, SyntaxError):
                    continue
            if not isinstance(items, (list, tuple)):
                return BAD
        else:
            items = [s]
    else:
        return BAD
    out = []
    for x in items:
        if is_missing(x):
            continue
        if not isinstance(x, str):
            return BAD
        x = x.strip()
        if x:
            out.append(x)
    return out or None


_CASTERS = {
    STRING: _to_string,
    BOOL: _to_bool,
    INT64: _to_int,
    FLOAT64: _to_float,
    TIMESTAMP: _to_timestamp,
    STRING_LIST: parse_path_list,
}


def _cast_column(values: pd.Series, field: Field):
    caster = _CASTERS[field.type]
    out, bad = [], []
    for idx, v in values.items():
        # Lists are checked before is_missing, which can't take an array.
        if field.type == STRING_LIST and isinstance(v, (list, tuple, np.ndarray)):
            r = caster(v)
        elif is_missing(v):
            r = None
        else:
            r = caster(v)
        if r is BAD:
            bad.append((idx, v))
            r = None
        if r is None and field.default is not None:
            r = field.default
        out.append(r)
    return out, bad


def conform(
    df: pd.DataFrame,
    table: str,
    allow_extra: bool = False,
) -> pa.Table:
    """Cast `df` to the named table's schema ("metadata" or "results").

    - Columns are output in schema order; missing columns get their default
      (or null when nullable).
    - Unknown columns raise, unless allow_extra=True (they are then dropped).
    - Uncastable values and nulls in non-nullable columns raise SchemaError.
    """
    fields = FIELDS_BY_TABLE[table]
    schema = SCHEMA_BY_TABLE[table]
    names = {f.name for f in fields}

    report: Dict[str, Dict[str, Any]] = {}
    extra = [c for c in df.columns if c not in names]
    if extra and not allow_extra:
        report["<columns>"] = {"problem": "not in schema", "count": len(extra), "examples": extra[:10]}

    arrays = []
    n = len(df)
    for f in fields:
        if f.name in df.columns:
            values, bad = _cast_column(df[f.name], f)
        else:
            values, bad = [f.default] * n, []
        if bad:
            report[f.name] = {
                "problem": f"can't cast to {f.type}",
                "count": len(bad),
                "examples": [repr(v)[:80] for _, v in bad[:5]],
                "rows": [i for i, _ in bad],
            }
        if not f.nullable:
            nulls = [i for i, v in zip(df.index, values) if v is None]
            if nulls:
                report.setdefault(f"{f.name} (null)", {
                    "problem": "null in non-nullable column",
                    "count": len(nulls),
                    "examples": [str(i) for i in nulls[:5]],
                    "rows": nulls,
                })
        arrays.append(pa.array(values, type=f.type))

    if report:
        raise SchemaError(table, report)
    return pa.Table.from_arrays(arrays, schema=schema)


def conform_df(df: pd.DataFrame, table: str, allow_extra: bool = False) -> pd.DataFrame:
    """conform() returned as pandas (list columns as Python lists)."""
    return conform(df, table, allow_extra=allow_extra).to_pandas()


def summary_field_names() -> List[str]:
    return [f.name for f in RESULTS_SUMMARY_FIELDS]


def file_field_names() -> List[str]:
    return [f.name for f in RESULTS_FILE_FIELDS]
