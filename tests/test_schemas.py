import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from shared import schemas

SCHEMES = sorted((Path(__file__).resolve().parent.parent / "schemes").glob("*.json"))


def test_no_mycosnp_scheme():
    assert not any(json.loads(p.read_text()).get("workflow") == "mycosnp" for p in SCHEMES)


@pytest.mark.parametrize("path", SCHEMES, ids=lambda p: p.stem)
def test_every_scheme_column_is_typed(path):
    """Results rows carry each scheme's summary columns and file types."""
    sc = json.loads(path.read_text())
    names = {f.name for f in schemas.RESULTS_FIELDS}
    summary = {str(k).lower() for k in sc.get("summary_columns", {})} - {"id"}
    files = {r["type"] for r in sc.get("reportable_files", []) if r.get("type")} | {"raw_reads"}
    assert not (summary - names), f"add to RESULTS_SUMMARY_FIELDS: {sorted(summary - names)}"
    assert not (files - names), f"add to RESULTS_FILE_FIELDS: {sorted(files - names)}"


def test_parse_path_list_forms():
    a, b = "s3://b/x_R1.fq.gz", "s3://b/x_R2.fq.gz"
    assert schemas.parse_path_list(f"['{a}', '{b}']") == [a, b]        # v2.1 Python list text
    assert schemas.parse_path_list(json.dumps([a, b])) == [a, b]       # JSON
    assert schemas.parse_path_list(np.array([a, b])) == [a, b]         # native array from Delta
    assert schemas.parse_path_list(a) == [a]                           # bare path
    assert schemas.parse_path_list("[]") is None
    assert schemas.parse_path_list("[1, 2]") is schemas.BAD


def _result(**kw):
    row = dict(id="S1", id_alt="S1", run="R1", workflow_alt="phoenix", accept=True, reject=False,
               status="accept", inspected_by="me", inspected_at="2026-12-17T10:00:00Z")
    row.update(kw)
    return row


def test_conform_results_casts_and_defaults():
    at = schemas.conform(pd.DataFrame([_result(read_depth="88.1", genome_length="5123456",
                                               raw_reads="['s3://b/a', 's3://b/b']", accept="True",
                                               reject="False", qc_reason="NA")]), "results")
    row = at.to_pylist()[0]
    assert row["reference"] == ""                      # key default
    assert row["read_depth"] == 88.1 and row["genome_length"] == 5123456
    assert row["raw_reads"] == ["s3://b/a", "s3://b/b"]
    assert row["accept"] is True and row["qc_reason"] is None
    assert str(at.schema.field("inspected_at").type) == "timestamp[us, tz=UTC]"


def test_conform_rejects_bad_values_and_unknown_columns():
    with pytest.raises(schemas.SchemaError) as e:
        schemas.conform(pd.DataFrame([_result(genome_length="5.1 Mb", made_up=1)]), "results")
    assert "genome_length" in e.value.report and "<columns>" in e.value.report


def test_conform_requires_non_nullable():
    with pytest.raises(schemas.SchemaError) as e:
        schemas.conform(pd.DataFrame([_result(inspected_by=None)]), "results")
    assert "inspected_by (null)" in e.value.report


def test_metadata_blank_keys_and_type():
    at = schemas.conform(pd.DataFrame([dict(id=None, id_alt="", workflow="vaper", workflow_alt="vaper",
                                            run="R1", file="f", timestamp="100", reportable=False,
                                            type=None, origin="o", current="c", inspected=False)]), "metadata")
    row = at.to_pylist()[0]
    assert row["id"] == "" and row["id_alt"] == "" and row["type"] == "other" and row["timestamp"] == 100
