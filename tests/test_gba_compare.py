"""helpers/gba_compare.py: build the new gba.csv with the interim export and
compare it with the current one (local tables, no AWS)."""
import sys
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "helpers"))
sys.path.insert(0, str(HERE))
import gba_compare as gc  # noqa: E402
import test_interim_gba_legacy as legacy  # noqa: E402


def test_compare_end_to_end(tmp_path, capsys):
    b = legacy._setup(tmp_path)
    from shared import data_processing, io_ops
    extra_file = {**legacy._meta_row("s3://res/data/R9/2026JQ-00200_R1.fastq.gz", "phoenix", 1),
                  "id": "2026JQ-00200-WA-X", "id_alt": "2026JQ-00200-WA-X", "run": "R9", "type": "raw_reads",
                  "inspected": False, "inspected_by": None, "inspected_at": pd.NaT}
    io_ops.write_delta(pd.DataFrame([extra_file]), str(b / "tables/metadata"),
                       key_cols=data_processing.FILES_TABLE_MERGE_KEYS,
                       partition_by=data_processing.FILES_TABLE_PARTITIONS, table="metadata")
    new, trace = gc.build_new(str(b), ["phoenix", "theiaprok"])
    assert set(trace["outcome"]) == {"gba", "older_duplicate", "qc_fail", "rejected"}
    assert list(new.columns) == legacy.HEADER.split(",")

    cur = new.copy()
    cur.loc[cur["id"] == "2026JQ-00101", "read_depth"] = "80.5"                       # value changed
    cur.loc[cur["id"] == "2026JQ-00101", "assembly"] = "s3://old/2026JQ-00101.scaffolds.fa.gz"  # file name differs
    cur.loc[cur["id"] == "WA1234567", "fastq_1"] = "s3://old/place/" + \
        cur.loc[cur["id"] == "WA1234567", "fastq_1"].iloc[0].rsplit("/", 1)[-1]           # relocated
    cur = cur[cur["id"] != "2026JQ-00104"]                                              # new only
    extra = pd.concat([cur.iloc[[0]].assign(id=i) for i in
                       ("2025JQ-09999", "2026JQ-00102", "2026JQ-00103", "2026JQ-00200")])
    dup = cur[cur["id"] == "WA1234567"]
    cur = pd.concat([cur, extra, dup])                                                  # + a duplicate id
    cur_csv = tmp_path / "cur.csv"
    cur.to_csv(cur_csv, index=False)

    out = str(tmp_path / "cmp")
    assert gc.main(["--bucket", str(b), "--current", str(cur_csv), "--out", out,
                    "--workflow-alts", "phoenix,theiaprok"]) == 0
    text = capsys.readouterr().out
    assert "Keys: id" in text
    assert "Missing from the new file: 4 rows (4 samples)" in text
    assert "Only in the new file: 1" in text
    assert "Duplicated keys (left out of the value comparison): current 1 keys / 2 rows" in text
    assert "Columns only in current" not in text

    miss_rows = pd.read_csv(f"{out}_missing.csv", dtype=str, keep_default_na=False).set_index("id")
    assert miss_rows["reason"].to_dict() == {
        "2025JQ-09999": "not in the results or metadata tables",
        "2026JQ-00102": "newest result has qc FAIL",
        "2026JQ-00103": "result rejected in review",
        "2026JQ-00200": "files transferred, no result yet (in the inspect queue)"}
    assert "Why ids are missing from the new file:" in text
    vd = pd.read_csv(f"{out}_value_diffs.csv", dtype=str, keep_default_na=False)
    assert list(zip(vd["id"], vd["column"], vd["current"], vd["new"])) == \
        [("2026JQ-00101", "read_depth", "80.5", "91.16")]
    pdiff = pd.read_csv(f"{out}_path_diffs.csv", dtype=str, keep_default_na=False)
    assert list(zip(pdiff["id"], pdiff["column"])) == [("2026JQ-00101", "assembly")]
    assert "read_depth                    1" in text
    assert "fastq_1" in text and Path(f"{out}_new_gba.csv").exists()


def test_compare_values_and_paths():
    b = pd.DataFrame({"id": ["A", "B"], "read_depth": ["91.16", "45"], "species": ["E_coli", "S_aureus"],
                      "assembly": ["s3://n/A.fa", "s3://n/B.fa"], "fastq_1": ["s3://n/A_R1.fastq.gz", "null"]})
    a = b.copy()
    a.loc[0, "read_depth"] = "80.5"
    a.loc[1, "assembly"] = "s3://old/B_other.fa"
    a.loc[0, "fastq_1"] = "s3://old/A_R1.fastq.gz"
    r = gc.compare(a, b)
    assert r["value_counts"] == {"read_depth": 1, "species": 0}
    assert r["path_counts"]["assembly"] == {"identical": 1, "relocated": 0, "names_differ": 1}
    assert r["path_counts"]["fastq_1"] == {"identical": 1, "relocated": 1, "names_differ": 0}


def test_value_rules():
    assert gc.same_value("", "nan") and gc.same_value("None", "") and gc.same_value("null", "")
    assert gc.same_value("5000000", "5000000.0")
    assert not gc.same_value("80.5", "81")
    assert gc.same_value("True", "true")
    assert gc.same_value("a; b", "b;a")
    assert not gc.same_value("PASS", "FAIL")
    assert gc.path_state("['s3://a/x.fa']", "s3://b/x.fa") == "relocated"
    assert gc.path_state("s3://a/x.fa", "s3://a/z.fa") == "names_differ"
