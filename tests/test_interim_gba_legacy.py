"""src/interim_gba: legacy-format gba.csv built from the results table
(local tables, no AWS)."""
import os

import pandas as pd

os.environ.setdefault("RES_BUCKET", "res-bucket")
from interim_gba import lambda_function as gba  # noqa: E402
from shared import data_processing, io_ops  # noqa: E402

HEADER = ("id,workflow,timestamp,qc,qc_reason,read_depth,assembly_len,n_contigs,per_gc,species,species_conf,"
          "mlst_1,mlst_2,mlst_1_scheme,mlst_2_scheme,beta_amr,other_amr,plasmids,vir_genes,fastq_1,fastq_2,assembly")


def _res(id_, run, wf="phoenix", reads=None, asm=None, reject=False, at="2026-11-01", **kw):
    r = {"id": id_, "id_alt": id_, "run": run, "workflow_alt": wf, "reference": "",
         "accept": not reject, "reject": reject, "status": "reject" if reject else "accept",
         "inspected_by": "amy", "inspected_at": pd.Timestamp(at, tz="UTC"), "summary": f"s3://res/{run}/summary.tsv",
         "raw_reads": reads if reads is not None else [f"s3://res/data/{run}/{id_}_S1_L001_R1_001.fastq.gz",
                                                       f"s3://res/data/{run}/{id_}_S1_L001_R2_001.fastq.gz"],
         "assembly": asm if asm is not None else [f"s3://res/data/{run}/{id_}.filtered.scaffolds.fa.gz"],
         "log": [], "files_reportable": [], "files_supplementary": [],
         "qc_status": "PASS", "qc_reason": "", "read_depth": 91.16, "genome_length": 5000000, "genome_fraction": 0.99,
         "number_contigs": 40, "gc_ratio": 50.6, "species": "Escherichia coli", "species_confidence": "High (99%)",
         "subtype_1": "131", "subtype_2": "43", "amr_genes_beta_lactam": "blaTEM-1,blaCTX-M-15",
         "amr_genes_other": "", "plasmid_replicons": "IncFIB(AP001918)", "hypervirulence_genes": ""}
    r.update(kw)
    return r


def _setup(tmp):
    results = [
        _res("2026JQ-00101-WA-SH798-260528", "R1", read_depth=50.0, at="2026-05-28"),
        _res("2026JQ-00101-WA-SH798-260601", "R2", at="2026-06-01"),               # newer: kept
        _res("2026JQ-00102", "R1", qc_status="FAIL"),
        _res("2026JQ-00103", "R1", reject=True),
        _res("2026JQ-00104", "R1", reads=[], asm=[], species=""),                 # missing values: null
        _res("WA1234567", "TP1", wf="theiaprok", qc_status="PASS", species="Staphylococcus aureus",
             reads=["gs://x/WA1234567_1.fastq.gz", "gs://x/WA1234567_2.fastq.gz"],
             asm=["gs://x/other.fasta", "gs://x/WA1234567_contigs.fasta"], subtype_2="", species_confidence=""),
    ]
    io_ops.write_delta(pd.DataFrame(results), str(tmp / "b/tables/results"),
                       key_cols=data_processing.RESULTS_TABLE_MERGE_KEYS,
                       partition_by=data_processing.RESULTS_TABLE_PARTITIONS, table="results")
    return tmp / "b"


def _meta_row(current, workflow, ts):
    """A metadata-table row (used by the gba_compare tests)."""
    return {"id": "", "id_alt": "", "workflow": workflow, "workflow_alt": "phoenix", "run": "R",
            "file": os.path.basename(current), "timestamp": ts, "reportable": True, "type": "summary",
            "origin": current, "current": current, "inspected": True, "inspected_by": "amy",
            "inspected_at": pd.Timestamp("2026-11-01", tz="UTC")}


def test_gba_from_results(tmp_path):
    b = _setup(tmp_path)
    new, trace = gba.build_from_tables(f"{b}/tables/results", ["phoenix", "theiaprok"], return_trace=True)
    assert gba.to_csv_text(new).splitlines()[0] == HEADER
    assert list(new.columns) == gba.LEGACY_COLUMNS
    rows = new.set_index("id")
    assert sorted(rows.index) == ["2026JQ-00101", "2026JQ-00104", "WA1234567"]
    assert trace.set_index("id_alt")["outcome"].to_dict() == {
        "2026JQ-00101-WA-SH798-260528": "older_duplicate", "2026JQ-00101-WA-SH798-260601": "gba",
        "2026JQ-00102": "qc_fail", "2026JQ-00103": "rejected", "2026JQ-00104": "gba", "WA1234567": "gba"}

    r = rows.loc["2026JQ-00101"]
    assert r.to_dict() == {
        "workflow": "phoenix", "timestamp": "null", "qc": "PASS", "qc_reason": "null", "read_depth": "91.16",
        "assembly_len": "5000000", "n_contigs": "40", "per_gc": "50.6", "species": "Escherichia_coli",
        "species_conf": "High_(99%)", "mlst_1": "131", "mlst_2": "43", "mlst_1_scheme": "null",
        "mlst_2_scheme": "null", "beta_amr": "blaTEM-1;blaCTX-M-15", "other_amr": "null",
        "plasmids": "IncFIB(AP001918)", "vir_genes": "null",
        "fastq_1": "s3://res/data/R2/2026JQ-00101-WA-SH798-260601_S1_L001_R1_001.fastq.gz",
        "fastq_2": "s3://res/data/R2/2026JQ-00101-WA-SH798-260601_S1_L001_R2_001.fastq.gz",
        "assembly": "s3://res/data/R2/2026JQ-00101-WA-SH798-260601.filtered.scaffolds.fa.gz"}
    m = rows.loc["2026JQ-00104"]
    assert (m["species"], m["fastq_1"], m["fastq_2"], m["assembly"]) == ("null",) * 4
    t = rows.loc["WA1234567"]
    assert (t["workflow"], t["fastq_1"], t["fastq_2"], t["assembly"], t["mlst_2"], t["species_conf"]) == \
        ("theiaprok", "gs://x/WA1234567_1.fastq.gz", "gs://x/WA1234567_2.fastq.gz",
         "gs://x/WA1234567_contigs.fasta", "null", "null")
    assert "," not in "".join(new.astype(str).values.ravel())


def test_helpers():
    assert gba.legacy_id("2026JQ-00101-WA-SH798-260528") == "2026JQ-00101"
    assert gba.legacy_id("X-WA1234567") == "X"
    assert gba.legacy_id("ABC_WA1234567_S1") == "WA1234567"
    assert gba.legacy_value("a, b c") == "a;_b_c" and gba.legacy_value("") == "null" and gba.legacy_value(None) == "null"
    assert gba.legacy_value(5000000.0) == "5000000" and gba.legacy_value(91.16) == "91.16"
    assert gba.select_fastqs(["s3://a/x_R2.fastq.gz", "s3://a/x_R1.fastq.gz"]) == ("s3://a/x_R1.fastq.gz",
                                                                                     "s3://a/x_R2.fastq.gz")
    assert gba.select_fastqs(["s3://a/x_1.fq.gz"]) == ("s3://a/x_1.fq.gz", None)
    assert gba.select_fastqs([]) == (None, None)


def test_timestamp_from_run_timestamp(tmp_path):
    ts = lambda e: pd.Timestamp(e, unit="s", tz="UTC")  # noqa: E731
    results = [
        # Inspected later, but an older run: the newer run wins.
        _res("2026JQ-00301-WA-A", "R1", at="2026-12-01", run_timestamp=ts(1700000000), read_depth=10.0),
        _res("2026JQ-00301-WA-B", "R2", at="2026-11-01", run_timestamp=ts(1750000000), read_depth=20.0),
        _res("2026JQ-00302", "R3"),                                     # no run time: null
    ]
    io_ops.write_delta(pd.DataFrame(results), str(tmp_path / "results"),
                       key_cols=data_processing.RESULTS_TABLE_MERGE_KEYS,
                       partition_by=data_processing.RESULTS_TABLE_PARTITIONS, table="results")
    rows = gba.build_from_tables(str(tmp_path / "results"), ["phoenix"]).set_index("id")
    assert (rows.loc["2026JQ-00301", "timestamp"], rows.loc["2026JQ-00301", "read_depth"]) == ("1750000000", "20")
    assert rows.loc["2026JQ-00302", "timestamp"] == "null"
