"""Mock S3 (moto server) + realistic tables for driving the dashboard headlessly.

Imported only by test_dashboard_flow.py (sets AWS_* env vars for the mock)."""
import io
import os
import sys

from pathlib import Path
REPO = str(Path(__file__).resolve().parent.parent)
import socket
_s = socket.socket(); _s.bind(("127.0.0.1", 0)); PORT = _s.getsockname()[1]; _s.close()
ENV = {
    "AWS_ENDPOINT_URL": f"http://127.0.0.1:{PORT}",
    "AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test",
    "AWS_DEFAULT_REGION": "us-east-1", "AWS_REGION": "us-east-1",
    "AWS_ALLOW_HTTP": "true", "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    "PROD_BUCKET": "prod", "RES_BUCKET": "res", "USER": "tester",
}
sys.path.insert(0, f"{REPO}/src")


def activate():
    """Point AWS clients at the mock; returns a function that restores the environment."""
    saved = {k: os.environ.get(k) for k in ENV}
    os.environ.update(ENV)

    def restore():
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
    return restore


def start_server():
    import logging
    logging.getLogger("werkzeug").setLevel(logging.ERROR)
    from moto.server import ThreadedMotoServer
    srv = ThreadedMotoServer(port=PORT, verbose=False)
    srv.start()
    # moto keeps its state in-process across server restarts: start every test clean.
    import urllib.request
    urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{PORT}/moto-api/reset", method="POST"))
    return srv


def seed():
    import boto3
    import pandas as pd
    from shared import io_ops, data_processing as dp

    s3 = boto3.client("s3")
    for b in ("prod", "res"):
        s3.create_bucket(Bucket=b)

    def put(key, body):
        s3.put_object(Bucket="res", Key=key, Body=body)

    def path(i, wf, run, f, ts=100):
        return f"data/id={i}/workflow={wf}/run={run}/file={f}/timestamp={ts}/{f}"

    rows = []

    def add(i, wf, run, f, t, rep=True, body=b"x"):
        k = path(i, wf, run, f)
        put(k, body)
        rows.append(dp.standardize_data(dict(id=i, workflow=wf, run=run, file=f, timestamp=100, reportable=rep, type=t,
                                             origin=f"s3://prod/workflow/{wf}/runs/{run}/{f}", current=f"s3://res/{k}"),
                                        dp.FILES_TABLE_KEYS))

    # Phoenix run: 6 samples, real summary
    ph = [f"2026JQ-00{n}-WA-SH798-260528" for n in range(101, 107)]
    summ = io.StringIO()
    pd.DataFrame({
        "ID": ph, "Auto_QC_Outcome": ["PASS", "PASS", "FAIL", "PASS", "FAIL", "PASS"],
        "Auto_QC_Failure_Reason": ["", "", "low coverage", "", "contamination", ""],
        "Estimated_Coverage": [88.1, 74.2, 12.0, 101.5, 45.0, 66.6], "Genome_Length": [5123456, 5098765, 4800000, 5200000, 6100000, 5000001],
        "#_of_Scaffolds_>500bp": [104, 99, 812, 88, 450, 120], "GC_%": [50.7, 50.6, 49.9, 50.8, 53.1, 50.5],
        "Species": ["Escherichia coli"] * 4 + ["Klebsiella pneumoniae", "Escherichia coli"],
        "Taxa_Confidence": ["ANI 99%"] * 6, "MLST_1": ["ST131", "ST73", "-", "ST131", "ST258", "ST69"],
    }).to_csv(summ, sep="\t", index=False)
    for i in ph:
        add(i, "phoenix", "WA-SH798-260528", f"{i}_R1.fastq.gz", "raw_reads")
        add(i, "phoenix", "WA-SH798-260528", f"{i}.scaffolds.fa.gz", "assembly")
    add("", "phoenix", "WA-SH798-260528", "Phoenix_Summary.tsv", "summary", body=summ.getvalue().encode())
    add("", "phoenix", "WA-SH798-260528", "multiqc_report.html", "log", body=b"<html>report</html>")
    add("", "phoenix", "WA-SH798-260528", "pipeline_trace.txt", "other", rep=False)

    # VAPER run: S1 two references, S2 one
    vsum = io.StringIO()
    pd.DataFrame({"id": ["VS1", "VS1", "VS2"], "reference": ["Influenza A H1", "Influenza A N1", "RSV A"],
                  "assembly_qc": ["PASS", "FAIL", "PASS"], "assembly_est_depth": [1534.2, 12.0, 455.0],
                  "assembly_length": [1701, 1400, 15200], "species": ["Influenza A", "Influenza A", "RSV"],
                  "segment": ["HA", "NA", ""]}).to_csv(vsum, index=False)
    for i, refs in (("VS1", ["Influenza_A_H1", "Influenza_A_N1"]), ("VS2", ["RSV_A"])):
        add(i, "vaper", "VR1", f"{i}_R1.fastq.gz", "raw_reads")
        for r in refs:
            add(i, "vaper", "VR1", f"{i}_{r}.fa.gz", "assembly")
    add("", "vaper", "VR1", "VAPER-summary.csv", "summary", body=vsum.getvalue().encode())
    add("", "vaper", "VR1", "multiqc_report.html", "log")

    df = dp.clean_dataframe(pd.DataFrame(rows))
    io_ops.write_delta(df, "s3://res/tables/metadata", key_cols=dp.FILES_TABLE_MERGE_KEYS,
                       partition_by=dp.FILES_TABLE_PARTITIONS, table="metadata", update_cols=[])
    return len(df)


def app_test(page, timeout=60):
    from streamlit.testing.v1 import AppTest
    os.chdir(REPO)
    at = AppTest.from_file(f"{REPO}/dashboard/workflows/{page}", default_timeout=timeout)
    at.session_state["user"] = "tester"
    at.session_state["prod_bucket"] = "prod"
    at.session_state["res_bucket"] = "res"
    return at
