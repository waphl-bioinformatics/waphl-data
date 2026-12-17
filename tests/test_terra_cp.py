import os

os.environ.setdefault("DEST_BUCKET", "res-bucket")
os.environ.setdefault("TERRA_WORKFLOW", "theiaprok_illumina_pe")
os.environ.setdefault("TERRA_SUBMISSIONENTITY", "sample")
os.environ.setdefault("TERRA_SUBMISSIONTIME", "1700000000")

from prod2res_terra.cp import core  # noqa: E402


def test_array_attributes_become_separate_files():
    assert core.gs_uri_list(["gs://b/a.fq", "gs://b/b.fq"]) == ["gs://b/a.fq", "gs://b/b.fq"]
    assert core.gs_uri_list("gs://b/a.fq") == ["gs://b/a.fq"]
    assert core.gs_uri_list("not a uri") == []


def test_run_level_detection_keeps_every_shared_file_and_sample_files():
    rows = [
        {"id": "S1", "assembly_fasta": ["gs://b/S1.fa"], "ref": ["gs://b/refA.fa"], "reads": ["gs://b/S1_1.fq", "gs://b/S1_2.fq"]},
        {"id": "S2", "assembly_fasta": ["gs://b/S2.fa"], "ref": ["gs://b/refA.fa"], "reads": ["gs://b/S2_1.fq"]},
        {"id": "S3", "assembly_fasta": ["gs://b/S3.fa"], "ref": ["gs://b/refB.fa"], "reads": []},
        {"id": "S4", "assembly_fasta": ["gs://b/S4.fa"], "ref": ["gs://b/refB.fa"], "reads": []},
    ]
    assert core.identify_run_level_files(rows) == {"gs://b/refA.fa": "ref", "gs://b/refB.fa": "ref"}

    files = core.build_file_metadata(rows, None, {"reportable_files": [{"terra_column": "assembly_fasta", "type": "assembly"}]})
    origins = [f["origin"] for f in files]
    assert sorted(origins) == sorted(set(origins))                      # each file once
    assert {"gs://b/S1_1.fq", "gs://b/S1_2.fq", "gs://b/S2_1.fq"} <= set(origins)
    run_level = [f for f in files if f["id"] == ""]
    assert {f["origin"] for f in run_level} == {"gs://b/refA.fa", "gs://b/refB.fa"}
    by_origin = {f["origin"]: f for f in files}
    assert by_origin["gs://b/S1.fa"]["type"] == "assembly" and by_origin["gs://b/S1.fa"]["reportable"]
    assert by_origin["gs://b/S1_1.fq"]["type"] == "other"
