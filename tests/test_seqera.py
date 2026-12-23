"""shared.seqera: workflow configs, launch request building, and the API client (fake HTTP)."""
import json

import pytest

from shared import seqera

LAUNCHPAD_LAUNCH = {
    "id": "L1", "dateCreated": "2026-01-01", "computeEnv": {"id": "ce-1", "name": "aws"},
    "pipeline": "https://github.com/CDCgov/phoenix", "revision": "v2.1.0", "workDir": "s3://work/w",
    "paramsText": "kraken2db: s3://db/k2\nmin_reads: 100\n", "configText": "process.cpus = 2",
    "configProfiles": ["aws"], "resume": False, "sessionId": "abc",
}


def write_cfg(root, workflow, launch, nextflow=None):
    d = root / workflow
    d.mkdir(parents=True)
    (d / "launch.json").write_text(json.dumps(launch))
    if nextflow is not None:
        (d / "nextflow.config").write_text(nextflow)


def test_launchable_workflows_and_config_loading(tmp_path):
    write_cfg(tmp_path, "phoenix", {"launchpad": "phoenix"}, "process.memory = '8 GB'")
    write_cfg(tmp_path, "_example", {"launchpad": "x"})
    write_cfg(tmp_path, "vaper", {"pipeline": "https://github.com/x/vaper"})          # no compute env
    assert seqera.launchable_workflows(tmp_path) == ["phoenix", "vaper"]
    cfg = seqera.load_workflow_config("phoenix", tmp_path)
    assert cfg["_config_text"] == "process.memory = '8 GB'" and cfg["input_param"] == "input"
    with pytest.raises(seqera.SeqeraError, match="compute_env_id"):
        seqera.load_workflow_config("vaper", tmp_path)
    with pytest.raises(seqera.SeqeraError, match="No launch configuration"):
        seqera.load_workflow_config("theiaprok", tmp_path)


def test_build_launch_merges_launchpad_config_and_run_paths():
    cfg = {"launchpad": "phoenix", "params": {"min_reads": 500}, "revision": "v2.1.1",
           "input_param": "input", "outdir_param": "outdir", "_config_text": "process.memory = '8 GB'"}
    p = seqera.run_paths("prod", "phoenix", "phoenix_20261221-1500")
    launch = seqera.build_launch(cfg, LAUNCHPAD_LAUNCH, manifest=p["manifest"], outdir=p["outdir"],
                                 run_name="phoenix_20261221-1500")
    assert launch["computeEnvId"] == "ce-1" and launch["revision"] == "v2.1.1"            # launch.json wins
    assert "id" not in launch and "sessionId" not in launch and "computeEnv" not in launch
    text = launch["paramsText"]                                                          # YAML kept, merged
    assert "kraken2db: s3://db/k2" in text and "min_reads: 100" not in text
    assert '"input": "s3://prod/workflow/phoenix/runs/phoenix_20261221-1500/manifest.csv"' in text
    assert launch["configText"].startswith("process.cpus = 2") and "8 GB" in launch["configText"]
    assert launch["runName"] == "phoenix_20261221-1500" and launch["configProfiles"] == ["aws"]


def test_build_launch_direct_pipeline_and_missing_fields():
    cfg = {"pipeline": "https://github.com/x/vaper", "compute_env_id": "ce-9", "work_dir": "s3://w",
           "input_param": "samplesheet", "outdir_param": "outdir"}
    launch = seqera.build_launch(cfg, None, manifest="s3://m", outdir="s3://o", run_name="vaper_1")
    assert launch["computeEnvId"] == "ce-9" and launch["workDir"] == "s3://w"
    assert json.loads(launch["paramsText"]) == {"samplesheet": "s3://m", "outdir": "s3://o"}
    with pytest.raises(seqera.SeqeraError, match="computeEnvId"):
        seqera.build_launch({"pipeline": "x"}, None, manifest="m", outdir="o", run_name="r")


@pytest.mark.parametrize("name, ok", [("phoenix_20261221-1500", True), ("a", True), ("Phoenix_1", False),
                                      ("1phoenix", False), ("ph__x", False), ("ph x", False), ("p" * 81, False)])
def test_run_names(name, ok):
    if ok:
        seqera.check_run_name(name)
    else:
        with pytest.raises(seqera.SeqeraError):
            seqera.check_run_name(name)


class Resp:
    def __init__(self, status, body):
        self.status_code, self._body = status, body
        self.content = json.dumps(body).encode()
        self.text = self.content.decode()

    def json(self):
        return self._body


class FakeSeqera:
    """Minimal Seqera API: Launchpad lookup, saved launch, launch."""

    def __init__(self, pipelines=None, fail_launch=False):
        self.calls, self.launched = [], []
        self.pipelines = pipelines if pipelines is not None else [{"pipelineId": 42, "name": "phoenix"},
                                                                    {"pipelineId": 43, "name": "phoenix-dev"}]
        self.fail_launch = fail_launch

    def request(self, method, url, params=None, json=None, headers=None, timeout=None):
        self.calls.append((method, url, dict(params or {}), headers))
        assert headers["Authorization"] == "Bearer TOKEN" and params["workspaceId"] == "123"
        if method == "GET" and url.endswith("/pipelines"):
            return Resp(200, {"pipelines": self.pipelines})
        if method == "GET" and url.endswith("/pipelines/42/launch"):
            return Resp(200, {"launch": LAUNCHPAD_LAUNCH})
        if method == "POST" and url.endswith("/workflow/launch"):
            if self.fail_launch:
                return Resp(400, {"message": "Invalid compute environment"})
            self.launched.append(json["launch"])
            return Resp(200, {"workflowId": "wf-777"})
        return Resp(404, {"message": "not found"})


def test_client_launchpad_lookup_and_launch():
    http = FakeSeqera()
    client = seqera.Seqera("TOKEN", "https://api.cloud.seqera.io/", "123", session=http)
    launch = client.prepare({"launchpad": "Phoenix", "input_param": "input", "outdir_param": "outdir"},
                            manifest="s3://m", outdir="s3://o", run_name="phoenix_1")
    assert client.launch(launch) == "wf-777"
    assert http.calls[0][1] == "https://api.cloud.seqera.io/pipelines"
    assert http.launched[0]["pipeline"] == "https://github.com/CDCgov/phoenix"


def test_client_errors_are_readable():
    client = seqera.Seqera("TOKEN", "https://api", "123", session=FakeSeqera(pipelines=[]))
    with pytest.raises(seqera.SeqeraError, match="No Launchpad pipeline named 'phoenix'"):
        client.find_pipeline("phoenix")
    client = seqera.Seqera("TOKEN", "https://api", "123", session=FakeSeqera(fail_launch=True))
    with pytest.raises(seqera.SeqeraError, match="400: Invalid compute environment"):
        client.launch({"pipeline": "x"})
    with pytest.raises(seqera.SeqeraError, match="workspace ID"):
        seqera.Seqera("TOKEN", "https://api", "", session=FakeSeqera())


def test_yaml_params_merged_as_text():
    text = ("# Launchpad defaults\n"
            "kraken2db: s3://db/k2\n"
            "input: s3://old/manifest.csv\n"
            "busco:\n  lineage: bacteria\n  mode: genome\n"
            "outdir:\n  - s3://old/out\n"
            "'quoted key': keep\n"
            "skip_list:\n- a\n- b\n"
            "min_reads: 100   # comment\n")
    out = seqera._merge_params(text, {"min_reads": 500, "busco": {"lineage": "enterobacterales"},
                                      "input": "s3://m", "outdir": "s3://o", "new-param": [1, "two"]})
    assert "s3://old" not in out and "min_reads: 100" not in out and "mode: genome" not in out
    assert "# Launchpad defaults" in out and "'quoted key': keep" in out and "- b" in out
    yaml = pytest.importorskip("yaml")                       # dev check only; the app doesn't need PyYAML
    assert yaml.safe_load(out) == {"kraken2db": "s3://db/k2", "quoted key": "keep", "skip_list": ["a", "b"],
                                   "min_reads": 500, "busco": {"lineage": "enterobacterales"},
                                   "input": "s3://m", "outdir": "s3://o", "new-param": [1, "two"]}


def test_json_params_stay_json_and_bad_json_is_refused():
    assert json.loads(seqera._merge_params('{"a": 1, "input": "x"}', {"input": "s3://m"})) == {"a": 1, "input": "s3://m"}
    assert json.loads(seqera._merge_params("", {"input": "s3://m"})) == {"input": "s3://m"}
    with pytest.raises(seqera.SeqeraError, match="look like JSON"):
        seqera._merge_params('{"a": 1,', {"input": "s3://m"})
