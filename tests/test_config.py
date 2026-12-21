"""shared.config: settings, wiring overrides, secrets and Google credentials; helpers/waphl_config.py."""
import json
import os
import stat
import sys
import threading
import types

import boto3
import pytest
from moto import mock_aws

from shared import config

GOOGLE_USER = {"type": "authorized_user", "client_id": "cid", "client_secret": "csecret", "refresh_token": "rtok"}
BASESPACE = {"environments": [{"name": "main", "api_server": "https://api.basespace.illumina.com",
                               "access_token": "TOKEN"}]}


@pytest.fixture(autouse=True)
def clean(monkeypatch):
    for var in list(config.ENV_OVERRIDES) + [config.STACK_ENV, config.CONFIG_PARAMETER_ENV, config.STACK_PARAMETER_ENV,
                                             config.CONFIG_FILE_ENV, config.GOOGLE_SECRET_ENV, config.GOOGLE_FILE_ENV,
                                             config.BASESPACE_SECRET_ENV, config.BASESPACE_LOCAL_ENV,
                                             "GOOGLE_APPLICATION_CREDENTIALS"]:
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-west-2")
    config.clear_cache()
    config._remove_credentials_dir()
    yield
    config.clear_cache()
    config._remove_credentials_dir()


@pytest.fixture
def aws():
    with mock_aws():
        yield boto3.client("ssm"), boto3.client("secretsmanager")


# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------
def test_defaults_document_and_old_env_names():
    s = config.build_settings({}, environ={})
    assert s.terra.workspaces == [] and s.bs2res.lookback_days == 30 and s.interim_gba.workflows == ["phoenix", "theiaprok"]

    s = config.build_settings({"terra": {"project": "p", "workspaces": "a, b"}, "bs2res": {"count_reads": "false"}},
                              environ={"LOOKBACK_DAYS": "7", "TERRA_PROJECT": "from-env"})
    assert s.terra.project == "from-env" and s.terra.workspaces == ["a", "b"]      # env wins; comma list split
    assert s.bs2res.lookback_days == 7 and s.bs2res.count_reads is False


@pytest.mark.parametrize("doc, msg", [
    ({"terra": {"workspace": ["x"]}}, "Unknown setting terra.workspace"),
    ({"terraa": {}}, "Unknown config section"),
    ({"bs2res": {"lookback_days": "soon"}}, "bs2res.lookback_days should be int"),
    ({"bs2res": {"count_reads": "maybe"}}, "should be bool"),
    ({"terra": ["x"]}, "must be a JSON object"),
])
def test_bad_settings_are_refused(doc, msg):
    with pytest.raises(config.ConfigError, match=msg):
        config.build_settings(doc, environ={})


def test_settings_from_ssm_cached_and_refreshed(aws, monkeypatch):
    ssm, _ = aws
    ssm.put_parameter(Name="/stk/config", Value=json.dumps({"terra": {"workspaces": ["ws1"]}}), Type="String")
    monkeypatch.setenv(config.STACK_ENV, "stk")                          # parameter name derived from the stack
    assert config.settings().terra.workspaces == ["ws1"]
    ssm.put_parameter(Name="/stk/config", Value=json.dumps({"terra": {"workspaces": ["ws2"]}}), Type="String",
                      Overwrite=True)
    assert config.settings().terra.workspaces == ["ws1"]                 # cached
    assert config.settings(refresh=True).terra.workspaces == ["ws2"]

    ssm.put_parameter(Name="/stk/config", Value="{not json", Type="String", Overwrite=True)
    with pytest.raises(config.ConfigError, match="not valid JSON"):
        config.settings(refresh=True)


def test_settings_from_local_file_and_none_configured(tmp_path, monkeypatch):
    assert config.settings().terra.project == ""                         # nothing configured: defaults, no AWS call
    f = tmp_path / "c.json"
    f.write_text(json.dumps({"interim_gba": {"output_key": "x.csv"}}))
    monkeypatch.setenv(config.CONFIG_FILE_ENV, str(f))
    assert config.settings().interim_gba.output_key == "x.csv"


def test_override_env_is_per_thread_and_reaches_settings(monkeypatch):
    monkeypatch.setenv("DEST_BUCKET", "process-wide")
    seen = {}

    def other():
        seen["other"] = config.env("DEST_BUCKET")

    with config.override_env(DEST_BUCKET="mine", TERRA_PROJECT="proj", JOB_QUEUE=None):
        t = threading.Thread(target=other)
        t.start()
        t.join()
        assert config.env("DEST_BUCKET") == "mine"
        assert config.settings().terra.project == "proj"
    assert seen["other"] == "process-wide"                               # another session is unaffected
    assert config.env("DEST_BUCKET") == "process-wide" and os.environ["DEST_BUCKET"] == "process-wide"
    with pytest.raises(config.ConfigError, match="JOB_QUEUE is not set"):
        config.env("JOB_QUEUE", required=True)


# ---------------------------------------------------------------------------
# Secrets
# ---------------------------------------------------------------------------
def test_basespace_secret_empty_then_set(aws, monkeypatch):
    _, sm = aws
    arn = sm.create_secret(Name="stk/basespace", SecretString="{}")["ARN"]
    monkeypatch.setenv(config.BASESPACE_SECRET_ENV, arn)
    with pytest.raises(config.ConfigError, match="is empty"):
        config.basespace_environments()
    sm.put_secret_value(SecretId=arn, SecretString=json.dumps(BASESPACE))
    from bs2res import basespace
    assert basespace.load_environments(refresh=True)[0]["access_token"] == "TOKEN"


def test_secret_ids_fall_back_to_stack_wiring(aws, monkeypatch):
    ssm, sm = aws
    arn = sm.create_secret(Name="stk/google-credentials", SecretString=json.dumps(GOOGLE_USER))["ARN"]
    ssm.put_parameter(Name="/stk/stack", Value=json.dumps({"google_secret": arn}), Type="String")
    monkeypatch.setenv(config.STACK_ENV, "stk")
    assert config.google_credentials_info()["type"] == "authorized_user"


def test_use_google_credentials_private_file_rotation_and_cleanup(aws, monkeypatch):
    _, sm = aws
    arn = sm.create_secret(Name="stk/google-credentials", SecretString="{}")["ARN"]
    monkeypatch.setenv(config.GOOGLE_SECRET_ENV, arn)
    with pytest.raises(config.ConfigError, match="is empty"):
        config.use_google_credentials()

    sm.put_secret_value(SecretId=arn, SecretString=json.dumps(GOOGLE_USER))
    fake_fiss = types.ModuleType("firecloud.api")
    setattr(fake_fiss, "__SESSION", "old-session")
    monkeypatch.setitem(sys.modules, "firecloud.api", fake_fiss)

    path = config.use_google_credentials(refresh=True)
    assert os.environ["GOOGLE_APPLICATION_CREDENTIALS"] == path
    assert json.load(open(path)) == GOOGLE_USER
    assert stat.S_IMODE(os.stat(path).st_mode) == 0o600
    assert stat.S_IMODE(os.stat(os.path.dirname(path)).st_mode) == 0o700
    assert getattr(fake_fiss, "__SESSION") == "old-session"              # first load: nothing to reset

    assert config.use_google_credentials() == path                       # unchanged: same file
    rotated = {**GOOGLE_USER, "refresh_token": "new"}
    sm.put_secret_value(SecretId=arn, SecretString=json.dumps(rotated))
    assert config.use_google_credentials(refresh=True) == path
    assert json.load(open(path))["refresh_token"] == "new"
    assert getattr(fake_fiss, "__SESSION") is None                       # FISS reconnects with the new key

    creds = config.google_credentials()                                  # in memory, no file needed
    assert creds.refresh_token == "new"

    d = os.path.dirname(path)
    config._remove_credentials_dir()                                     # what atexit runs
    assert not os.path.exists(d)


def test_google_sources_and_bad_values(aws, tmp_path, monkeypatch):
    assert config.use_google_credentials() is None                       # nothing set: application defaults
    with pytest.raises(config.ConfigError, match="no longer read from S3"):
        config.google_credentials_info(source="s3://b/k.json")
    key = tmp_path / "key.json"
    key.write_text(json.dumps({"no": "type"}))
    with pytest.raises(config.ConfigError, match="doesn't hold Google credentials"):
        config.google_credentials_info(source=str(key))
    key.write_text(json.dumps(GOOGLE_USER))
    monkeypatch.setenv(config.GOOGLE_FILE_ENV, str(key))
    assert config.google_credentials_info()["client_id"] == "cid"


# ---------------------------------------------------------------------------
# helpers/waphl_config.py
# ---------------------------------------------------------------------------
def _helper():
    sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "helpers"))
    import waphl_config
    return waphl_config


def test_helper_set_unset_put_secret_and_migrate(aws, tmp_path, capsys):
    ssm, sm = aws
    wc = _helper()
    s3 = boto3.client("s3")
    s3.create_bucket(Bucket="res", CreateBucketConfiguration={"LocationConstraint": "us-west-2"})
    s3.put_object(Bucket="res", Key=wc.OLD_GOOGLE_KEY, Body=json.dumps(GOOGLE_USER).encode())
    ssm.put_parameter(Name="/stk/config", Value="{}", Type="String")
    ssm.put_parameter(Name="/stk/stack", Value=json.dumps({"res_bucket": "res"}), Type="String")
    for name in ("stk/google-credentials", "stk/basespace", "stk/seqera"):
        sm.create_secret(Name=name, SecretString="{}")
    run = lambda *a: wc.main(["--stack", "stk", *a])  # noqa: E731

    assert run("set", "terra.workspaces=a,b", "bs2res.lookback_days=10") == 0
    doc = json.loads(ssm.get_parameter(Name="/stk/config")["Parameter"]["Value"])
    assert doc == {"terra": {"workspaces": "a,b"}, "bs2res": {"lookback_days": 10}}
    with pytest.raises(config.ConfigError):
        run("set", "terra.workspace=typo")
    assert run("unset", "bs2res.lookback_days") == 0
    assert "bs2res" not in json.loads(ssm.get_parameter(Name="/stk/config")["Parameter"]["Value"])

    bs = tmp_path / "bs.json"
    bs.write_text(json.dumps(BASESPACE))
    assert run("put-secret", "basespace", str(bs)) == 0
    bs.write_text(json.dumps({"environments": [{"name": "x"}]}))
    with pytest.raises(config.ConfigError):
        run("put-secret", "basespace", str(bs))

    assert run("migrate", "--terra-project", "proj") == 0                # dry run writes nothing
    assert json.loads(sm.get_secret_value(SecretId="stk/google-credentials")["SecretString"]) == {}
    assert run("migrate", "--terra-project", "proj", "--apply", "--delete-s3-credentials") == 0
    assert json.loads(sm.get_secret_value(SecretId="stk/google-credentials")["SecretString"]) == GOOGLE_USER
    assert "Contents" not in s3.list_objects_v2(Bucket="res", Prefix="assets/")
    doc = json.loads(ssm.get_parameter(Name="/stk/config")["Parameter"]["Value"])
    assert doc["terra"] == {"workspaces": "a,b", "project": "proj"}

    tok = tmp_path / "seqera.json"
    tok.write_text(json.dumps({"access_token": "SEQTOKEN"}))
    assert run("put-secret", "seqera", str(tok)) == 0
    tok.write_text(json.dumps({"token": "x"}))
    with pytest.raises(config.ConfigError, match="access_token"):
        run("put-secret", "seqera", str(tok))

    capsys.readouterr()
    run("status")
    out = capsys.readouterr().out
    assert "set (authorized_user)" in out and "1 environment(s): main" in out
    assert "set (access token)" in out
    assert "rtok" not in out and "TOKEN" not in out                      # secret values never printed


# ---------------------------------------------------------------------------
# CloudFormation
# ---------------------------------------------------------------------------
def test_stack_creates_retained_empty_secrets_and_drops_old_parameters():
    text = open(os.path.join(os.path.dirname(__file__), "..", "stacks", "cloudformation.yml")).read()
    for gone in ("GoogleCloudCredentials", "TerraWorkspaces", "TerraProject", "BaseSpaceSecretArn",
                 "GOOGLE_CLOUD_CREDENTIALS", "TERRA_WORKSPACES", "LOOKBACK_DAYS"):
        assert gone not in text, gone
    for res in ("GoogleCredentialsSecret:", "BaseSpaceSecret:", "SeqeraSecret:", "ConfigParameter:"):
        block = text.split(f"  {res}", 1)[1].split("\n\n", 1)[0]
        assert "DeletionPolicy: Retain" in block and "UpdateReplacePolicy: Retain" in block, res
        assert ('SecretString: "{}"' in block) or ('Value: "{}"' in block), res


def test_terra_gather_uses_settings_and_passes_no_credentials(monkeypatch):
    from prod2res_terra.gather import lambda_function as lf
    calls = []

    class FakeBatch:
        def submit_job(self, **kw):
            calls.append(kw)

    monkeypatch.setattr(lf, "BATCH", FakeBatch())
    with config.override_env(DEST_BUCKET="res", JOB_QUEUE="q", JOB_DEFINITION="jd"):
        assert lf.submit_batch_job("proj", "ws", "sub-1", "wf", "Run_A", "100")
    env = {e["name"]: e["value"] for e in calls[0]["containerOverrides"]["environment"]}
    assert env["DEST_BUCKET"] == "res" and env["TERRA_PROJECT"] == "proj"
    assert not any("CREDENTIAL" in k for k in env)                       # jobs read the secret themselves

    # Not set up yet (no workspaces): returns quietly before touching credentials.
    monkeypatch.setenv(config.GOOGLE_SECRET_ENV, "arn:aws:secretsmanager:us-west-2:1:secret:missing")
    monkeypatch.setattr(lf, "set_google_credentials", lambda: (_ for _ in ()).throw(AssertionError("called")))
    assert lf.handler(None, None) is None


def test_interim_gba_writes_to_configured_test_file(monkeypatch, tmp_path):
    from interim_gba import lambda_function as gba
    import pandas as pd
    written = {}
    monkeypatch.setattr(gba, "build_from_tables", lambda uri, wfs: (written.update(uri=uri, wfs=wfs), pd.DataFrame())[1])
    monkeypatch.setattr(gba, "write_text", lambda text, bucket, key: written.update(bucket=bucket, key=key))
    f = tmp_path / "c.json"
    f.write_text(json.dumps({"interim_gba": {"output_key": "tables/gba.test.csv"}}))
    monkeypatch.setenv(config.CONFIG_FILE_ENV, str(f))
    with config.override_env(RES_BUCKET="res"):
        gba.handler({}, None)
    assert written["bucket"] == "res" and written["key"] == "tables/gba.test.csv"
    assert written["uri"] == "s3://res/tables/results/" or written["uri"].startswith("s3://res/")


def test_seqera_token_sources(aws, monkeypatch):
    _, sm = aws
    arn = sm.create_secret(Name="stk/seqera", SecretString="{}")["ARN"]
    monkeypatch.setenv(config.SEQERA_SECRET_ENV, arn)
    with pytest.raises(config.ConfigError, match="is empty"):
        config.seqera_token()
    sm.put_secret_value(SecretId=arn, SecretString=json.dumps({"access_token": "abc"}))
    assert config.seqera_token(refresh=True) == "abc"
    monkeypatch.setenv(config.SEQERA_TOKEN_ENV, "local")
    assert config.seqera_token() == "local"
