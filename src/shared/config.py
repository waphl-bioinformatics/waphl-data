"""
Settings, secrets and stack wiring for every waphl-data module.

Three kinds of values, three places:

    settings  Things people tune: Terra project/workspaces, BaseSpace lookback,
              GBA workflows, ... One JSON document in SSM Parameter Store
              (/<stack>/config), created by the stack as "{}" and edited with
              `aws ssm put-parameter`. Anything left out uses the default below.
              Read with `settings()`.
    secrets   Credentials. One Secrets Manager secret each (Google, BaseSpace),
              created empty by the stack. Read with `google_credentials_info()`,
              `use_google_credentials()`, `basespace_environments()`.
    wiring    Names of resources the stack creates (buckets, queues, job
              definitions, topics). Set as environment variables by
              CloudFormation, and also published as /<stack>/stack for the
              dashboard and helpers. Read with `env()`, which honours
              `override_env()` so the dashboard can call a handler for one user
              without changing the process environment for everyone.

Values are cached for WAPHL_CONFIG_CACHE_SECONDS (default 900) so a warm
Lambda picks up an edited setting or a rotated credential without a redeploy.

Local runs and tests:
    WAPHL_CONFIG_FILE       JSON file used instead of the SSM parameter
    GOOGLE_CREDENTIALS_FILE credentials JSON file used instead of the secret
    BASESPACE_ENVIRONMENTS  BaseSpace environments JSON used instead of the secret
    TERRA_PROJECT, ...      the old variable names still override single settings
"""
from __future__ import annotations

import atexit
import contextlib
import contextvars
import dataclasses
import hashlib
import json
import os
import shutil
import sys
import tempfile
import threading
import time
import typing
from dataclasses import dataclass, field
from typing import Any, Dict, Iterator, List, Optional

# ----- Environment variable names -----
STACK_ENV = "WAPHL_STACK"                       # stack name: derives the parameter names
CONFIG_PARAMETER_ENV = "WAPHL_CONFIG_PARAMETER"
STACK_PARAMETER_ENV = "WAPHL_STACK_PARAMETER"
CONFIG_FILE_ENV = "WAPHL_CONFIG_FILE"
GOOGLE_SECRET_ENV = "GOOGLE_CREDENTIALS_SECRET"
GOOGLE_FILE_ENV = "GOOGLE_CREDENTIALS_FILE"
BASESPACE_SECRET_ENV = "BASESPACE_SECRET_ARN"
BASESPACE_LOCAL_ENV = "BASESPACE_ENVIRONMENTS"
SEQERA_SECRET_ENV = "SEQERA_SECRET_ARN"
SEQERA_TOKEN_ENV = "TOWER_ACCESS_TOKEN"            # Seqera's own name for the token (local runs)
CACHE_SECONDS_ENV = "WAPHL_CONFIG_CACHE_SECONDS"

GOOGLE_CREDENTIAL_TYPES = {"service_account", "authorized_user", "external_account", "impersonated_service_account"}


class ConfigError(RuntimeError):
    """A setting, secret or wiring value is missing or invalid."""


# Per-thread wiring/setting overrides (see override_env).
_OVERRIDES: "contextvars.ContextVar[Dict[str, str]]" = contextvars.ContextVar("waphl_env_overrides", default={})


# ---------------------------------------------------------------------------
# Settings (SSM parameter)
# ---------------------------------------------------------------------------
@dataclass
class TerraSettings:
    project: str = ""
    workspaces: List[str] = field(default_factory=list)
    max_new_runs: int = 3
    exclude_workflow_patterns: List[str] = field(default_factory=lambda: ["basespace"])


@dataclass
class BaseSpaceSettings:
    lookback_days: int = 30
    max_new_runs: int = 3
    run_statuses: List[str] = field(default_factory=lambda: ["Complete"])
    dataset_types: str = "common.fastq"     # BaseSpace FASTQ dataset type (comma-separate several)
    reads: List[str] = field(default_factory=lambda: ["R1", "R2"])
    max_workers: int = 4
    count_reads: bool = True
    part_size_mb: int = 64


@dataclass
class GbaSettings:
    workflows: List[str] = field(default_factory=lambda: ["phoenix", "theiaprok"])
    output_key: str = "tables/gba.csv"


@dataclass
class SeqeraSettings:
    api_url: str = "https://api.cloud.seqera.io"
    workspace_id: str = ""


@dataclass
class Settings:
    terra: TerraSettings = field(default_factory=TerraSettings)
    bs2res: BaseSpaceSettings = field(default_factory=BaseSpaceSettings)
    interim_gba: GbaSettings = field(default_factory=GbaSettings)
    seqera: SeqeraSettings = field(default_factory=SeqeraSettings)

    def to_dict(self) -> Dict[str, Any]:
        return dataclasses.asdict(self)


# Old environment variable names still override one setting each (local runs,
# tests, and stacks that haven't moved yet).
ENV_OVERRIDES = {
    "TERRA_PROJECT": ("terra", "project"),
    "TERRA_WORKSPACES": ("terra", "workspaces"),
    "LOOKBACK_DAYS": ("bs2res", "lookback_days"),
    "BASESPACE_RUN_STATUSES": ("bs2res", "run_statuses"),
    "BASESPACE_DATASET_TYPES": ("bs2res", "dataset_types"),
    "BS_READS": ("bs2res", "reads"),
    "MAX_WORKERS": ("bs2res", "max_workers"),
    "COUNT_READS": ("bs2res", "count_reads"),
    "PART_SIZE_MB": ("bs2res", "part_size_mb"),
    "WORKFLOW_ALT_VALUE": ("interim_gba", "workflows"),
    "OUTPUT_KEY": ("interim_gba", "output_key"),
}


def _coerce(value: Any, typ, where: str) -> Any:
    origin = typing.get_origin(typ)
    try:
        if origin in (list, List):
            if isinstance(value, str):
                value = [v for v in (x.strip() for x in value.split(",")) if v]
            if not isinstance(value, (list, tuple)):
                raise TypeError
            return [str(v).strip() for v in value if str(v).strip()]
        if typ is bool:
            if isinstance(value, bool):
                return value
            s = str(value).strip().lower()
            if s in ("1", "true", "yes", "y", "on"):
                return True
            if s in ("0", "false", "no", "n", "off"):
                return False
            raise TypeError
        if typ is int:
            if isinstance(value, bool):
                raise TypeError
            return int(str(value).strip())
        if typ is str:
            if isinstance(value, (dict, list)):
                raise TypeError
            return "" if value is None else str(value)
    except (TypeError, ValueError):
        pass
    else:
        return value
    raise ConfigError(f"Setting {where} should be {getattr(typ, '__name__', str(typ))}, got {value!r}")


def build_settings(raw: Optional[Dict[str, Any]] = None, environ: Optional[Dict[str, str]] = None) -> Settings:
    """Defaults <- `raw` (the config document) <- old environment variable names.

    Unknown sections or keys are an error (a typo would otherwise be ignored).
    """
    raw = raw or {}
    if not isinstance(raw, dict):
        raise ConfigError("The config document must be a JSON object")
    if environ is None:
        environ = {**os.environ, **_OVERRIDES.get()}
    hints = typing.get_type_hints(Settings)
    out = Settings()
    for section, values in raw.items():
        if section not in hints:
            raise ConfigError(f"Unknown config section {section!r}; known: {sorted(hints)}")
        if not isinstance(values, dict):
            raise ConfigError(f"Config section {section!r} must be a JSON object")
        obj = getattr(out, section)
        fh = typing.get_type_hints(type(obj))
        for key, value in values.items():
            if key not in fh:
                raise ConfigError(f"Unknown setting {section}.{key}; known: {sorted(fh)}")
            setattr(obj, key, _coerce(value, fh[key], f"{section}.{key}"))
    for var, (section, key) in ENV_OVERRIDES.items():
        if environ.get(var) not in (None, ""):
            obj = getattr(out, section)
            setattr(obj, key, _coerce(environ[var], typing.get_type_hints(type(obj))[key], f"{section}.{key} ({var})"))
    return out


# ---------------------------------------------------------------------------
# Caching AWS reads
# ---------------------------------------------------------------------------
_LOCK = threading.Lock()
_CACHE: Dict[str, Any] = {}


def _cache_seconds() -> float:
    try:
        return float(os.environ.get(CACHE_SECONDS_ENV, "900"))
    except ValueError:
        return 900.0


def _cached(key: str, loader, refresh: bool = False):
    now = time.monotonic()
    with _LOCK:
        hit = _CACHE.get(key)
        if hit and not refresh and now - hit[0] < _cache_seconds():
            return hit[1]
    value = loader()
    with _LOCK:
        _CACHE[key] = (now, value)
    return value


def clear_cache() -> None:
    with _LOCK:
        _CACHE.clear()


def _client(service: str):
    import boto3
    return boto3.session.Session().client(service)


def stack_name() -> str:
    return env(STACK_ENV) or ""


def config_parameter_name() -> Optional[str]:
    name = env(CONFIG_PARAMETER_ENV)
    if name:
        return name
    return f"/{stack_name()}/config" if stack_name() else None


def stack_parameter_name() -> Optional[str]:
    name = env(STACK_PARAMETER_ENV)
    if name:
        return name
    return f"/{stack_name()}/stack" if stack_name() else None


def read_parameter_json(name: str, refresh: bool = False) -> Dict[str, Any]:
    def load():
        try:
            value = _client("ssm").get_parameter(Name=name)["Parameter"]["Value"]
        except Exception as e:
            raise ConfigError(f"Couldn't read SSM parameter {name}: {e}") from e
        try:
            return json.loads(value or "{}")
        except ValueError as e:
            raise ConfigError(f"SSM parameter {name} is not valid JSON: {e}") from e
    return _cached(f"ssm:{name}", load, refresh)


def raw_config(refresh: bool = False) -> Dict[str, Any]:
    path = env(CONFIG_FILE_ENV)
    if path:
        try:
            with open(path) as fh:
                return json.load(fh)
        except (OSError, ValueError) as e:
            raise ConfigError(f"Couldn't read {CONFIG_FILE_ENV}={path}: {e}") from e
    name = config_parameter_name()
    return read_parameter_json(name, refresh) if name else {}


def settings(refresh: bool = False) -> Settings:
    return build_settings(raw_config(refresh))


def stack_outputs(refresh: bool = False) -> Dict[str, Any]:
    """Wiring the stack publishes for the dashboard and helpers ({} if unknown)."""
    name = stack_parameter_name()
    if not name:
        return {}
    try:
        return read_parameter_json(name, refresh)
    except ConfigError:
        return {}


# ---------------------------------------------------------------------------
# Wiring (environment, with per-call overrides)
# ---------------------------------------------------------------------------
def env(name: str, default: Optional[str] = None, required: bool = False) -> Optional[str]:
    """A wiring value: the current override, else the environment, else default."""
    value = _OVERRIDES.get().get(name)
    if value in (None, ""):
        value = os.environ.get(name)
    if value in (None, ""):
        value = default
    if required and value in (None, ""):
        raise ConfigError(f"{name} is not set")
    return value


@contextlib.contextmanager
def override_env(**values: Optional[str]) -> Iterator[None]:
    """Set wiring values for code run inside the block, in this thread only.

    The dashboard runs every user's session in one process, so it must never
    change os.environ to call a handler.
    """
    current = dict(_OVERRIDES.get())
    current.update({k: str(v) for k, v in values.items() if v not in (None, "")})
    token = _OVERRIDES.set(current)
    try:
        yield
    finally:
        _OVERRIDES.reset(token)


# ---------------------------------------------------------------------------
# Secrets
# ---------------------------------------------------------------------------
def get_secret(secret_id: str, refresh: bool = False) -> Any:
    """A secret's value, parsed as JSON when it is JSON."""
    def load():
        try:
            value = _client("secretsmanager").get_secret_value(SecretId=secret_id)["SecretString"]
        except Exception as e:
            raise ConfigError(f"Couldn't read secret {secret_id}: {e}") from e
        try:
            return json.loads(value)
        except ValueError:
            return value
    return _cached(f"secret:{secret_id}", load, refresh)


def _is_empty(value: Any) -> bool:
    return value in (None, "", {}, [])


def _secret_id(env_name: str, stack_key: str) -> Optional[str]:
    """Secret named by its environment variable, else by the stack's published wiring."""
    return env(env_name) or stack_outputs().get(stack_key) or None


def basespace_environments(refresh: bool = False) -> Any:
    raw = os.environ.get(BASESPACE_LOCAL_ENV)
    if raw:
        return json.loads(raw)
    secret_id = _secret_id(BASESPACE_SECRET_ENV, "basespace_secret")
    if not secret_id:
        raise ConfigError(f"Set {BASESPACE_SECRET_ENV} (or {BASESPACE_LOCAL_ENV} for local runs)")
    value = get_secret(secret_id, refresh)
    if _is_empty(value):
        raise ConfigError(f"Secret {secret_id} is empty: put the BaseSpace environments JSON in it (see README)")
    return value


def seqera_token(refresh: bool = False) -> str:
    """The Seqera Platform access token: TOWER_ACCESS_TOKEN locally, else the secret."""
    token = os.environ.get(SEQERA_TOKEN_ENV)
    if token:
        return token
    secret_id = _secret_id(SEQERA_SECRET_ENV, "seqera_secret")
    if not secret_id:
        raise ConfigError(f"Set {SEQERA_SECRET_ENV} (or {SEQERA_TOKEN_ENV} for local runs)")
    value = get_secret(secret_id, refresh)
    token = value.get("access_token") if isinstance(value, dict) else value
    if _is_empty(token):
        raise ConfigError(f"Secret {secret_id} is empty: put {{\"access_token\": \"...\"}} in it (see README)")
    return str(token)


def check_google_credentials(info: Any, source: str) -> Dict[str, Any]:
    if _is_empty(info):
        raise ConfigError(f"{source} is empty: put the Google credentials JSON in it (see README)")
    if not isinstance(info, dict) or info.get("type") not in GOOGLE_CREDENTIAL_TYPES:
        raise ConfigError(f"{source} doesn't hold Google credentials JSON (missing or unknown \"type\")")
    return info


def google_credentials_info(refresh: bool = False, source: Optional[str] = None) -> Optional[Dict[str, Any]]:
    """The Google credentials JSON, or None to use application default credentials.

    `source` (helpers' --google-credentials) is a local JSON file or a secret
    name/ARN. Otherwise: GOOGLE_CREDENTIALS_FILE (local), then the secret named
    by GOOGLE_CREDENTIALS_SECRET (or published by the stack). With none of
    these, None: google.auth.default() finds credentials itself
    (GOOGLE_APPLICATION_CREDENTIALS, `gcloud auth application-default login`).
    """
    if source:
        if source.startswith("s3://"):
            raise ConfigError("Google credentials are no longer read from S3: use the stack's credentials "
                              "secret (default) or a local key file")
        if os.path.isfile(source):
            with open(source) as fh:
                return check_google_credentials(json.load(fh), source)
        return check_google_credentials(get_secret(source, refresh), f"secret {source}")
    path = os.environ.get(GOOGLE_FILE_ENV)
    if path:
        with open(path) as fh:
            return check_google_credentials(json.load(fh), path)
    secret_id = _secret_id(GOOGLE_SECRET_ENV, "google_secret")
    if not secret_id:
        return None
    return check_google_credentials(get_secret(secret_id, refresh), f"secret {secret_id}")


def google_credentials(scopes: Optional[List[str]] = None):
    """In-memory google.auth credentials (no file), or None for the defaults."""
    info = google_credentials_info()
    if info is None:
        return None
    import google.auth
    creds, _project = google.auth.load_credentials_from_dict(info, scopes=scopes)
    return creds


_GCRED = {"dir": None, "path": None, "digest": None}
_GCRED_LOCK = threading.Lock()


def _remove_credentials_dir() -> None:
    d = _GCRED.get("dir")
    if d:
        shutil.rmtree(d, ignore_errors=True)
        _GCRED.update(dir=None, path=None, digest=None)


def use_google_credentials(refresh: bool = False, source: Optional[str] = None) -> Optional[str]:
    """Make the Google credentials available to libraries that only read a file.

    The Terra API library (FISS) calls google.auth.default(), which reads
    GOOGLE_APPLICATION_CREDENTIALS. The credentials JSON is written to a file
    only this process's user can read, in a private temporary directory that
    is removed when the process exits. When the secret changes (rotation) the
    file is rewritten and FISS's cached session is dropped so it reconnects.
    Returns the file path, or None when application default credentials are used.
    """
    info = google_credentials_info(refresh, source)
    if info is None:
        return None
    text = json.dumps(info, sort_keys=True)
    digest = hashlib.sha256(text.encode()).hexdigest()
    with _GCRED_LOCK:
        if _GCRED["path"] and _GCRED["digest"] == digest and os.path.exists(_GCRED["path"]):
            os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = _GCRED["path"]
            return _GCRED["path"]
        if not _GCRED["dir"] or not os.path.isdir(_GCRED["dir"]):
            _GCRED["dir"] = tempfile.mkdtemp(prefix="waphl-gcred-")   # mode 0700
            atexit.register(_remove_credentials_dir)
        path = os.path.join(_GCRED["dir"], "google_credentials.json")
        tmp = path + ".tmp"
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w") as fh:
            fh.write(text)
        os.replace(tmp, path)
        changed = _GCRED["digest"] not in (None, digest)
        _GCRED.update(path=path, digest=digest)
        os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = path
    if changed:
        fapi = sys.modules.get("firecloud.api")
        if fapi is not None and hasattr(fapi, "__SESSION"):
            setattr(fapi, "__SESSION", None)
    return path
