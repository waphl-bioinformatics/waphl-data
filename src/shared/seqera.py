"""
Launch Nextflow pipelines on Seqera Platform (Seqera Cloud) from a manifest.

Each workflow that can be launched has a folder in the repo:

    configs/<workflow>/launch.json      how to launch it (required)
    configs/<workflow>/nextflow.config  default Nextflow config, added to the launch (optional)

`<workflow>` is the workflow_alt the results are filed under (phoenix, vaper, ...).
launch.json either names a Launchpad pipeline already set up in Seqera, whose
saved settings (repository, revision, compute environment, work dir, params,
config) are the starting point:

    {"launchpad": "phoenix"}

or gives the pipeline directly:

    {"pipeline": "https://github.com/CDCgov/phoenix", "revision": "v2.1.1",
     "compute_env_id": "abc123", "work_dir": "s3://my-work-bucket/work"}

Optional in both: "profiles" (list), "params" (dict of pipeline params),
"input_param" (default "input") and "outdir_param" (default "outdir"): the
pipeline parameters that receive the manifest and the run folder. Values
here override the Launchpad's; the manifest and output folder always win.

Results go where production runs always have:
    s3://<prod bucket>/workflow/<workflow>/runs/<run>/            (--outdir)
    s3://<prod bucket>/workflow/<workflow>/runs/<run>/manifest.csv (--input)
so prod2res picks them up as before.

The access token comes from the <stack>/seqera secret (or TOWER_ACCESS_TOKEN
locally); the API URL and workspace ID are settings (seqera.api_url,
seqera.workspace_id).
"""
from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, Dict, List, Optional

import requests

from shared import config

CONFIG_DIR = Path("configs")
RUN_NAME_RX = re.compile(r"^[a-z](?:[a-z0-9]|[-_](?=[a-z0-9])){0,79}$")

# Fields the launch request accepts; a Launchpad's saved launch has more
# (ids, dates, ...) that must not be sent back.
LAUNCH_REQUEST_FIELDS = {
    "computeEnvId", "pipeline", "revision", "workDir", "configProfiles", "configText", "towerConfig",
    "paramsText", "preRunScript", "postRunScript", "mainScript", "entryName", "schemaName", "pullLatest",
    "stubRun", "userSecrets", "workspaceSecrets", "labelIds", "headJobCpus", "headJobMemoryMb",
    "optimizationId", "optimizationTargets", "launchContainer", "commitId",
}


class SeqeraError(RuntimeError):
    pass


# ---------------------------------------------------------------------------
# Per-workflow launch configuration (repo)
# ---------------------------------------------------------------------------
def launchable_workflows(config_dir: Optional[Path] = None) -> List[str]:
    """Workflows with configs/<workflow>/launch.json (folders starting with "_" are examples)."""
    root = Path(config_dir or CONFIG_DIR)
    return sorted(p.parent.name for p in root.glob("*/launch.json") if not p.parent.name.startswith("_"))


def load_workflow_config(workflow: str, config_dir: Optional[Path] = None) -> Dict[str, Any]:
    d = Path(config_dir or CONFIG_DIR) / workflow
    try:
        cfg = json.loads((d / "launch.json").read_text())
    except FileNotFoundError:
        raise SeqeraError(f"No launch configuration for {workflow}: add {d}/launch.json")
    except ValueError as e:
        raise SeqeraError(f"{d}/launch.json is not valid JSON: {e}")
    if not isinstance(cfg, dict):
        raise SeqeraError(f"{d}/launch.json must be a JSON object")
    if not cfg.get("launchpad") and not (cfg.get("pipeline") and cfg.get("compute_env_id")):
        raise SeqeraError(f"{d}/launch.json needs \"launchpad\", or \"pipeline\" and \"compute_env_id\"")
    nf = d / "nextflow.config"
    cfg["_config_text"] = nf.read_text() if nf.exists() else ""
    cfg.setdefault("input_param", "input")
    cfg.setdefault("outdir_param", "outdir")
    return cfg


# ---------------------------------------------------------------------------
# Production paths
# ---------------------------------------------------------------------------
def run_prefix(workflow: str, run: str) -> str:
    return f"workflow/{workflow}/runs/{run}"


def run_paths(prod_bucket: str, workflow: str, run: str) -> Dict[str, str]:
    prefix = run_prefix(workflow, run)
    return {"outdir": f"s3://{prod_bucket}/{prefix}", "manifest": f"s3://{prod_bucket}/{prefix}/manifest.csv",
            "prefix": prefix + "/"}


def check_run_name(run: str) -> None:
    if not RUN_NAME_RX.match(run or ""):
        raise SeqeraError("Run names must start with a lowercase letter and use only lowercase letters, digits, "
                          "'-' and '_' (at most 80 characters), e.g. phoenix_20261221-1500")


# ---------------------------------------------------------------------------
# Launch request
# ---------------------------------------------------------------------------
def _parse_params(text: Optional[str]) -> Optional[Dict[str, Any]]:
    """The Launchpad's parameters as a dict when they're JSON ({} when empty),
    or None when they're YAML (merged as text by _merge_params)."""
    if not text or not str(text).strip():
        return {}
    try:
        value = json.loads(text)
    except ValueError:
        if str(text).lstrip().startswith(("{", "[")):
            raise SeqeraError("The Launchpad's parameters look like JSON but don't parse; fix them in Seqera")
        return None
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise SeqeraError("The Launchpad's parameters aren't a JSON/YAML object")
    return value


def _top_level_key(line: str) -> Optional[str]:
    """The key of a top-level YAML mapping line ("key: ..." at column 0), else None."""
    m = re.match(r"""^(?:"([^"]+)"|'([^']+)'|([^\s#'"\-?:][^:#]*?))\s*:(?:\s|$)""", line)
    if not m:
        return None
    return next(g for g in m.groups() if g is not None).strip()


def _merge_yaml_params(text: str, overrides: Dict[str, Any]) -> str:
    """Set top-level keys in YAML parameters without a YAML library.

    Each overridden key's block (its line, plus the indented or "- " lines
    under it) is removed, and the key is appended with its value as JSON, which
    is valid YAML. Everything else -- comments, nesting, anchors -- is kept as
    written."""
    out, skipping = [], False
    for line in str(text).splitlines():
        key = _top_level_key(line)
        if key is not None:
            skipping = key in overrides
        elif skipping and line.strip() and not (line[0].isspace() or line.startswith("- ") or line.strip() == "-"):
            skipping = False                              # a new top-level item that isn't a mapping key
        if not skipping:
            out.append(line)
    while out and not out[-1].strip():
        out.pop()
    out += [f"{json.dumps(k)}: {json.dumps(v)}" for k, v in overrides.items()]
    return "\n".join(out) + "\n"


def _merge_params(text: Optional[str], overrides: Dict[str, Any]) -> str:
    params = _parse_params(text)
    if params is None:
        return _merge_yaml_params(text, overrides)
    params.update(overrides)
    return json.dumps(params, indent=2)


def build_launch(cfg: Dict[str, Any], base: Optional[Dict[str, Any]], *, manifest: str, outdir: str,
                 run_name: str) -> Dict[str, Any]:
    """The `launch` object for POST /workflow/launch.

    `base` is the Launchpad's saved launch (or None for a direct pipeline).
    Order: Launchpad < launch.json < the manifest and output folder.
    """
    base = dict(base or {})
    launch = {k: v for k, v in base.items() if k in LAUNCH_REQUEST_FIELDS and v not in (None, "")}
    if not launch.get("computeEnvId"):
        ce = base.get("computeEnv") or {}
        if isinstance(ce, dict) and ce.get("id"):
            launch["computeEnvId"] = ce["id"]

    for key, field in (("pipeline", "pipeline"), ("revision", "revision"), ("compute_env_id", "computeEnvId"),
                       ("work_dir", "workDir"), ("profiles", "configProfiles"), ("pre_run_script", "preRunScript")):
        if cfg.get(key) not in (None, "", []):
            launch[field] = cfg[key]

    overrides = dict(cfg.get("params") or {})
    overrides[cfg.get("input_param", "input")] = manifest
    overrides[cfg.get("outdir_param", "outdir")] = outdir
    launch["paramsText"] = _merge_params(launch.get("paramsText"), overrides)

    config_parts = [launch.get("configText") or "", cfg.get("_config_text") or ""]
    text = "\n\n".join(p.strip() for p in config_parts if p and p.strip())
    if text:
        launch["configText"] = text + "\n"

    launch["runName"] = run_name
    missing = [f for f in ("computeEnvId", "pipeline") if not launch.get(f)]
    if missing:
        raise SeqeraError(f"Launch is missing {missing}: set them in the Launchpad or in launch.json")
    return launch


# ---------------------------------------------------------------------------
# API client
# ---------------------------------------------------------------------------
class Seqera:
    def __init__(self, token: str, api_url: str, workspace_id: str, session: Optional[requests.Session] = None,
                 timeout: int = 60):
        if not workspace_id:
            raise SeqeraError("Seqera workspace ID is not set (setting seqera.workspace_id)")
        self.api = api_url.rstrip("/")
        self.workspace_id = str(workspace_id)
        self.http = session or requests.Session()
        self.headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
        self.timeout = timeout

    @classmethod
    def from_config(cls, session=None) -> "Seqera":
        s = config.settings().seqera
        return cls(config.seqera_token(), s.api_url, s.workspace_id, session=session)

    def _call(self, method: str, path: str, params=None, body=None) -> Dict[str, Any]:
        p = dict(params or {}, workspaceId=self.workspace_id)
        try:
            r = self.http.request(method, f"{self.api}/{path.lstrip('/')}", params=p, json=body,
                                  headers=self.headers, timeout=self.timeout)
        except requests.RequestException as e:
            raise SeqeraError(f"Couldn't reach Seqera ({self.api}): {e}")
        if r.status_code >= 400:
            try:
                msg = r.json().get("message") or r.text
            except ValueError:
                msg = r.text
            hint = " (check the access token)" if r.status_code in (401, 403) else ""
            raise SeqeraError(f"Seqera {method} /{path.lstrip('/')} -> {r.status_code}: {str(msg)[:300]}{hint}")
        try:
            return r.json() if r.content else {}
        except ValueError:
            return {}

    def find_pipeline(self, name: str) -> Dict[str, Any]:
        """The Launchpad pipeline with this name (case-insensitive exact match)."""
        found = self._call("GET", "pipelines", {"search": name, "max": 100}).get("pipelines") or []
        exact = [p for p in found if str(p.get("name", "")).lower() == name.lower()]
        if len(exact) == 1:
            return exact[0]
        names = sorted(str(p.get("name")) for p in found)
        if not exact:
            raise SeqeraError(f"No Launchpad pipeline named {name!r} in workspace {self.workspace_id}"
                              + (f"; similar: {names[:10]}" if names else ""))
        raise SeqeraError(f"More than one Launchpad pipeline is named {name!r}")

    def pipeline_launch(self, pipeline_id) -> Dict[str, Any]:
        return self._call("GET", f"pipelines/{pipeline_id}/launch").get("launch") or {}

    def launch(self, launch: Dict[str, Any]) -> str:
        wid = self._call("POST", "workflow/launch", body={"launch": launch}).get("workflowId")
        if not wid:
            raise SeqeraError("Seqera accepted the launch but returned no workflow ID")
        return str(wid)

    def prepare(self, cfg: Dict[str, Any], *, manifest: str, outdir: str, run_name: str) -> Dict[str, Any]:
        base = None
        if cfg.get("launchpad"):
            pipe = self.find_pipeline(cfg["launchpad"])
            base = self.pipeline_launch(pipe.get("pipelineId") or pipe.get("id"))
        return build_launch(cfg, base, manifest=manifest, outdir=outdir, run_name=run_name)
