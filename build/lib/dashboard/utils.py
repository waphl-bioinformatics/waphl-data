import json
import os

import streamlit as st
from importlib.metadata import version, PackageNotFoundError

from shared import config

def app_version() -> str:
    # Tries distribution names in order; adjust to match your pyproject name.
    for dist in ("waphl-data", "dashboard"):
        try:
            return version(dist)
        except PackageNotFoundError:
            continue
    return "unknown"

@st.cache_data(ttl=300, show_spinner=False)
def stack_defaults() -> dict:
    """Defaults from the stack: wiring it publishes (/<stack>/stack) and settings.

    Needs WAPHL_STACK (the stack name) in the dashboard's environment. Keys:
    prod_bucket, res_bucket, p2r_queue_url, p2rt_job_queue, p2rt_job_definition,
    google_secret, terra_project, terra_workspaces.
    """
    out = {}
    try:
        out.update(config.stack_outputs())
    except Exception:
        pass
    try:
        terra = config.settings().terra
        out.setdefault("terra_project", terra.project)
        out.setdefault("terra_workspaces", ",".join(terra.workspaces))
    except Exception as e:
        out["config_error"] = str(e)
    return out


def default(key: str, env_var: str = None) -> str:
    """A stack default, else the old environment variable, else ""."""
    return stack_defaults().get(key) or (os.environ.get(env_var, "") if env_var else "") or ""


def env(var, default=None):
    out = os.environ.get(var, default)
    if out is None:
        st.error(f"Required environmental variable not set: {var}")
    return out


def connect_user():
    """Username of the person signed in to Posit Connect, or None.

    Connect passes the viewer to Python apps in the
    "RStudio-Connect-Credentials" header as JSON ({"user": ..., "groups": [...]}).
    Elsewhere (local runs, Docker) the header is absent.
    """
    try:
        headers = st.context.headers
    except Exception:
        return None
    raw = headers.get("Rstudio-Connect-Credentials") or headers.get("RStudio-Connect-Credentials")
    if not raw:
        return None
    try:
        return (json.loads(raw) or {}).get("user") or None
    except (ValueError, TypeError):
        return None
