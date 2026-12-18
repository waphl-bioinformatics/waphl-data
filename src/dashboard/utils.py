import json
import os

import streamlit as st
from importlib.metadata import version, PackageNotFoundError

def app_version() -> str:
    # Tries distribution names in order; adjust to match your pyproject name.
    for dist in ("waphl-data", "dashboard"):
        try:
            return version(dist)
        except PackageNotFoundError:
            continue
    return "unknown"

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
