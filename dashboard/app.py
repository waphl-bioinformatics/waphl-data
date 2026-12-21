import os

import streamlit as st

import shared.ui
from dashboard import utils

st.set_page_config(layout="wide", page_title="WAPHL Results", page_icon="🧬")

# === AWS Config ===
utils.env("AWS_ACCESS_KEY_ID")
utils.env("AWS_SECRET_ACCESS_KEY")
utils.env("AWS_DEFAULT_REGION")

# --- Persistent message queues -------------------------------------------
# Initialized once so queued messages survive reruns until dismissed.
st.session_state.setdefault("error_messages", [])
st.session_state.setdefault("warning_messages", [])
st.session_state.setdefault("dismissed_messages", set())
st.session_state["_warnings_rendered"] = False

# Errors left from the previous run open a blocking dialog; warnings are shown
# by the page (or at the bottom, below) without interrupting anything.
_dialog_open = bool(st.session_state["error_messages"])
shared.ui.show_error_dialog()

# === Username ===
# Not a usable name: blank, or Connect's service account (what USER holds when
# the app runs on Posit Connect without a signed-in viewer).
INVALID_USERS = {"", "rstudio-connect"}


def valid_user(name) -> bool:
    return bool(name) and str(name).strip().lower() not in INVALID_USERS


@st.dialog("Who's using the dashboard?", dismissible=False)
def ask_name():
    st.write("Enter your name. It's recorded as **inspected_by** on everything you submit.")
    name = st.text_input("Your name", key="name_prompt", placeholder="e.g. Jane Doe")
    if st.button("Continue", type="primary", width="stretch"):
        if valid_user(name):
            st.session_state["cfg_user"] = name.strip()
            st.rerun()
        else:
            st.error("Please enter your own name.")


connect_user = utils.connect_user()
if not valid_user(connect_user):
    connect_user = None
    env_user = os.environ.get("USER", "")
    st.session_state.setdefault("cfg_user", env_user if valid_user(env_user) else "")
    if not valid_user(st.session_state["cfg_user"]) and not _dialog_open:
        _dialog_open = True
        ask_name()

# === Sidebar Config ===
with st.sidebar:
    st.subheader("⚙️ Configuration")
    if connect_user:
        user = st.text_input("Username", value=connect_user, disabled=True,
                             help="Signed in through Posit Connect; recorded as inspected_by.")
    else:
        user = st.text_input("Username", key="cfg_user",
                             help="Recorded as inspected_by on everything you submit.")
        if not valid_user(user):
            user = ""

    env_prod, env_res = utils.default("prod_bucket", "PROD_BUCKET"), utils.default("res_bucket", "RES_BUCKET")
    with st.expander("Advanced settings", expanded=not (env_prod and env_res)):
        prod_bucket = st.text_input("Production Bucket", value=env_prod, key="cfg_prod")
        res_bucket = st.text_input("Results Bucket", value=env_res, key="cfg_res")

    if user and prod_bucket and res_bucket:
        st.session_state.user = user
        st.session_state.prod_bucket = prod_bucket
        st.session_state.res_bucket = res_bucket
        st.caption(f"Results: `{res_bucket}` · Production: `{prod_bucket}`")
    else:
        if not user:
            st.session_state.pop("user", None)   # never keep acting under a cleared name
        missing = [k for k, v in {"Username": user, "Production Bucket": prod_bucket,
                                  "Results Bucket": res_bucket}.items() if not v]
        st.warning(f"Missing: {', '.join(missing)}")
    st.caption(f"dashboard · v{utils.app_version()}")

# === App ===
if all(k in st.session_state for k in ("user", "prod_bucket", "res_bucket")):
    pg = st.navigation([
        st.Page("workflows/landing.py", title="Home", icon="🏠"),
        st.Page("workflows/inspect.py", title="Inspect Results", icon="📋"),
        st.Page("workflows/metrics.py", title="Results Metrics", icon="📊"),
        st.Page("workflows/samplesheet.py", title="Build Samplesheet", icon="🧾"),
        st.Page("workflows/transfer.py", title="Transfer Data", icon="🚚"),
        st.Page("workflows/editor.py", title="Table Editor", icon="✏️"),
    ])
    pg.run()
    if not st.session_state.get("_warnings_rendered"):
        shared.ui.render_warnings()
    if not _dialog_open:
        shared.ui.show_error_dialog()   # errors raised during this run
else:
    st.info("👈 Please complete configuration in the sidebar to get started.")
