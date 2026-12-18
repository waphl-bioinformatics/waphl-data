import streamlit as st
from dashboard.inspect import ui
import shared.ui

# === Page ===
st.title("Inspect Results")

shared.ui.module_overview(
    "Review production results for release to internal partners: load a workflow's queue, "
    "accept or reject each result (on screen or in Excel), then submit."
)

# === Getting Started ====
ui.getting_started()

# === Sidebar ===
with st.sidebar:
    if st.button("End Session", width="stretch"):
        ui.reset_state(preserve_keys=["user", "prod_bucket", "res_bucket"])

# === Queue File Selection (optional, advanced) ====
ui.queue_selector()

# === Result Review ====
ui.review_section()

# === Submission (confirmation dialog) ===
ui.submission()
