import streamlit as st

import shared.ui
from dashboard.samplesheet import ui

st.title("Run Queue")
shared.ui.module_overview(
    "Raw reads synced from BaseSpace by <b>bs2res</b> (lanes merged per biosample). New samples join the "
    "<b>queue</b> automatically. Select samples to <b>launch a workflow on Seqera</b>: the manifest is written to "
    "the production run folder and results land there as usual. Launched samples leave the queue; put samples or "
    "whole runs back to run them again."
)
ui.main()
