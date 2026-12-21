import streamlit as st

import shared.ui
from dashboard.samplesheet import ui

st.title("Build Samplesheet")
shared.ui.module_overview(
    "Raw reads synced from BaseSpace by <b>bs2res</b> (lanes merged per biosample). Pick a workflow to see which "
    "samples are <b>ready to run</b>, rerun samples that were already analyzed, or exclude samples for a while or "
    "until lifted. Creating a samplesheet records the samples as launched; the reads stay where they are and "
    "aren't copied again when results come back."
)
ui.main()
