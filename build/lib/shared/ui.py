import streamlit as st

def module_overview(text):
    css = """
    .module-overview-wrapper {
        border-radius: 6px;
        overflow: hidden;
        margin-bottom: 1.5rem;
    }
    .module-overview-header {
        background-color: rgba(150, 140, 160, 0.18);
        padding: 0.45rem 1.25rem;
        font-size: 0.75rem;
        font-weight: 600;
        letter-spacing: 0.07em;
        text-transform: uppercase;
        opacity: 0.9;
    }
    .module-overview-body {
        background-color: rgba(150, 140, 160, 0.07);
        padding: 0.9rem 1.25rem;
        font-size: 0.95rem;
        line-height: 1.6;
        opacity: 0.85;
    }
    """
    st.html(f"""
        <style>{css}</style>
        <div class="module-overview-wrapper">
            <div class="module-overview-header">Module Overview</div>
            <div class="module-overview-body">{text}</div>
        </div>
    """)


def submodule_overview(text):
    css = """
    .submodule-overview-wrapper {
        border-radius: 6px;
        overflow: hidden;
        margin-bottom: 1.5rem;
    }
    .submodule-overview-header {
        background-color: rgba(120, 100, 140, 0.28);
        padding: 0.45rem 1.25rem;
        font-size: 0.75rem;
        font-weight: 600;
        letter-spacing: 0.07em;
        text-transform: uppercase;
        opacity: 0.9;
    }
    .submodule-overview-body {
        background-color: rgba(120, 100, 140, 0.13);
        padding: 0.9rem 1.25rem;
        font-size: 0.95rem;
        line-height: 1.6;
        opacity: 0.85;
    }
    """
    st.html(f"""
        <style>{css}</style>
        <div class="submodule-overview-wrapper">
            <div class="submodule-overview-header">Submodule Overview</div>
            <div class="submodule-overview-body">{text}</div>
        </div>
    """)

def push_message(msg: str, type: str = "error"):
    """Queue a message for the user without interrupting the page.

    Warnings collect into a "Notes" panel (render_warnings); errors also pop a
    toast immediately and open the notifications dialog at the end of the run
    (show_error_dialog). This used to call st.rerun(), which restarted the
    page -- and any table being built -- once per new message.
    """
    if msg in st.session_state.get("dismissed_messages", set()):
        return
    key = "warning_messages" if type == "warning" else "error_messages"
    queue = st.session_state.setdefault(key, [])
    if msg in queue:
        return
    queue.append(msg)
    if type != "warning":
        try:
            st.toast(msg if len(msg) < 200 else msg[:197] + "...", icon="❌")
        except Exception:
            pass


def clear_warnings():
    st.session_state["warning_messages"] = []


@st.dialog("Notifications", dismissible=False)
def _error_dialog():
    for msg in st.session_state.get("error_messages", []):
        st.error(msg)
    if st.button("Close", type="primary", width="stretch"):
        st.session_state.setdefault("dismissed_messages", set()).update(st.session_state.get("error_messages", []))
        st.session_state["error_messages"] = []
        st.rerun()


def show_error_dialog():
    """Open the blocking dialog if any errors are queued."""
    if st.session_state.get("error_messages"):
        _error_dialog()


def render_warnings(title: str = "Notes", expanded: bool = False):
    """Show queued warnings in one collapsible panel (non-blocking)."""
    st.session_state["_warnings_rendered"] = True
    msgs = st.session_state.get("warning_messages", [])
    if not msgs:
        return
    with st.expander(f"⚠️ {title} ({len(msgs)})", expanded=expanded):
        for m in msgs:
            st.warning(m)
        if st.button("Clear notes", key=f"clear_notes_{title}"):
            clear_warnings()
            st.rerun()
