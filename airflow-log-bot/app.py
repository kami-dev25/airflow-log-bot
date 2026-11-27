"""
app.py — Streamlit chat UI for the Airflow Log Bot.

Thin wrapper around bot.answer(). All logic stays in bot.py;
this file only handles display and DAG selection state.

Run with:
    .venv/bin/streamlit run app.py
"""

import streamlit as st
import airflow_client as ac
import bot

# ---------------------------------------------------------------------------
# Page config
# ---------------------------------------------------------------------------

st.set_page_config(
    page_title="Airflow Log Bot",
    page_icon="✈️",
    layout="wide",
)

# ---------------------------------------------------------------------------
# Session state defaults
# ---------------------------------------------------------------------------

if "messages" not in st.session_state:
    st.session_state.messages = [{"role": "assistant", "content": bot.HELP_TEXT}]
if "selected_dag" not in st.session_state:
    st.session_state.selected_dag = None
if "dag_list" not in st.session_state:
    st.session_state.dag_list = []
if "dag_list_page" not in st.session_state:
    st.session_state.dag_list_page = 0
if "dag_list_filter" not in st.session_state:
    st.session_state.dag_list_filter = ""

# ---------------------------------------------------------------------------
# DAG data loading
# ---------------------------------------------------------------------------

@st.cache_data(ttl=60)
def load_dags():
    """Load all DAGs from Airflow (cached 60 s)."""
    return ac.get_all_dags(force_refresh=True)


def _select_dag(dag_id: str):
    """Select a DAG and scroll the chat to notice it."""
    st.session_state.selected_dag = dag_id
    st.session_state.dag_list_page = 0


def _clear_dag():
    st.session_state.selected_dag = None


# ---------------------------------------------------------------------------
# Sidebar — DAG selection + example questions
# ---------------------------------------------------------------------------

with st.sidebar:
    # ── DAG focus ──────────────────────────────────────────────────────────
    st.header("DAG focus")

    # Currently selected DAG badge + quick-action questions
    if st.session_state.selected_dag:
        col1, col2 = st.columns([3, 1])
        with col1:
            st.markdown(f"**Selected:** `{st.session_state.selected_dag}`")
        with col2:
            if st.button("✕", key="clear_dag", help="Clear selection"):
                _clear_dag()
                st.rerun()

        # Quick-action buttons for the selected DAG
        d = st.session_state.selected_dag
        quick_questions = [
            f"What is the status of {d}?",
            f"Has {d} failed today?",
            f"When did {d} last fail?",
            f"How many times did {d} fail this week?",
            f"Which task failed in {d}?",
            f"What was the error in {d}?",
            f"Give me a report for {d} this week",
        ]
        for q in quick_questions:
            if st.button(q, key=f"quick_{q}", use_container_width=True):
                st.session_state["pending_question"] = q
                st.rerun()

    else:
        st.caption("No DAG selected — name one in your question, or pick one below.")

    # ── Search ─────────────────────────────────────────────────────────────
    search_query = st.text_input(
        "Search DAGs",
        placeholder="Type a DAG name or part of it…",
        label_visibility="collapsed",
    )

    if search_query.strip():
        matches = bot.search_dags(search_query, limit=8)
        if matches:
            for dag_id in matches:
                selected = dag_id == st.session_state.selected_dag
                label = f"{'→ ' if selected else ''}{dag_id}"
                if st.button(label, key=f"search_{dag_id}", use_container_width=True):
                    _select_dag(dag_id)
                    st.rerun()
        else:
            st.caption("No matching DAGs found.")

    # ── Full DAG list ───────────────────────────────────────────────────────
    with st.expander("List all DAGs", expanded=False):
        try:
            all_dags = load_dags()
        except Exception as e:
            st.error(f"Could not load DAGs: {e}")
            all_dags = []

        if all_dags:
            # Filter
            filter_text = st.text_input(
                "Filter",
                value=st.session_state.dag_list_filter,
                placeholder="Filter by name…",
                key="dag_list_filter_input",
                label_visibility="collapsed",
            )
            st.session_state.dag_list_filter = filter_text

            filtered = [
                d for d in sorted(all_dags, key=lambda x: x["dag_id"])
                if filter_text.lower() in d["dag_id"].lower()
            ]

            # Pagination
            page_size = 15
            total_pages = max(1, (len(filtered) + page_size - 1) // page_size)
            page = min(st.session_state.dag_list_page, total_pages - 1)
            st.session_state.dag_list_page = page

            start = page * page_size
            page_dags = filtered[start: start + page_size]

            if total_pages > 1:
                st.caption(f"Page {page+1}/{total_pages}")

            for d in page_dags:
                dag_id = d["dag_id"]
                paused = d.get("is_paused", False)
                state_label = " _(paused)_" if paused else ""
                selected = dag_id == st.session_state.selected_dag
                label = f"{'→ ' if selected else ''}{dag_id}{state_label}"
                if st.button(label, key=f"list_{dag_id}", use_container_width=True):
                    _select_dag(dag_id)
                    st.rerun()

            # Pagination controls
            if total_pages > 1:
                pcol1, pcol2, pcol3 = st.columns([1, 2, 1])
                with pcol1:
                    if st.button("◀", disabled=(page == 0)):
                        st.session_state.dag_list_page = max(0, page - 1)
                        st.rerun()
                with pcol2:
                    st.caption(f"{page+1} / {total_pages}")
                with pcol3:
                    if st.button("▶", disabled=(page >= total_pages - 1)):
                        st.session_state.dag_list_page = min(total_pages - 1, page + 1)
                        st.rerun()

        # Refresh button
        st.divider()
        col_r1, col_r2 = st.columns([2, 1])
        with col_r2:
            if st.button("🔄 Refresh", use_container_width=True):
                st.cache_data.clear()
                st.session_state.dag_list = []
                bot._dag_id_cache.clear()
                st.rerun()

    # ── Example questions ──────────────────────────────────────────────────
    st.divider()
    st.header("Example questions")

    dag_placeholder = st.session_state.selected_dag or "bot_test_python_error"

    examples = [
        "Which DAGs failed today?",
        "Which DAGs failed in the last 3 hours?",
        f"Has {dag_placeholder} failed today?",
        f"When did {dag_placeholder} last fail?",
        f"How many times did {dag_placeholder} fail this week?",
        f"What is the status of {dag_placeholder}?",
        f"Which task failed in {dag_placeholder}?",
        f"What was the error in {dag_placeholder}?",
        "Which DAG fails most often?",
        "Slowest DAGs this week",
        "Give me a report for today",
    ]
    for example in examples:
        if st.button(example, key=f"ex_{example}", use_container_width=True):
            st.session_state["pending_question"] = example
            st.rerun()

    st.divider()
    st.caption("Airflow: `http://localhost:8081`")

# ---------------------------------------------------------------------------
# Main chat area
# ---------------------------------------------------------------------------

# Header with selected DAG badge
title_col, badge_col = st.columns([3, 1])
with title_col:
    st.title("✈️ Airflow Log Bot")
    st.caption("Ask questions about your Airflow DAGs in plain English.")
with badge_col:
    if st.session_state.selected_dag:
        st.markdown(
            f"""<div style="margin-top:28px; padding:6px 10px; background:#2d2d2d;
            border-radius:6px; font-family:monospace; font-size:0.85em; color:#f9826c;">
            🎯 {st.session_state.selected_dag}</div>""",
            unsafe_allow_html=True,
        )

# Render chat history
for msg in st.session_state.messages:
    with st.chat_message(msg["role"]):
        st.markdown(msg["content"])

# ---------------------------------------------------------------------------
# Handle a pending question from sidebar buttons
# ---------------------------------------------------------------------------

pending = st.session_state.pop("pending_question", None)

# ---------------------------------------------------------------------------
# Chat input
# ---------------------------------------------------------------------------

user_input = st.chat_input("Ask something…") or pending

if user_input:
    st.session_state.messages.append({"role": "user", "content": user_input})
    with st.chat_message("user"):
        st.markdown(user_input)

    with st.chat_message("assistant"):
        with st.spinner("Checking Airflow…"):
            response = bot.answer(user_input, selected_dag=st.session_state.selected_dag)
        st.markdown(response)

    st.session_state.messages.append({"role": "assistant", "content": response})
