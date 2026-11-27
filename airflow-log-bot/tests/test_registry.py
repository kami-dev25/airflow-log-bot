"""
tests/test_registry.py

Tests for the Intent registry, strict scope rules, and slash command dispatch.

All tests use mocked airflow_client so Airflow does not need to be running.
"""

import re
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

# Make sure project root is on the path
sys.path.insert(0, str(Path(__file__).parent.parent))

import bot

# ---------------------------------------------------------------------------
# Fixtures — mock out all Airflow I/O
# ---------------------------------------------------------------------------

FAKE_DAGS = [
    "bot_test_healthy",
    "bot_test_bash_fail",
    "bot_test_python_error",
    "bot_test_timeout",
    "bot_test_slow_pipeline",
]

FAKE_RUN_SUCCESS = {
    "dag_id": "bot_test_healthy",
    "state": "success",
    "run_id": "manual__2026-01-01T00:00:00+00:00",
    "start_date": "2026-01-01T00:00:00Z",
    "end_date": "2026-01-01T00:00:30Z",
    "duration": 30.0,
}

FAKE_RUN_FAILED = {
    "dag_id": "bot_test_bash_fail",
    "state": "failed",
    "run_id": "manual__2026-01-01T01:00:00+00:00",
    "start_date": "2026-01-01T01:00:00Z",
    "end_date": "2026-01-01T01:00:10Z",
    "duration": 10.0,
}


@pytest.fixture(autouse=True)
def mock_ac(monkeypatch):
    """Patch airflow_client so no network calls are made."""
    # Return a copy so clearing _dag_id_cache between tests doesn't empty FAKE_DAGS.
    monkeypatch.setattr("airflow_client.get_all_dag_ids", lambda force_refresh=False: list(FAKE_DAGS))
    monkeypatch.setattr("airflow_client.get_all_dags", lambda force_refresh=False: [{"dag_id": d, "is_paused": False} for d in FAKE_DAGS])
    monkeypatch.setattr("airflow_client.get_dag_status", lambda dag_id: FAKE_RUN_SUCCESS if dag_id == "bot_test_healthy" else FAKE_RUN_FAILED)
    monkeypatch.setattr("airflow_client.get_dag_runs_in_range", lambda dag_id, start, end=None: [FAKE_RUN_SUCCESS if dag_id == "bot_test_healthy" else FAKE_RUN_FAILED])
    monkeypatch.setattr("airflow_client.get_failed_runs", lambda hours=24: [FAKE_RUN_FAILED])
    monkeypatch.setattr("airflow_client.get_failed_tasks", lambda dag_id, run_id: [{"task_id": "bash_step", "state": "failed", "start_date": "2026-01-01T01:00:00Z", "try_number": 1, "duration": 5.0}])
    monkeypatch.setattr("airflow_client.get_all_task_instances", lambda dag_id, run_id: [{"task_id": "bash_step", "state": "failed", "start_date": "2026-01-01T01:00:00Z", "try_number": 1, "duration": 5.0}])
    monkeypatch.setattr("airflow_client.get_all_dags_runs_summary", lambda start, end: {"bot_test_healthy": [FAKE_RUN_SUCCESS], "bot_test_bash_fail": [FAKE_RUN_FAILED]})
    monkeypatch.setattr("airflow_client.get_most_failing_dag", lambda hours=168: {"dag_id": "bot_test_bash_fail", "fail_count": 3})
    monkeypatch.setattr("airflow_client.get_running_runs", lambda: [])
    monkeypatch.setattr("airflow_client.get_task_log", lambda *a, **kw: [])
    # Reassign (not .clear()) so we don't accidentally empty FAKE_DAGS if the
    # cache variable ended up pointing at the same list object.
    bot._dag_id_cache = []
    yield


# ---------------------------------------------------------------------------
# TestRegistry — structural integrity
# ---------------------------------------------------------------------------

class TestRegistry:
    def test_all_entries_have_required_fields(self):
        for intent in bot.REGISTRY:
            assert intent.name, f"{intent}: missing name"
            assert intent.scope in ("general", "dag"), f"{intent.name}: bad scope"
            assert isinstance(intent.pattern, re.Pattern), f"{intent.name}: pattern not compiled"
            assert callable(intent.handler), f"{intent.name}: handler not callable"
            assert intent.slash.startswith("/"), f"{intent.name}: slash must start with /"
            assert isinstance(intent.description, str) and intent.description, f"{intent.name}: missing description"
            assert isinstance(intent.examples, list), f"{intent.name}: examples must be a list"
            assert len(intent.examples) >= 1, f"{intent.name}: need at least 1 example"

    def test_slash_commands_are_unique(self):
        slashes = [i.slash for i in bot.REGISTRY]
        assert len(slashes) == len(set(slashes)), "Duplicate slash commands in registry"

    def test_names_are_unique(self):
        names = [i.name for i in bot.REGISTRY]
        assert len(names) == len(set(names)), "Duplicate names in registry"

    def test_general_and_dag_entries_exist(self):
        general = [i for i in bot.REGISTRY if i.scope == "general"]
        dag = [i for i in bot.REGISTRY if i.scope == "dag"]
        assert len(general) >= 4, "Need at least 4 general intents"
        assert len(dag) >= 6, "Need at least 6 DAG-specific intents"

    def test_get_commands_grouped_structure(self):
        grouped = bot.get_commands_grouped()
        assert "general" in grouped
        assert "dag" in grouped
        assert len(grouped["general"]) > 0
        assert len(grouped["dag"]) > 0
        for entry in grouped["general"] + grouped["dag"]:
            assert "slash" in entry
            assert "description" in entry
            assert "examples" in entry


# ---------------------------------------------------------------------------
# TestScopeRules — the key invariant of the new spec
# ---------------------------------------------------------------------------

class TestScopeRules:

    def test_general_question_ignores_selected_dag(self):
        """'Which DAGs failed today?' with a DAG selected must show ALL DAGs, not just that one."""
        reply = bot.answer("Which DAGs failed today?", selected_dag="bot_test_healthy")
        assert "all DAGs" in reply, "Scope line must say 'all DAGs'"
        # Must NOT be scoped to bot_test_healthy only
        assert "Scope: DAG `bot_test_healthy`" not in reply

    def test_slash_report_ignores_selected_dag(self):
        """/report must always be all-DAGs even with a DAG selected."""
        reply = bot.answer("/report", selected_dag="bot_test_bash_fail")
        assert "all DAGs" in reply

    def test_slash_dag_report_uses_selected_dag(self):
        """/dag-report must use the selected DAG."""
        reply = bot.answer("/dag-report", selected_dag="bot_test_healthy")
        assert "bot_test_healthy" in reply
        assert "DAG `bot_test_healthy`" in reply

    def test_slash_dag_report_errors_without_dag(self):
        """/dag-report without a selected DAG must return an error, not all-DAGs."""
        reply = bot.answer("/dag-report", selected_dag=None)
        assert "⚠️" in reply or "needs a DAG" in reply.lower()
        assert "all DAGs" not in reply

    def test_dag_yes_no_uses_selected_dag(self):
        """'Has it failed today?' with a DAG selected must scope to that DAG."""
        reply = bot.answer("Has it failed today?", selected_dag="bot_test_bash_fail")
        assert "bot_test_bash_fail" in reply

    def test_dag_yes_no_errors_without_dag(self):
        """'Has it failed?' with no DAG must ask user to pick one."""
        reply = bot.answer("Has it failed today?", selected_dag=None)
        assert "⚠️" in reply or "need" in reply.lower()

    def test_scope_line_present_in_all_answers(self):
        """Every meaningful answer must start with a Scope: line."""
        questions = [
            ("Which DAGs failed today?", None),
            ("/report", None),
            ("/status", "bot_test_healthy"),
            ("/failed today", "bot_test_bash_fail"),
            ("/running", None),
        ]
        for q, dag in questions:
            reply = bot.answer(q, selected_dag=dag)
            assert "**Scope:**" in reply, f"No scope line in answer to '{q}' (dag={dag}): {reply[:200]}"

    def test_most_failing_is_general(self):
        reply = bot.answer("Which DAG fails most often?", selected_dag="bot_test_healthy")
        assert "all DAGs" in reply

    def test_running_is_general(self):
        reply = bot.answer("/running", selected_dag="bot_test_healthy")
        assert "all DAGs" in reply

    def test_free_text_report_with_dag_name_in_question(self):
        """'Give me a report for bot_test_bash_fail' should produce a single-DAG report."""
        reply = bot.answer("Give me a report for bot_test_bash_fail", selected_dag=None)
        assert "bot_test_bash_fail" in reply
        # Should have single-DAG scope
        assert "DAG `bot_test_bash_fail`" in reply

    def test_free_text_report_no_dag_named(self):
        """'Give me a report for today' with a DAG selected must still show all DAGs."""
        reply = bot.answer("Give me a report for today", selected_dag="bot_test_healthy")
        assert "all DAGs" in reply


# ---------------------------------------------------------------------------
# TestSlashDispatch
# ---------------------------------------------------------------------------

class TestSlashDispatch:

    def test_help_returns_help_text(self):
        reply = bot.answer("/help")
        assert "report" in reply.lower()
        assert "/" in reply

    def test_today(self):
        reply = bot.answer("/today")
        assert "**Scope:**" in reply
        assert "all DAGs" in reply

    def test_running(self):
        reply = bot.answer("/running")
        assert "**Scope:**" in reply

    def test_hour_no_arg(self):
        reply = bot.answer("/hour")
        assert "**Scope:**" in reply
        assert "all DAGs" in reply

    def test_hour_with_number(self):
        reply = bot.answer("/hour 3")
        assert "**Scope:**" in reply
        # 3 hours in label
        assert "3 hour" in reply

    def test_slowest(self):
        reply = bot.answer("/slowest")
        assert "all DAGs" in reply
        assert "slowest" in reply.lower()

    def test_fastest(self):
        reply = bot.answer("/fastest")
        assert "all DAGs" in reply
        assert "fastest" in reply.lower()

    def test_status_with_dag(self):
        reply = bot.answer("/status", selected_dag="bot_test_healthy")
        assert "bot_test_healthy" in reply

    def test_last_failure_with_dag(self):
        reply = bot.answer("/last-failure", selected_dag="bot_test_bash_fail")
        assert "bot_test_bash_fail" in reply

    def test_unknown_command(self):
        reply = bot.answer("/nonexistent_command_xyz")
        assert "Unknown" in reply or "unknown" in reply

    def test_dag_command_no_dag_shows_error(self):
        for cmd in ("/failed", "/status", "/error", "/tasks", "/slow-tasks", "/last-failure", "/runs"):
            reply = bot.answer(cmd, selected_dag=None)
            assert "⚠️" in reply or "needs a DAG" in reply.lower(), (
                f"Command {cmd} without DAG must show error, got: {reply[:100]}"
            )


# ---------------------------------------------------------------------------
# TestFreeTextRouting
# ---------------------------------------------------------------------------

class TestFreeTextRouting:

    def test_which_dags_failed_today(self):
        reply = bot.answer("Which DAGs failed today?")
        assert "**Scope:**" in reply
        assert "all DAGs" in reply

    def test_when_did_dag_last_fail(self):
        reply = bot.answer("When did bot_test_bash_fail last fail?")
        assert "bot_test_bash_fail" in reply

    def test_how_many_times(self):
        reply = bot.answer("How many times did bot_test_bash_fail fail this week?")
        assert "bot_test_bash_fail" in reply

    def test_slowest_dags(self):
        reply = bot.answer("Slowest DAGs today")
        assert "all DAGs" in reply

    def test_fastest_dags(self):
        reply = bot.answer("Fastest DAGs this week")
        assert "all DAGs" in reply

    def test_status_names_dag(self):
        reply = bot.answer("What is the status of bot_test_healthy?")
        assert "bot_test_healthy" in reply

    def test_unknown_question_returns_help(self):
        reply = bot.answer("What is the meaning of life?")
        # Falls through to HELP_TEXT — doesn't crash
        assert reply  # just non-empty

    def test_empty_question_returns_help(self):
        reply = bot.answer("")
        assert reply == bot.HELP_TEXT


# ---------------------------------------------------------------------------
# TestNoMixedScope
# ---------------------------------------------------------------------------

class TestNoMixedScope:
    """Verify general answers never accidentally mention scope=dag, and vice versa."""

    def test_general_handler_signature_ignores_selected(self):
        """Call a general handler with a selected_dag and confirm it shows all DAGs."""
        for intent in bot.REGISTRY:
            if intent.scope == "general":
                # Call via answer() — which strips selected_dag for general handlers
                reply = bot.answer(intent.slash, selected_dag="bot_test_healthy")
                # Should NOT say "DAG `bot_test_healthy`" in scope line
                assert "Scope: DAG `bot_test_healthy`" not in reply, (
                    f"General intent {intent.name} leaked selected_dag into scope line"
                )
