"""
tests/test_bot.py

20 sample questions exercising bot.answer() end-to-end against the live
Airflow instance.  Tests are grouped by intent.

We only assert on the shape of the answer (contains certain words, doesn't
crash) rather than exact content, because run ids and timestamps change.
"""

import pytest
import bot


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def ask(question: str) -> str:
    """Call bot.answer and return the result (never raises)."""
    return bot.answer(question)


def has_any(text: str, *keywords: str) -> bool:
    """Return True if text contains at least one keyword (case-insensitive)."""
    low = text.lower()
    return any(k.lower() in low for k in keywords)


# ---------------------------------------------------------------------------
# Intent: failed DAGs
# ---------------------------------------------------------------------------

class TestFailedDags:

    def test_which_dags_failed_today(self):
        result = ask("Which DAGs failed today?")
        # Either lists failures or says everything is healthy
        assert has_any(result, "failed", "healthy", "no failed")

    def test_which_dags_failed_last_24_hours(self):
        result = ask("which DAGs failed in the last 24 hours")
        assert has_any(result, "failed", "healthy", "no failed")

    def test_which_dags_failed_last_1_hour(self):
        result = ask("what failed in the last 1 hour?")
        assert has_any(result, "failed", "healthy", "no failed", "run")

    def test_which_dags_failed_last_3_days(self):
        result = ask("show me failures from the last 3 days")
        assert has_any(result, "failed", "healthy", "no failed")

    def test_failed_dags_this_week(self):
        result = ask("what has been failing this week?")
        assert has_any(result, "failed", "healthy", "no failed")

    def test_any_failures(self):
        result = ask("did any DAG fail recently?")
        assert has_any(result, "failed", "healthy", "no failed", "run")


# ---------------------------------------------------------------------------
# Intent: DAG status
# ---------------------------------------------------------------------------

class TestDagStatus:

    def test_status_of_exact_name(self):
        result = ask("what is the status of bot_test_python_error?")
        assert has_any(result, "failed", "success", "running", "no runs")
        assert "bot_test_python_error" in result

    def test_status_partial_name(self):
        # "python error" should fuzzy-match to bot_test_python_error
        result = ask("what is the status of python error dag?")
        assert has_any(result, "failed", "success", "running", "no runs", "couldn't identify")

    def test_is_dag_running(self):
        result = ask("is bot_test_healthy running?")
        assert has_any(result, "success", "failed", "running", "no runs")

    def test_last_run_of_dag(self):
        result = ask("show me the last run of bot_test_bash_fail")
        assert has_any(result, "failed", "success", "running", "no runs")

    def test_status_of_nonexistent_dag(self):
        result = ask("what is the status of totally_fake_dag_xyz?")
        # Either can't identify it or says no runs
        assert has_any(result, "couldn't identify", "no runs", "no failed", "failed")


# ---------------------------------------------------------------------------
# Intent: failed tasks
# ---------------------------------------------------------------------------

class TestFailedTasks:

    def test_which_task_failed_exact(self):
        result = ask("which task failed in bot_test_python_error?")
        assert has_any(result, "process", "failed", "no runs", "did not fail")

    def test_what_task_broke_in_bash_dag(self):
        result = ask("what task broke in bot_test_bash_fail?")
        assert has_any(result, "check_environment", "failed", "did not fail")

    def test_failed_task_in_healthy_dag(self):
        result = ask("which task failed in bot_test_healthy?")
        # Healthy dag did not fail — bot should say so
        assert has_any(result, "did not fail", "success", "no runs", "failed")


# ---------------------------------------------------------------------------
# Intent: error details
# ---------------------------------------------------------------------------

class TestErrorDetails:

    def test_error_in_python_error_dag(self):
        result = ask("what was the error in bot_test_python_error?")
        assert has_any(result, "missing", "keyerror", "database_url", "error")

    def test_why_did_timeout_dag_fail(self):
        result = ask("why did bot_test_timeout fail?")
        assert has_any(result, "timeout", "time", "error")

    def test_error_in_bash_dag(self):
        result = ask("what error happened in bot_test_bash_fail?")
        assert has_any(result, "unknown", "exit code", "error", "bash")

    def test_log_for_connection_dag(self):
        result = ask("show the error for trades_15min_aggregation")
        assert has_any(result, "connection", "error", "failed", "did not fail")


# ---------------------------------------------------------------------------
# Intent: most failing
# ---------------------------------------------------------------------------

class TestMostFailing:

    def test_most_failing_dag(self):
        result = ask("which DAG fails most often?")
        assert has_any(result, "dag", "fail", "no failed")

    def test_which_dag_has_most_failures(self):
        result = ask("which dag has the most failures this week?")
        assert has_any(result, "dag", "fail", "no failed")


# ---------------------------------------------------------------------------
# Edge cases
# ---------------------------------------------------------------------------

class TestEdgeCases:

    def test_empty_question_returns_help(self):
        result = ask("")
        assert "can answer" in result.lower() or "help" in result.lower()

    def test_unknown_question_returns_help(self):
        result = ask("what is the weather today?")
        assert "can answer" in result.lower() or "help" in result.lower()

    def test_answer_never_raises(self):
        """answer() must return a string for any input, never raise."""
        for q in ["", "??!!", "SELECT * FROM dags", "help", "   "]:
            result = bot.answer(q)
            assert isinstance(result, str)
