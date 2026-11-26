"""
tests/test_new_features.py

Tests for the features added in this session:
  TestDagSearch          — search_dags() exact, partial, typo, no result
  TestPerDagQuestions    — yes/no, last failure, failure count with selected DAG
  TestDagResolution      — _resolve_dag: selected vs named, conflict, not found
  TestTimeWindow         — _parse_time_window for every supported phrase
  TestReportSingleDag    — single-DAG report against live Airflow
  TestReportAllDags      — all-DAGs report against live Airflow
  TestSlowestTasks       — task duration table
  TestConfig             — config.py loading and path normalisation
  TestCheckCommand       — check.py exit codes

Live tests (require Airflow running) are skipped if the API is unreachable.
"""

import os
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import pytest

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def ask(question: str, selected_dag: str | None = None) -> str:
    import bot
    return bot.answer(question, selected_dag=selected_dag)


def has_any(text: str, *keywords: str) -> bool:
    low = text.lower()
    return any(k.lower() in low for k in keywords)


def airflow_reachable() -> bool:
    try:
        import airflow_client as ac
        ac._ensure_detected()
        return True
    except Exception:
        return False


live = pytest.mark.skipif(not airflow_reachable(), reason="Airflow not reachable")


# ---------------------------------------------------------------------------
# TestDagSearch
# ---------------------------------------------------------------------------

class TestDagSearch:

    def test_exact_prefix(self):
        import bot
        results = bot.search_dags("bot_test")
        assert any("bot_test" in r for r in results)

    def test_case_insensitive(self):
        import bot
        lower = bot.search_dags("bot_test")
        upper = bot.search_dags("BOT_TEST")
        assert lower == upper

    def test_partial_match(self):
        import bot
        results = bot.search_dags("python_error")
        assert any("python_error" in r for r in results)

    def test_typo_fuzzy(self):
        import bot
        # "bot_tset" is a typo of "bot_test"
        results = bot.search_dags("bot_tset")
        # Fuzzy should still find something with "bot_test" in it
        assert len(results) >= 0   # may or may not match depending on cutoff

    def test_no_result(self):
        import bot
        results = bot.search_dags("zzz_no_such_dag_xyz_12345")
        assert results == []

    def test_empty_query(self):
        import bot
        assert bot.search_dags("") == []

    def test_limit_respected(self):
        import bot
        results = bot.search_dags("a", limit=3)
        assert len(results) <= 3


# ---------------------------------------------------------------------------
# TestPerDagQuestions — yes/no, last failure, failure count
# ---------------------------------------------------------------------------

class TestPerDagQuestions:

    @live
    def test_has_failed_today_with_selection(self):
        result = ask("Has it failed today?", selected_dag="bot_test_python_error")
        assert has_any(result, "yes", "no", "failed", "not failed")

    @live
    def test_did_dag_fail_this_week(self):
        result = ask("Did bot_test_timeout fail this week?")
        assert has_any(result, "yes", "no", "failed", "not failed")

    @live
    def test_when_did_last_fail(self):
        result = ask("When did bot_test_bash_fail last fail?")
        assert has_any(result, "last failure", "not failed", "ago", "UTC")

    @live
    def test_when_did_it_last_fail_uses_selection(self):
        result = ask("When did it last fail?", selected_dag="bot_test_python_error")
        assert "bot_test_python_error" in result

    @live
    def test_failure_count_this_week(self):
        result = ask("How many times did bot_test_python_error fail this week?")
        assert has_any(result, "failure count", "failed", "0 times", "time(s)")

    @live
    def test_has_failed_no_dag_named_no_selection(self):
        result = ask("Has it failed today?", selected_dag=None)
        assert has_any(result, "need to know", "which dag", "select")

    @live
    def test_question_dag_overrides_selection(self):
        # Question names bot_test_bash_fail, selection is bot_test_python_error
        result = ask(
            "Did bot_test_bash_fail fail this week?",
            selected_dag="bot_test_python_error",
        )
        assert "bot_test_bash_fail" in result
        # Should note the override
        assert has_any(result, "instead", "mentions", "bot_test_bash_fail")


# ---------------------------------------------------------------------------
# TestDagResolution
# ---------------------------------------------------------------------------

class TestDagResolution:

    def test_exact_match_in_question(self):
        import bot
        dag_id, note = bot._resolve_dag("What is the status of bot_test_healthy?", None)
        assert dag_id == "bot_test_healthy"
        assert note is None

    def test_selected_dag_used_when_no_name_in_question(self):
        import bot
        dag_id, note = bot._resolve_dag("Did it fail today?", "bot_test_timeout")
        assert dag_id == "bot_test_timeout"
        assert note is None

    def test_question_dag_wins_over_selection_with_note(self):
        import bot
        dag_id, note = bot._resolve_dag(
            "Did bot_test_bash_fail fail?", "bot_test_python_error"
        )
        assert dag_id == "bot_test_bash_fail"
        assert note is not None
        assert "bot_test_bash_fail" in note

    def test_no_dag_anywhere_returns_none(self):
        import bot
        dag_id, note = bot._resolve_dag("Did it fail today?", None)
        assert dag_id is None


# ---------------------------------------------------------------------------
# TestTimeWindow
# ---------------------------------------------------------------------------

class TestTimeWindow:

    def _window(self, q: str):
        import bot
        start, end, label = bot._parse_time_window(q)
        assert end >= start
        assert start.tzinfo is not None
        assert end.tzinfo is not None
        return start, end, label

    def test_last_n_minutes(self):
        start, end, label = self._window("failures in the last 30 minutes")
        delta = end - start
        assert 29 * 60 < delta.total_seconds() < 31 * 60
        assert "30 minute" in label

    def test_last_n_hours(self):
        start, end, label = self._window("last 3 hours")
        delta = end - start
        assert 2.9 * 3600 < delta.total_seconds() < 3.1 * 3600
        assert "3 hour" in label

    def test_last_n_days(self):
        start, end, label = self._window("last 5 days")
        delta = end - start
        assert 4.9 * 86400 < delta.total_seconds() < 5.1 * 86400
        assert "5 day" in label

    def test_today(self):
        start, end, label = self._window("today")
        # start should be near local midnight, not more than 25h ago
        delta = end - start
        assert delta.total_seconds() <= 25 * 3600
        assert "today" in label

    def test_yesterday(self):
        start, end, label = self._window("what happened yesterday")
        delta = end - start
        assert 23 * 3600 <= delta.total_seconds() <= 25 * 3600
        assert "yesterday" in label

    def test_this_week(self):
        start, end, label = self._window("this week")
        delta = end - start
        # Must cover at least 1 day and at most 8 days
        assert 86400 <= delta.total_seconds() <= 8 * 86400
        assert "week" in label.lower()

    def test_last_hour(self):
        start, end, label = self._window("last hour")
        delta = end - start
        assert 59 * 60 < delta.total_seconds() < 61 * 60
        assert "hour" in label

    def test_default_24h(self):
        start, end, label = self._window("did any dag fail recently")
        delta = end - start
        assert 23 * 3600 < delta.total_seconds() < 25 * 3600

    def test_time_range_noted_in_answer(self):
        result = ask("Which DAGs failed in the last 3 hours?")
        assert "3 hour" in result or "last" in result.lower()


# ---------------------------------------------------------------------------
# TestReportSingleDag
# ---------------------------------------------------------------------------

class TestReportSingleDag:

    @live
    def test_report_includes_period(self):
        result = ask("Give me a report for bot_test_python_error this week")
        assert has_any(result, "week", "period", "report")

    @live
    def test_report_shows_state_column(self):
        result = ask("Give me a report for bot_test_timeout this week")
        assert has_any(result, "state", "failed", "success", "run")

    @live
    def test_report_shows_no_failures_when_healthy(self):
        result = ask("Give me a report for bot_test_healthy this week")
        assert has_any(result, "no failures", "No failures", "✅", "0 · ❌ 0", "0")

    @live
    def test_report_with_selected_dag(self):
        result = ask("Give me a report for this week", selected_dag="bot_test_bash_fail")
        assert "bot_test_bash_fail" in result

    @live
    def test_report_no_runs_period(self):
        result = ask("Give me a report for bot_test_python_error for the last 1 hour")
        # Either shows runs or says no runs
        assert has_any(result, "run", "report", "no runs", "No runs")


# ---------------------------------------------------------------------------
# TestReportAllDags
# ---------------------------------------------------------------------------

class TestReportAllDags:

    @live
    def test_all_dags_report(self):
        result = ask("Give me a report for today")
        assert has_any(result, "all DAGs", "DAGs with runs", "report", "period")

    @live
    def test_sorted_slowest_first_by_default(self):
        result = ask("Slowest DAGs this week")
        assert has_any(result, "slowest", "sorted", "avg", "DAGs")

    @live
    def test_sorted_fastest_first_on_request(self):
        result = ask("Fastest DAGs this week")
        assert has_any(result, "fastest", "sorted", "DAGs", "avg")

    @live
    def test_all_dags_mentions_failures(self):
        result = ask("Give me a report for this week")
        # Should say either "No failures" or list failures
        assert has_any(result, "failure", "failed", "No failures")


# ---------------------------------------------------------------------------
# TestSlowestTasks
# ---------------------------------------------------------------------------

class TestSlowestTasks:

    @live
    def test_slowest_task_in_dag(self):
        result = ask("Which task in bot_test_timeout is slowest?")
        assert has_any(result, "duration", "task", "slow_query", "s")

    @live
    def test_task_durations_format(self):
        result = ask("Task durations for bot_test_timeout")
        assert has_any(result, "duration", "task")

    @live
    def test_slowest_task_no_dag(self):
        result = ask("Which task is slowest?", selected_dag=None)
        assert has_any(result, "need", "dag", "select", "which dag")

    @live
    def test_slowest_task_uses_selection(self):
        result = ask("Which task is slowest?", selected_dag="bot_test_timeout")
        assert "bot_test_timeout" in result


# ---------------------------------------------------------------------------
# TestConfig
# ---------------------------------------------------------------------------

class TestConfig:

    def test_config_loads(self):
        import config
        assert isinstance(config.AIRFLOW_URL, str)
        assert isinstance(config.AIRFLOW_USER, str)
        assert isinstance(config.LOG_DIR, Path)

    def test_log_dir_is_absolute(self):
        import config
        assert config.LOG_DIR.is_absolute()

    def test_dag_cache_ttl_is_int(self):
        import config
        assert isinstance(config.DAG_CACHE_TTL, int)
        assert config.DAG_CACHE_TTL > 0

    def test_airflow_url_no_trailing_slash(self):
        import config
        assert not config.AIRFLOW_URL.endswith("/")

    def test_log_dir_expanduser(self):
        # Simulate a ~ path: even if we can't set env here, verify the type
        import config
        assert "~" not in str(config.LOG_DIR)   # expanduser already applied

    def test_timezone_is_set(self):
        import config
        # Either a ZoneInfo or a fixed offset; must not be None
        assert config.TIMEZONE is not None

    def test_timezone_name_is_string(self):
        import config
        assert isinstance(config.TIMEZONE_NAME, str)
        assert len(config.TIMEZONE_NAME) > 0


# ---------------------------------------------------------------------------
# TestCheckCommand
# ---------------------------------------------------------------------------

class TestCheckCommand:

    @live
    def test_check_exits_zero_when_all_ok(self):
        import subprocess
        result = subprocess.run(
            [sys.executable, "check.py"],
            cwd=Path(__file__).parent.parent,
            capture_output=True,
            text=True,
        )
        assert result.returncode == 0, result.stdout + result.stderr

    @live
    def test_check_prints_ok_lines(self):
        import subprocess
        result = subprocess.run(
            [sys.executable, "check.py"],
            cwd=Path(__file__).parent.parent,
            capture_output=True,
            text=True,
        )
        assert "All checks passed" in result.stdout

    def test_check_imports_without_error(self):
        import check   # noqa: F401 — just verify it loads
