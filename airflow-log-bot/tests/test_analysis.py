"""
tests/test_analysis.py

Tests for analysis.py.  Three groups:

  TestClassify        — unit tests for classify() with ~20 input strings
  TestExtractKeyError — unit tests for extract_key_error() using realistic
                        log-line dicts (same shape as Airflow 3 JSON logs)
  TestAnalyseRealLogs — integration tests that read the actual log files
                        from the running Airflow instance on disk
"""

import json
import pytest
from pathlib import Path
from analysis import classify, extract_key_error, analyse_task_log

LOG_BASE = Path("/Users/kamilhuseynov/airflow-local/logs")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def make_error_line(exc_type: str, exc_value: str, event: str = "Task failed with exception") -> dict:
    """Build a minimal Airflow 3 error log line dict."""
    return {
        "timestamp": "2026-11-23T10:00:00Z",
        "level": "error",
        "event": event,
        "error_detail": [
            {"exc_type": exc_type, "exc_value": exc_value, "exc_notes": [], "frames": []}
        ],
    }


def make_plain_error(event: str) -> dict:
    """Build an error log line with no error_detail (e.g. 'Process timed out')."""
    return {"timestamp": "2026-11-23T10:00:00Z", "level": "error", "event": event}


def read_real_log(dag_id: str, run_id: str, task_id: str, attempt: int = 1) -> list[dict]:
    path = LOG_BASE / f"dag_id={dag_id}" / f"run_id={run_id}" / f"task_id={task_id}" / f"attempt={attempt}.log"
    if not path.exists():
        pytest.skip(f"Log file not found: {path}")
    lines = []
    with open(path) as f:
        for raw in f:
            raw = raw.strip()
            if raw:
                try:
                    lines.append(json.loads(raw))
                except json.JSONDecodeError:
                    lines.append({"level": "info", "event": raw})
    return lines


# ---------------------------------------------------------------------------
# TestClassify — 20 inputs covering all categories and edge cases
# ---------------------------------------------------------------------------

class TestClassify:

    # ── connection ──────────────────────────────────────────────────────────

    def test_connection_refused(self):
        cat, _ = classify("Connection refused")
        assert cat == "connection"

    def test_connection_new_connection_error(self):
        # Exact text from our trades DAG log
        cat, _ = classify(
            "OperationalError: Error HTTPConnectionPool(host='host.docker.internal', port=8123): "
            "Max retries exceeded with url: /?query_id=abc (Caused by NewConnectionError(...))"
        )
        assert cat == "connection"

    def test_connection_max_retries(self):
        cat, _ = classify("Max retries exceeded with url: /api/v1/jobs")
        assert cat == "connection"

    def test_connection_meaning_mentions_host(self):
        _, meaning = classify("Connection refused to postgres:5432")
        assert "host" in meaning.lower() or "service" in meaning.lower()

    # ── timeout ─────────────────────────────────────────────────────────────

    def test_timeout_airflow_task_timeout(self):
        # Exact exc_type from our bot_test_timeout log
        cat, _ = classify("AirflowTaskTimeout: Timeout, PID: 214")
        assert cat == "timeout"

    def test_timeout_process_timed_out(self):
        # Exact event text from our bot_test_timeout log (plain error, no detail)
        cat, _ = classify("Process timed out")
        assert cat == "timeout"

    def test_timeout_generic_timed_out(self):
        cat, _ = classify("socket operation timed out after 30 seconds")
        assert cat == "timeout"

    def test_timeout_meaning_mentions_limit(self):
        _, meaning = classify("AirflowTaskTimeout: Timeout, PID: 1")
        assert "time" in meaning.lower()

    # ── auth ────────────────────────────────────────────────────────────────

    def test_auth_401(self):
        cat, _ = classify("HTTPError: 401 Unauthorized")
        assert cat == "auth"

    def test_auth_403(self):
        cat, _ = classify("403 Forbidden: access denied to /api/resource")
        assert cat == "auth"

    def test_auth_authentication_failed(self):
        cat, _ = classify("Authentication failed for user admin")
        assert cat == "auth"

    def test_auth_permission_denied(self):
        cat, _ = classify("Permission denied: cannot read /data/secrets")
        assert cat == "auth"

    # ── missing ─────────────────────────────────────────────────────────────

    def test_missing_key_error(self):
        # Exact exc_value from our bot_test_python_error log
        cat, _ = classify("KeyError: 'database_url'")
        assert cat == "missing"

    def test_missing_file_not_found(self):
        cat, _ = classify("FileNotFoundError: [Errno 2] No such file or directory: '/data/input.csv'")
        assert cat == "missing"

    def test_missing_module_not_found(self):
        cat, _ = classify("ModuleNotFoundError: No module named 'pandas'")
        assert cat == "missing"

    def test_missing_meaning_mentions_not_found(self):
        _, meaning = classify("KeyError: 'api_key'")
        assert "not found" in meaning.lower() or "absent" in meaning.lower() or "found" in meaning.lower()

    # ── unknown ─────────────────────────────────────────────────────────────

    def test_unknown_bash_exit_code(self):
        # Exact exc_value from our bot_test_bash_fail log
        cat, _ = classify("AirflowException: Bash command failed. The command returned a non-zero exit code 2.")
        assert cat == "unknown"

    def test_unknown_nonzero_exit_code_pattern(self):
        cat, _ = classify("Command exited with non-zero exit code 1")
        assert cat == "unknown"

    def test_unknown_empty_string(self):
        cat, _ = classify("")
        assert cat == "unknown"

    def test_unknown_gibberish(self):
        cat, _ = classify("ZZZ some totally unrecognised exception XYZ")
        assert cat == "unknown"

    def test_unknown_returns_two_tuple(self):
        result = classify("anything")
        assert isinstance(result, tuple) and len(result) == 2


# ---------------------------------------------------------------------------
# TestExtractKeyError — unit tests with synthetic log line dicts
# ---------------------------------------------------------------------------

class TestExtractKeyError:

    def test_returns_exc_type_and_value(self):
        log = [make_error_line("KeyError", "'database_url'")]
        assert extract_key_error(log) == "KeyError: 'database_url'"

    def test_prefers_error_detail_over_plain_event(self):
        log = [
            make_plain_error("Process timed out"),
            make_error_line("AirflowTaskTimeout", "Timeout, PID: 99"),
        ]
        result = extract_key_error(log)
        assert "AirflowTaskTimeout" in result

    def test_falls_back_to_event_when_no_detail(self):
        log = [make_plain_error("Process timed out")]
        assert extract_key_error(log) == "Process timed out"

    def test_ignores_non_error_lines(self):
        log = [
            {"level": "info", "event": "Task started"},
            make_error_line("ValueError", "bad input"),
            {"level": "warning", "event": "slow query"},
        ]
        assert extract_key_error(log) == "ValueError: bad input"

    def test_empty_log_returns_empty_string(self):
        assert extract_key_error([]) == ""

    def test_log_with_only_info_lines_returns_empty(self):
        log = [{"level": "info", "event": "all good"}]
        assert extract_key_error(log) == ""

    def test_exc_type_only_no_value(self):
        log = [make_error_line("RuntimeError", "")]
        result = extract_key_error(log)
        assert "RuntimeError" in result


# ---------------------------------------------------------------------------
# TestAnalyseRealLogs — read actual Airflow log files from disk
# ---------------------------------------------------------------------------

RUN = "bot_test_run_1"

class TestAnalyseRealLogs:

    def test_python_error_dag_is_missing(self):
        log = read_real_log("bot_test_python_error", RUN, "process")
        result = analyse_task_log(log)
        assert result["category"] == "missing", f"Got: {result}"
        assert "database_url" in result["error_text"]

    def test_bash_fail_dag_is_unknown(self):
        log = read_real_log("bot_test_bash_fail", RUN, "check_environment")
        result = analyse_task_log(log)
        assert result["category"] == "unknown", f"Got: {result}"
        assert result["error_text"] != ""

    def test_timeout_dag_is_timeout(self):
        log = read_real_log("bot_test_timeout", RUN, "slow_query")
        result = analyse_task_log(log)
        assert result["category"] == "timeout", f"Got: {result}"

    def test_healthy_dag_has_no_error(self):
        log = read_real_log("bot_test_healthy", RUN, "step_one")
        result = analyse_task_log(log)
        # Healthy task has no error lines → empty error_text, unknown category
        assert result["error_text"] == ""
        assert result["category"] == "unknown"

    def test_connection_error_dag(self):
        log = read_real_log(
            "trades_15min_aggregation",
            "scheduled__2026-11-17T03:00:00+00:00",
            "run_aggregation",
        )
        result = analyse_task_log(log)
        assert result["category"] == "connection", f"Got: {result}"
        assert result["error_text"] != ""
