"""
tests/test_why.py

Tests for /why (DAG-specific) and /why-today (general) commands.

Covers:
  - Each special ending: upstream_failed chain, SIGKILL/killed, zombie,
    task_timeout, missing_connection
  - Unknown error
  - Missing log (log file not found)
  - Repeated error (history shows N occurrences)
  - analysis helpers: normalize_error, extract_last_traceback_frame,
    extract_context_lines, classify_special
  - /why-today groups failures by category
"""

import sys
from pathlib import Path
from datetime import datetime, timezone, timedelta
from unittest.mock import patch

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

import bot
import analysis
from analysis import (
    analyse_task_log,
    classify_special,
    extract_last_traceback_frame,
    extract_context_lines,
    normalize_error,
    CHECKS_TABLE,
)

# ---------------------------------------------------------------------------
# Log-line fixture helpers
# ---------------------------------------------------------------------------

def _plain(event: str, level: str = "info") -> dict:
    return {"timestamp": "", "level": level, "event": event}


def _error(event: str, exc_type: str = "", exc_value: str = "") -> dict:
    detail = []
    if exc_type or exc_value:
        detail = [{"exc_type": exc_type, "exc_value": exc_value, "frames": []}]
    return {"timestamp": "", "level": "error", "event": event, "error_detail": detail}


def _error_with_frame(event: str, exc_type: str, exc_value: str, file: str, lineno: int, func: str) -> dict:
    return {
        "timestamp": "", "level": "error", "event": event,
        "error_detail": [{
            "exc_type": exc_type, "exc_value": exc_value,
            "frames": [
                {"filename": "/site-packages/airflow/operators/python.py", "lineno": 10, "name": "_execute"},
                {"filename": file, "lineno": lineno, "name": func},
            ],
        }],
    }


# ---------------------------------------------------------------------------
# Shared Airflow-client mock
# ---------------------------------------------------------------------------

FAKE_DAGS = [
    "my_dag",
    "slow_dag",
    "healthy_dag",
]

FAKE_RUN_FAILED = {
    "dag_id": "my_dag",
    "run_id": "run__2026-01-01T00:00:00",
    "state": "failed",
    "start_date": "2026-01-01T00:00:00Z",
    "end_date": "2026-01-01T00:00:30Z",
    "duration": 30.0,
}

FAKE_RUN_SUCCESS = {
    "dag_id": "my_dag",
    "run_id": "run__2025-12-31T00:00:00",
    "state": "success",
    "start_date": "2025-12-31T00:00:00Z",
    "end_date": "2025-12-31T00:00:20Z",
    "duration": 20.0,
}

FAKE_TASK = {
    "task_id": "step_one",
    "state": "failed",
    "start_date": "2026-01-01T00:00:00Z",
    "end_date": "2026-01-01T00:00:30Z",
    "try_number": 1,
    "duration": 30.0,
}

FAKE_TASK_DETAIL = {
    "task_id": "step_one",
    "operator": "PythonOperator",
    "try_number": 1,
    "max_tries": 1,
    "start_date": "2026-01-01T00:00:00Z",
    "end_date": "2026-01-01T00:00:30Z",
    "duration": 30.0,
    "state": "failed",
}


@pytest.fixture(autouse=True)
def mock_ac(monkeypatch):
    monkeypatch.setattr("airflow_client.get_all_dag_ids", lambda force_refresh=False: list(FAKE_DAGS))
    monkeypatch.setattr("airflow_client.get_all_dags", lambda force_refresh=False: [{"dag_id": d, "is_paused": False} for d in FAKE_DAGS])
    monkeypatch.setattr("airflow_client.get_running_runs", lambda: [])
    monkeypatch.setattr("airflow_client.get_most_failing_dag", lambda hours=168: None)
    monkeypatch.setattr("airflow_client.get_all_dags_runs_summary", lambda start, end: {})
    monkeypatch.setattr("airflow_client.get_failed_runs", lambda hours=24: [])
    bot._dag_id_cache = []
    yield


# ---------------------------------------------------------------------------
# analysis.py unit tests
# ---------------------------------------------------------------------------

class TestNormalizeError:
    def test_masks_uuid(self):
        s = normalize_error("Error in task 3f2504e0-4f89-11d3-9a0c-0305e82c3301")
        assert "3f2504e0" not in s
        assert "<uuid>" in s

    def test_masks_numbers(self):
        s = normalize_error("exit code 137")
        assert "137" not in s
        assert "<N>" in s

    def test_masks_path(self):
        s = normalize_error("FileNotFoundError: /data/files/input.csv not found")
        assert "/data/files/input.csv" not in s
        assert "<path>" in s

    def test_same_error_normalizes_equal(self):
        a = normalize_error("KeyError: 'column_2024_01_01'")
        b = normalize_error("KeyError: 'column_2024_02_15'")
        assert a == b

    def test_different_errors_differ(self):
        a = normalize_error("ConnectionError: host-a refused")
        b = normalize_error("KeyError: missing_column")
        assert a != b


class TestClassifySpecial:
    def test_upstream_failed_state(self):
        result = classify_special("", state="upstream_failed")
        assert result is not None
        assert result[0] == "upstream_failed"

    def test_sigkill(self):
        result = classify_special("Process received SIGKILL")
        assert result is not None
        assert result[0] == "killed"

    def test_oom(self):
        result = classify_special("Out of Memory: Kill process 1234")
        assert result is not None
        assert result[0] == "killed"

    def test_zombie(self):
        result = classify_special("Detected as zombie: LocalTaskJob heartbeat missed")
        assert result is not None
        assert result[0] == "zombie"

    def test_task_timeout(self):
        result = classify_special("AirflowTaskTimeout: Timeout: Task exceeded 300s")
        assert result is not None
        assert result[0] == "task_timeout"

    def test_missing_connection(self):
        result = classify_special("The conn_id my_postgres isn't defined")
        assert result is not None
        assert result[0] == "missing_connection"

    def test_no_special(self):
        result = classify_special("KeyError: 'some_column'")
        assert result is None

    def test_empty_string(self):
        result = classify_special("")
        assert result is None


class TestExtractLastTracebackFrame:
    def test_structured_user_frame(self):
        log = [_error_with_frame(
            "Task failed", "ValueError", "bad value",
            "/home/airflow/dags/my_pipeline.py", 42, "process_data",
        )]
        frame = extract_last_traceback_frame(log)
        assert frame is not None
        assert "my_pipeline.py" in frame["file"]
        assert frame["lineno"] == 42
        assert frame["func"] == "process_data"

    def test_skips_site_packages(self):
        log = [{
            "level": "error", "event": "fail",
            "error_detail": [{
                "exc_type": "RuntimeError", "exc_value": "boom",
                "frames": [
                    {"filename": "/site-packages/airflow/x.py", "lineno": 1, "name": "run"},
                ],
            }],
        }]
        frame = extract_last_traceback_frame(log)
        # Falls back to last frame even if it's site-packages
        assert frame is not None

    def test_plain_text_fallback(self):
        log = [
            _plain('  File "/home/airflow/dags/etl.py", line 99, in extract'),
            _plain("    result = fetch(url)"),
            _error("ConnectionError: failed"),
        ]
        frame = extract_last_traceback_frame(log)
        assert frame is not None
        assert "etl.py" in frame["file"]
        assert frame["lineno"] == 99

    def test_no_traceback_returns_none(self):
        log = [_error("BashOperator exited with non-zero code")]
        frame = extract_last_traceback_frame(log)
        assert frame is None


class TestExtractContextLines:
    def test_returns_lines_before_error(self):
        log = [
            _plain("Starting task"),
            _plain("Connecting to DB"),
            _plain("Running query"),
            _error("Connection refused"),
        ]
        ctx = extract_context_lines(log, n=10)
        assert "Starting task" in ctx
        assert "Running query" in ctx
        assert len(ctx) == 3  # 3 lines before the error

    def test_respects_n_limit(self):
        log = [_plain(f"line {i}") for i in range(20)] + [_error("boom")]
        ctx = extract_context_lines(log, n=5)
        assert len(ctx) == 5

    def test_no_error_returns_empty(self):
        log = [_plain("all good"), _plain("still good")]
        ctx = extract_context_lines(log)
        assert ctx == []


class TestChecksTable:
    def test_all_categories_have_entries(self):
        for category in ("connection", "auth", "timeout", "missing", "unknown"):
            assert category in CHECKS_TABLE
            assert len(CHECKS_TABLE[category]) >= 2

    def test_all_special_types_have_entries(self):
        for special in ("upstream_failed", "killed", "zombie", "task_timeout", "missing_connection"):
            assert special in CHECKS_TABLE
            assert len(CHECKS_TABLE[special]) >= 1


# ---------------------------------------------------------------------------
# /why integration tests (mocked API)
# ---------------------------------------------------------------------------

class TestIntentWhy:

    def _setup(self, monkeypatch, log_lines, task_state="failed", dag_run_state="failed"):
        """Wire up mocks for a DAG with one failed task."""
        task = dict(FAKE_TASK, state=task_state)
        monkeypatch.setattr("airflow_client.get_dag_status", lambda dag_id: dict(FAKE_RUN_FAILED, state=dag_run_state))
        monkeypatch.setattr("airflow_client.get_all_task_instances", lambda dag_id, run_id: [task])
        monkeypatch.setattr("airflow_client.get_failed_tasks", lambda dag_id, run_id: [task] if task_state == "failed" else [])
        monkeypatch.setattr("airflow_client.get_task_instance_detail", lambda dag_id, run_id, task_id: FAKE_TASK_DETAIL)
        monkeypatch.setattr("airflow_client.get_task_log", lambda *a, **kw: log_lines)
        monkeypatch.setattr("airflow_client.get_dag_runs_in_range", lambda *a, **kw: [FAKE_RUN_SUCCESS])

    def test_connection_error(self, monkeypatch):
        log = [
            _plain("Connecting to postgres"),
            _error("ConnectionError: Connection refused to db-host:5432"),
        ]
        self._setup(monkeypatch, log)
        reply = bot.answer("/why", selected_dag="my_dag")
        assert "my_dag" in reply
        assert "**Scope:**" in reply
        assert "connection" in reply.lower()
        assert "What to check" in reply
        assert "not a verified diagnosis" in reply

    def test_sigkill_special_ending(self, monkeypatch):
        log = [_error("Process received SIGKILL — out of memory")]
        self._setup(monkeypatch, log)
        reply = bot.answer("/why", selected_dag="my_dag")
        assert "killed" in reply.lower()
        assert "not a verified diagnosis" in reply

    def test_zombie_special_ending(self, monkeypatch):
        log = [_error("LocalTaskJob heartbeat missed, task found as zombie")]
        self._setup(monkeypatch, log)
        reply = bot.answer("/why", selected_dag="my_dag")
        assert "zombie" in reply.lower()
        assert "not a verified diagnosis" in reply

    def test_task_timeout_special_ending(self, monkeypatch):
        log = [_error("AirflowTaskTimeout: Timeout: Task exceeded execution_timeout")]
        self._setup(monkeypatch, log)
        reply = bot.answer("/why", selected_dag="my_dag")
        assert "task_timeout" in reply.lower()
        assert "not a verified diagnosis" in reply

    def test_missing_connection_special_ending(self, monkeypatch):
        log = [_error("The conn_id my_postgres isn't defined")]
        self._setup(monkeypatch, log)
        reply = bot.answer("/why", selected_dag="my_dag")
        assert "missing_connection" in reply.lower()
        assert "Admin" in reply or "conn_id" in reply
        assert "not a verified diagnosis" in reply

    def test_upstream_failed_chain(self, monkeypatch):
        """upstream_failed task should name the root failed task."""
        root_task = dict(FAKE_TASK, task_id="root_step", state="failed")
        victim_task = dict(FAKE_TASK, task_id="downstream_step", state="upstream_failed")
        monkeypatch.setattr("airflow_client.get_dag_status", lambda dag_id: FAKE_RUN_FAILED)
        monkeypatch.setattr("airflow_client.get_all_task_instances", lambda dag_id, run_id: [root_task, victim_task])
        monkeypatch.setattr("airflow_client.get_failed_tasks", lambda dag_id, run_id: [root_task])
        monkeypatch.setattr("airflow_client.get_task_instance_detail", lambda *a: FAKE_TASK_DETAIL)
        monkeypatch.setattr("airflow_client.get_task_log", lambda *a, **kw: [
            _error("RuntimeError: unexpected data shape"),
        ])
        monkeypatch.setattr("airflow_client.get_dag_runs_in_range", lambda *a, **kw: [])
        reply = bot.answer("/why", selected_dag="my_dag")
        assert "root_step" in reply        # names the root failure
        assert "downstream_step" in reply  # mentions the upstream_failed task
        assert "not a verified diagnosis" in reply

    def test_unknown_error(self, monkeypatch):
        log = [_error("Some completely unrecognised error message zzz-custom")]
        self._setup(monkeypatch, log)
        reply = bot.answer("/why", selected_dag="my_dag")
        assert "unknown" in reply.lower()
        assert "not a verified diagnosis" in reply

    def test_missing_log(self, monkeypatch):
        """When log is empty (file not found) the reply should say so and not crash."""
        self._setup(monkeypatch, log_lines=[])
        reply = bot.answer("/why", selected_dag="my_dag")
        assert "log" in reply.lower()     # mentions missing log
        assert "not a verified diagnosis" in reply

    def test_repeated_error_shows_history(self, monkeypatch):
        """When the same error appeared multiple times, history is shown."""
        log = [_error("ConnectionError: Connection refused")]
        self._setup(monkeypatch, log)
        # Simulate three prior runs with the same error
        prior_run = dict(FAKE_RUN_FAILED, run_id="run__prior")
        monkeypatch.setattr(
            "airflow_client.get_dag_runs_in_range",
            lambda *a, **kw: [prior_run, prior_run, prior_run, FAKE_RUN_SUCCESS],
        )
        reply = bot.answer("/why", selected_dag="my_dag")
        assert "history" in reply.lower() or "time" in reply.lower()
        assert "not a verified diagnosis" in reply

    def test_no_dag_selected_shows_error(self, monkeypatch):
        reply = bot.answer("/why", selected_dag=None)
        assert "⚠️" in reply
        assert "not a verified diagnosis" not in reply

    def test_dag_not_failed_shows_ok(self, monkeypatch):
        monkeypatch.setattr(
            "airflow_client.get_dag_status",
            lambda dag_id: dict(FAKE_RUN_FAILED, state="success"),
        )
        reply = bot.answer("/why", selected_dag="my_dag")
        assert "✅" in reply or "did not fail" in reply.lower()

    def test_scope_line_present(self, monkeypatch):
        log = [_error("ConnectionError: refused")]
        self._setup(monkeypatch, log)
        reply = bot.answer("/why", selected_dag="my_dag")
        assert "**Scope:**" in reply

    def test_operator_in_reply(self, monkeypatch):
        log = [_error("ValueError: bad value")]
        self._setup(monkeypatch, log)
        reply = bot.answer("/why", selected_dag="my_dag")
        assert "PythonOperator" in reply

    def test_free_text_why_routes_correctly(self, monkeypatch):
        log = [_error("ConnectionError: refused")]
        self._setup(monkeypatch, log)
        reply = bot.answer("Why did my_dag fail?")
        assert "my_dag" in reply
        assert "**Scope:**" in reply


class TestIntentWhyToday:

    def _setup(self, monkeypatch, runs_and_logs):
        """runs_and_logs: list of (run_dict, task_dict, log_lines)"""
        all_failed_runs = [r for r, _, _ in runs_and_logs]

        def _failed_tasks(dag_id, run_id):
            for r, t, _ in runs_and_logs:
                if r["run_id"] == run_id:
                    return [t]
            return []

        def _task_log(dag_id, run_id, task_id, attempt=1):
            for r, _, logs in runs_and_logs:
                if r["run_id"] == run_id:
                    return logs
            return []

        monkeypatch.setattr("airflow_client.get_failed_runs", lambda hours=24: all_failed_runs)
        monkeypatch.setattr("airflow_client.get_failed_tasks", _failed_tasks)
        monkeypatch.setattr("airflow_client.get_task_log", _task_log)

    def test_groups_by_category(self, monkeypatch):
        runs = [
            (
                dict(FAKE_RUN_FAILED, run_id="r1", dag_id="dag_a"),
                dict(FAKE_TASK, dag_id="dag_a"),
                [_error("ConnectionError: refused")],
            ),
            (
                dict(FAKE_RUN_FAILED, run_id="r2", dag_id="dag_b"),
                dict(FAKE_TASK, dag_id="dag_b"),
                [_error("KeyError: 'missing_col'")],
            ),
        ]
        self._setup(monkeypatch, runs)
        reply = bot.answer("/why-today")
        assert "**Scope:**" in reply
        assert "all DAGs" in reply
        assert "connection" in reply.lower()
        assert "missing" in reply.lower()

    def test_no_failures_today(self, monkeypatch):
        monkeypatch.setattr("airflow_client.get_failed_runs", lambda hours=24: [])
        reply = bot.answer("/why-today")
        assert "✅" in reply or "no failure" in reply.lower()

    def test_scope_line_all_dags(self, monkeypatch):
        monkeypatch.setattr("airflow_client.get_failed_runs", lambda hours=24: [])
        reply = bot.answer("/why-today")
        assert "**Scope:**" in reply
        assert "all DAGs" in reply
