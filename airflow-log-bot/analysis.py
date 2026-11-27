"""
analysis.py — log analysis layer.

Public functions
----------------
  extract_key_error(log_lines) -> str
      Most informative error string from a task log.

  classify(error_text) -> (category, meaning)
      Category + plain-English explanation.

  classify_special(error_text, state) -> (type, explanation) | None
      Special Airflow endings (upstream_failed, SIGKILL, zombie, etc.).

  extract_last_traceback_frame(log_lines) -> dict | None
      Last user-code frame: {file, lineno, func}.

  extract_context_lines(log_lines, n) -> list[str]
      Up to n log lines preceding the first error entry.

  normalize_error(error_text) -> str
      Mask numbers/UUIDs/paths for history deduplication.

  analyse_task_log(log_lines) -> dict
      All of the above in one call.

Categories (fixed vocabulary, in match priority order):
  connection  — could not reach a service
  timeout     — task ran too long
  auth        — credentials or permissions problem
  missing     — expected data, key, or file was absent
  unknown     — catch-all

Special endings (detected before category classification):
  upstream_failed    — task skipped because an upstream task failed
  killed             — SIGKILL / OOM
  zombie             — heartbeat / zombie timeout
  task_timeout       — execution_timeout hit
  missing_connection — Airflow conn_id not configured
"""

import re

# ---------------------------------------------------------------------------
# Error extraction
# ---------------------------------------------------------------------------

def extract_key_error(log_lines: list[dict]) -> str:
    """
    Return the single most informative error string from a task log.

    Strategy (in preference order):
      1. Structured error_detail (Airflow 3 JSON logs) — exc_type + exc_value.
      2. First error-level event string.
      3. Empty string if no errors found.
    """
    fallback_event = ""

    for line in log_lines:
        if line.get("level") != "error":
            continue

        detail = line.get("error_detail", [])
        if detail:
            exc = detail[0]
            exc_type = exc.get("exc_type", "")
            exc_value = exc.get("exc_value", "")
            if exc_type or exc_value:
                return f"{exc_type}: {exc_value}" if exc_type else exc_value

        if not fallback_event:
            fallback_event = line.get("event", "")

    return fallback_event


# ---------------------------------------------------------------------------
# Classification rules
# ---------------------------------------------------------------------------

# Each rule: (compiled_regex, category, plain_meaning).
# Tested in order; first match wins.
# To add a rule: append a tuple here — no other code change needed.

_RULES: list[tuple[re.Pattern, str, str]] = [
    (
        re.compile(
            r"Connection refused|NewConnectionError|Max retries exceeded"
            r"|ConnectionError|OperationalError.*HTTP|ECONNREFUSED",
            re.IGNORECASE,
        ),
        "connection",
        "Could not reach a service — check that the target host is running and reachable.",
    ),
    (
        re.compile(
            r"AirflowTaskTimeout|TaskDeferred.*timeout|timed out|TimeoutError"
            r"|execution_timeout|Process timed out",
            re.IGNORECASE,
        ),
        "timeout",
        "The task ran longer than its time limit. Consider raising execution_timeout or optimising the query.",
    ),
    (
        re.compile(
            r"401|403|Authentication failed|Permission denied"
            r"|Invalid credentials|Unauthorized|Forbidden",
            re.IGNORECASE,
        ),
        "auth",
        "Authentication or permissions problem — check credentials and access rights.",
    ),
    (
        re.compile(
            r"KeyError|FileNotFoundError|No such file or directory"
            r"|ModuleNotFoundError|ImportError|AttributeError.*NoneType"
            r"|NoneType.*has no attribute",
            re.IGNORECASE,
        ),
        "missing",
        "Expected data, file, or configuration key was not found.",
    ),
    (
        re.compile(r"non-zero exit code|exit code [1-9]", re.IGNORECASE),
        "unknown",
        "A shell command exited with a non-zero status code — check the task log for the command output.",
    ),
]

_UNKNOWN_MEANING = "Unrecognised error type — read the full task log for details."


def classify(error_text: str) -> tuple[str, str]:
    """Match error_text against the ordered rule list. Returns (category, meaning)."""
    if not error_text:
        return "unknown", _UNKNOWN_MEANING

    for pattern, category, meaning in _RULES:
        if pattern.search(error_text):
            return category, meaning

    return "unknown", _UNKNOWN_MEANING


# ---------------------------------------------------------------------------
# What to check — per-category suggestion table
#
# This is the single place to extend remediation hints.  Each key is a
# category name (or special-ending type); each value is a list of plain-
# English checks.  To add a hint: append a string to the right list.
# To add a new category: add a new key.  No other code changes needed.
# ---------------------------------------------------------------------------

CHECKS_TABLE: dict[str, list[str]] = {
    "connection": [
        "Is the target service running and reachable from the Airflow worker?",
        "Is the host name and port correct in the Airflow connection (Admin → Connections)?",
        "Is the connection ID (`conn_id`) configured and not misspelled?",
        "Are there network or firewall rules blocking the connection?",
    ],
    "auth": [
        "Have credentials or passwords changed recently?",
        "Does the service account have the required permissions?",
        "Has an API key or token expired?",
        "Check Admin → Connections for the correct username and password.",
    ],
    "timeout": [
        "Is the data source slow or returning a large result set?",
        "Are there database locks or long-running queries upstream?",
        "Consider raising `execution_timeout` on this task.",
        "Check if the source system is under unusual load.",
    ],
    "missing": [
        "Has a file, table, or column been renamed or deleted?",
        "Is the upstream data delivery delayed?",
        "Check that the expected file or table exists before this task runs.",
        "Are there Python package dependencies missing in the worker environment?",
    ],
    "unknown": [
        "Read the full task log for the raw error output.",
        "Check if the worker ran out of memory (look for SIGKILL or OOM in logs).",
        "Re-run the task manually to see if the error is transient.",
    ],
    # Special endings
    "upstream_failed": [
        "Find the root failed task (marked ❌ failed, not upstream_failed) and fix it first.",
        "Re-run the DAG from the failed task once the root cause is resolved.",
    ],
    "killed": [
        "Check worker memory usage — OOM kills leave no Python traceback.",
        "Consider reducing the task's data volume or running it on a larger instance.",
        "Look for 'Killed' or 'Out of memory' in the system journal (`journalctl`).",
    ],
    "zombie": [
        "The worker process disappeared without telling Airflow — check worker health.",
        "Look for network partitions or worker restarts during the task run.",
        "Increase `scheduler.zombie_detection_interval` if workers are legitimately slow to heartbeat.",
    ],
    "task_timeout": [
        "Raise `execution_timeout` on the task if the runtime is expected to be long.",
        "Profile the query or operation to find where time is spent.",
        "Consider breaking the task into smaller chunks.",
    ],
    "missing_connection": [
        "Open Admin → Connections in the Airflow UI and add the missing connection ID.",
        "Check the `conn_id` spelling in the DAG code against the name in Connections.",
        "Make sure the connection was not accidentally deleted or renamed.",
    ],
}


# ---------------------------------------------------------------------------
# Special ending detection
# ---------------------------------------------------------------------------

# Each entry: (compiled_regex, type_label, explanation).
# Tested in order against the error text; first match wins.
# state="upstream_failed" is checked before the regex list.

_SPECIAL_PATTERNS: list[tuple[re.Pattern, str, str]] = [
    (
        re.compile(r"SIGKILL|Killed|Out of [Mm]emory|MemoryError|OOM [Kk]iller", re.IGNORECASE),
        "killed",
        "The process was forcibly killed, most likely because it ran out of memory (OOM). "
        "There is usually no Python traceback — the kernel killed it at the OS level.",
    ),
    (
        re.compile(
            r"heartbeat|zombie|LocalTaskJob.*missed|DagRun.*zombie|found as zombie",
            re.IGNORECASE,
        ),
        "zombie",
        "The task was marked as a zombie because its worker stopped sending heartbeats to the "
        "Airflow scheduler. The worker may have crashed, been restarted, or lost network access.",
    ),
    (
        re.compile(
            r"AirflowTaskTimeout|AirflowSensorTimeout|execution_timeout|Timeout: Task",
            re.IGNORECASE,
        ),
        "task_timeout",
        "The task exceeded its `execution_timeout` and was killed by Airflow's task runner.",
    ),
    (
        re.compile(
            r"The conn_id\s+\S+\s+isn.t defined"
            r"|conn_id.*is not defined"
            r"|connection.*does not exist"
            r"|does not exist.*connection",
            re.IGNORECASE,
        ),
        "missing_connection",
        "An Airflow Connection ID referenced in this task has not been configured. "
        "Add it in Admin → Connections.",
    ),
]


def classify_special(error_text: str, state: str = "") -> tuple[str, str] | None:
    """
    Return (type, explanation) if a special Airflow ending is detected, else None.

    Checked before the normal category classification; callers should call
    this first and fall through to classify() only when it returns None.
    """
    if state == "upstream_failed":
        return (
            "upstream_failed",
            "This task was not executed because a task it depends on failed. "
            "Find the root failed task (state=failed, not upstream_failed) and fix it.",
        )
    for pattern, label, explanation in _SPECIAL_PATTERNS:
        if pattern.search(error_text):
            return label, explanation
    return None


# ---------------------------------------------------------------------------
# Traceback frame extraction
# ---------------------------------------------------------------------------

def extract_last_traceback_frame(log_lines: list[dict]) -> dict | None:
    """
    Return the last user-code frame from a traceback.

    Tries structured error_detail (Airflow 3) first, then falls back to
    scanning plain-text 'File "...", line N' patterns.

    Returns {file, lineno, func} or None.
    """
    # Structured path (Airflow 3 JSON logs)
    for line in reversed(log_lines):
        detail = line.get("error_detail", [])
        if not detail:
            continue
        for exc in detail:
            frames = exc.get("frames", [])
            if not frames:
                continue
            # Prefer last user-code frame (not site-packages or airflow internals)
            for frame in reversed(frames):
                filename = frame.get("filename", "")
                if "site-packages" not in filename and "/airflow/" not in filename:
                    return {
                        "file": filename,
                        "lineno": frame.get("lineno"),
                        "func": frame.get("name", ""),
                    }
            # Fallback: last frame regardless
            f = frames[-1]
            return {
                "file": f.get("filename", ""),
                "lineno": f.get("lineno"),
                "func": f.get("name", ""),
            }

    # Plain-text path: scan for 'File "...", line N'
    for line in reversed(log_lines):
        m = re.search(r'File "([^"]+)", line (\d+)(?:, in (\S+))?', line.get("event", ""))
        if m:
            return {
                "file": m.group(1),
                "lineno": int(m.group(2)),
                "func": m.group(3) or "",
            }

    return None


# ---------------------------------------------------------------------------
# Context lines
# ---------------------------------------------------------------------------

def extract_context_lines(log_lines: list[dict], n: int = 15) -> list[str]:
    """
    Return up to n log lines (plain text) immediately before the first error entry.

    Useful for showing what the task was doing just before it crashed.
    """
    error_idx = None
    for i, line in enumerate(log_lines):
        if line.get("level") == "error":
            error_idx = i
            break
    if error_idx is None:
        return []
    start = max(0, error_idx - n)
    return [line.get("event", "") for line in log_lines[start:error_idx]]


# ---------------------------------------------------------------------------
# Error normalization (for history deduplication)
# ---------------------------------------------------------------------------

_NORM_UUID = re.compile(
    r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.IGNORECASE
)
_NORM_PATH = re.compile(r"(?<!['\"])(/[^\s,;]+)")
_NORM_NUM  = re.compile(r"\b\d+\b")
_NORM_STR  = re.compile(r"'[^']{3,}'|\"[^\"]{3,}\"")


def normalize_error(error_text: str) -> str:
    """
    Mask UUIDs, paths, numbers, and quoted strings so the same logical
    error from different runs compares as equal.

    Used for history deduplication — two error strings are "the same error"
    if their normalized forms match.
    """
    s = _NORM_UUID.sub("<uuid>", error_text)
    s = _NORM_PATH.sub("<path>", s)
    s = _NORM_STR.sub("<id>", s)
    s = _NORM_NUM.sub("<N>", s)
    return s.strip()


# ---------------------------------------------------------------------------
# Convenience: analyse a full task log in one call
# ---------------------------------------------------------------------------

def analyse_task_log(log_lines: list[dict]) -> dict:
    """
    Extract the key error, classify it, and gather supporting detail.

    Returns:
        {
          "error_text":    str,         # extracted error string (may be empty)
          "category":      str,         # connection | timeout | auth | missing | unknown
          "meaning":       str,         # plain-English explanation
          "special":       tuple|None,  # (type, explanation) for special endings
          "last_frame":    dict|None,   # {file, lineno, func}
          "context_lines": list[str],   # lines before the error (redacted by caller)
          "checks":        list[str],   # what to check for this category/special
        }

    Existing callers that only use error_text/category/meaning are unaffected.
    """
    error_text = extract_key_error(log_lines)
    special = classify_special(error_text)
    category, meaning = classify(error_text)
    last_frame = extract_last_traceback_frame(log_lines)
    context_lines = extract_context_lines(log_lines)

    # Checks come from the special type if present, else from the category
    checks_key = special[0] if special else category
    checks = CHECKS_TABLE.get(checks_key, CHECKS_TABLE["unknown"])

    return {
        "error_text": error_text,
        "category": category,
        "meaning": meaning,
        "special": special,
        "last_frame": last_frame,
        "context_lines": context_lines,
        "checks": checks,
    }
