"""
analysis.py — log analysis layer.

Two public functions:

  extract_key_error(log_lines) -> str
      Takes a task log (list of JSON dicts from airflow_client.get_task_log)
      and returns a single string that best describes why the task failed.

  classify(error_text) -> (category, meaning)
      Takes that string and returns a category + plain-English explanation.
      The rules are a plain list — an ML model or LLM could replace this
      function entirely without touching anything else in the codebase.

Categories (fixed vocabulary, in match priority order):
  connection  — could not reach a service
  timeout     — task ran too long
  auth        — credentials or permissions problem
  missing     — expected data, key, or file was absent
  unknown     — catch-all
"""

import re

# ---------------------------------------------------------------------------
# Error extraction
# ---------------------------------------------------------------------------

def extract_key_error(log_lines: list[dict]) -> str:
    """
    Return the single most informative error string from a task log.

    Strategy (in preference order):
      1. Find the "Task failed with exception" entry that has structured
         error_detail — use exc_type + exc_value from the first exception.
      2. Fall back to any error-level event string.
      3. Return empty string if the log has no errors.

    WHY structured error_detail first?
      Airflow 3 writes the full exception chain into error_detail as JSON.
      That gives us the actual Python exception type and message, which is
      much more useful for classification than the generic event string.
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

        # Keep the first plain error event as a fallback
        if not fallback_event:
            fallback_event = line.get("event", "")

    return fallback_event


# ---------------------------------------------------------------------------
# Classification rules
# ---------------------------------------------------------------------------

# Each rule is (compiled_regex, category, plain_meaning).
# Rules are tested in order; the first match wins.
# Adding a new rule = appending one tuple here.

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
    """
    Match error_text against the ordered rule list.

    Returns (category, plain_meaning).
    Category is one of: connection, timeout, auth, missing, unknown.

    This function is intentionally stateless and side-effect-free so it
    can be swapped for an ML model or LLM call without changing callers.
    """
    if not error_text:
        return "unknown", _UNKNOWN_MEANING

    for pattern, category, meaning in _RULES:
        if pattern.search(error_text):
            return category, meaning

    return "unknown", _UNKNOWN_MEANING


# ---------------------------------------------------------------------------
# Convenience: analyse a full task log in one call
# ---------------------------------------------------------------------------

def analyse_task_log(log_lines: list[dict]) -> dict:
    """
    Extract the key error and classify it in one call.

    Returns:
        {
          "error_text": str,       # the extracted error string
          "category":   str,       # one of the five categories
          "meaning":    str,       # plain-English explanation
        }
    """
    error_text = extract_key_error(log_lines)
    category, meaning = classify(error_text)
    return {
        "error_text": error_text,
        "category": category,
        "meaning": meaning,
    }
