"""
airflow_client.py — the ONLY file that talks to Airflow.

Supports both Airflow 2.x (Basic Auth, /api/v1, plain-text logs) and
Airflow 3.x (JWT, /api/v2, JSON-line logs).  The right auth and API path
are auto-detected on the first request via _detect().

Log reading goes directly to disk (not through the API) to get the
structured error_detail JSON that Airflow 3 writes but the API throws away.
For Airflow 2 plain-text logs, each line is wrapped in a minimal dict so
analysis.py sees the same shape in both cases.
"""

import base64
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
from dotenv import load_dotenv

from config import AIRFLOW_URL, AIRFLOW_USER, AIRFLOW_PASSWORD, LOG_DIR, DAG_CACHE_TTL

# ---------------------------------------------------------------------------
# Version / auth detection
# ---------------------------------------------------------------------------
# Filled once by _detect(); callers never need to touch these.

_api_base: str = ""          # "/api/v2" (Airflow 3) or "/api/v1" (Airflow 2)
_auth_type: str = ""         # "jwt" or "basic"
_airflow_version: str = ""   # e.g. "3.3.1" or "2.10.0"
_log_format: str = ""        # "json" or "text"


def _detect() -> None:
    """
    Detect the Airflow version, API path and auth type on the first call.

    Strategy:
      1. Try Airflow 3: POST /auth/token for a JWT.
         If that works, use /api/v2 with Bearer tokens.
      2. Try Airflow 2: GET /api/v1/version with HTTP Basic Auth.
         If that works, use /api/v1 with Basic Auth.
      3. If both fail, raise RuntimeError with a clear message.
    """
    global _api_base, _auth_type, _airflow_version, _log_format

    # --- Airflow 3 (JWT + /api/v2) ---
    try:
        resp = requests.post(
            f"{AIRFLOW_URL}/auth/token",
            json={"username": AIRFLOW_USER, "password": AIRFLOW_PASSWORD},
            timeout=10,
        )
        if resp.status_code in (200, 201):
            _api_base = "/api/v2"
            _auth_type = "jwt"
            _log_format = "json"
            # Grab version string from /api/v2/version
            try:
                v = requests.get(
                    f"{AIRFLOW_URL}/api/v2/version",
                    headers={"Authorization": f"Bearer {resp.json()['access_token']}"},
                    timeout=10,
                )
                _airflow_version = v.json().get("version", "3.x")
            except Exception:
                _airflow_version = "3.x"
            return
    except requests.exceptions.ConnectionError:
        raise RuntimeError(
            f"Cannot connect to Airflow at {AIRFLOW_URL}. "
            "Is Airflow running? Check AIRFLOW_URL in .env."
        )

    # --- Airflow 2 (Basic Auth + /api/v1) ---
    try:
        resp = requests.get(
            f"{AIRFLOW_URL}/api/v1/version",
            auth=(AIRFLOW_USER, AIRFLOW_PASSWORD),
            timeout=10,
        )
        if resp.status_code == 200:
            _api_base = "/api/v1"
            _auth_type = "basic"
            _log_format = "text"
            _airflow_version = resp.json().get("version", "2.x")
            return
    except Exception:
        pass

    raise RuntimeError(
        f"Could not authenticate with Airflow at {AIRFLOW_URL}. "
        "Check AIRFLOW_USER and AIRFLOW_PASSWORD in .env."
    )


def detect_airflow_version() -> dict:
    """
    Public entry point used by check.py.

    Returns:
        {version, api_base, auth_type, log_format}
    """
    _ensure_detected()
    return {
        "version": _airflow_version,
        "api_base": _api_base,
        "auth_type": _auth_type,
        "log_format": _log_format,
    }


def _ensure_detected() -> None:
    """Run detection once; subsequent calls are instant."""
    if not _api_base:
        _detect()


# ---------------------------------------------------------------------------
# Auth — Airflow 3.x issues a JWT (24-hour lifetime).
# We cache it in memory and refresh it when it expires.
# ---------------------------------------------------------------------------

_token: str = ""
_token_expires_at: float = 0.0


def _get_token() -> str:
    global _token, _token_expires_at
    if time.time() < _token_expires_at - 60:
        return _token

    resp = requests.post(
        f"{AIRFLOW_URL}/auth/token",
        json={"username": AIRFLOW_USER, "password": AIRFLOW_PASSWORD},
        timeout=10,
    )
    resp.raise_for_status()
    _token = resp.json()["access_token"]

    # Decode expiry from the JWT payload (middle segment, base64-encoded JSON)
    payload_b64 = _token.split(".")[1]
    payload_b64 += "=" * (-len(payload_b64) % 4)
    payload = json.loads(base64.b64decode(payload_b64))
    _token_expires_at = float(payload["exp"])
    return _token


def _headers() -> dict:
    if _auth_type == "jwt":
        return {"Authorization": f"Bearer {_get_token()}"}
    return {}   # Basic auth is passed separately via auth= kwarg


def _auth_kwargs() -> dict:
    """Return the right auth kwargs for requests calls."""
    if _auth_type == "basic":
        return {"auth": (AIRFLOW_USER, AIRFLOW_PASSWORD)}
    return {}


# ---------------------------------------------------------------------------
# Core HTTP helper
# ---------------------------------------------------------------------------

def _get(path: str, params: dict | None = None) -> dict:
    """Make a GET request to the Airflow REST API. Raises RuntimeError on errors."""
    _ensure_detected()
    url = f"{AIRFLOW_URL}{_api_base}{path}"
    try:
        resp = requests.get(
            url,
            headers=_headers(),
            params=params,
            timeout=15,
            **_auth_kwargs(),
        )
        resp.raise_for_status()
        return resp.json()
    except requests.exceptions.ConnectionError:
        raise RuntimeError(f"Airflow is not reachable at {AIRFLOW_URL}")
    except requests.exceptions.HTTPError as e:
        raise RuntimeError(f"Airflow API error {e.response.status_code}: {e.response.text[:200]}")


# ---------------------------------------------------------------------------
# DAG list cache
# ---------------------------------------------------------------------------

_dag_cache: list[dict] = []          # full DAG objects from /dags
_dag_cache_at: float = 0.0           # Unix timestamp of last fetch


def _refresh_dag_cache(force: bool = False) -> None:
    global _dag_cache, _dag_cache_at
    if not force and time.time() - _dag_cache_at < DAG_CACHE_TTL:
        return

    result: list[dict] = []
    offset = 0
    limit = 100
    while True:
        data = _get("/dags", params={"limit": limit, "offset": offset})
        result.extend(data.get("dags", []))
        if len(result) >= data.get("total_entries", 0):
            break
        offset += limit

    _dag_cache = result
    _dag_cache_at = time.time()


def get_all_dag_ids(force_refresh: bool = False) -> list[str]:
    """Return every DAG id known to Airflow (paused or not). Cached for DAG_CACHE_TTL seconds."""
    _refresh_dag_cache(force=force_refresh)
    return [d["dag_id"] for d in _dag_cache]


def get_all_dags(force_refresh: bool = False) -> list[dict]:
    """
    Return full DAG objects from Airflow, cached.

    Each dict includes: dag_id, is_paused, tags, timetable_summary, last_parsed_time.
    Note: last run state/time is NOT included here — call get_dag_status() per DAG for that.
    """
    _refresh_dag_cache(force=force_refresh)
    return list(_dag_cache)


# ---------------------------------------------------------------------------
# DAG run queries
# ---------------------------------------------------------------------------

def get_dag_status(dag_id: str) -> dict | None:
    """
    Return the latest run for a DAG, or None if there are no runs.

    Returns: {dag_id, state, run_id, start_date, end_date, duration}
    """
    # Airflow 3 uses dagRuns, Airflow 2 uses dag_runs (same path, different field name in response)
    path = f"/dags/{dag_id}/dagRuns"
    data = _get(path, params={"limit": 1, "order_by": "-start_date"})
    # Airflow 3 → dag_runs key; Airflow 2 → dag_runs key (same, luckily)
    runs = data.get("dag_runs", [])
    if not runs:
        return None
    r = runs[0]
    run_id_key = "dag_run_id" if "dag_run_id" in r else "run_id"
    return {
        "dag_id": dag_id,
        "state": r["state"],
        "run_id": r[run_id_key],
        "start_date": r.get("start_date"),
        "end_date": r.get("end_date"),
        "duration": r.get("duration"),
    }


def get_failed_runs(hours: int = 24) -> list[dict]:
    """
    Return all failed DAG runs that started within the last `hours` hours, across all DAGs.

    Uses server-side start_date_gte filtering to avoid downloading all history.
    Each entry: {dag_id, run_id, start_date, end_date, duration}
    """
    cutoff_dt = datetime.now(timezone.utc).timestamp() - hours * 3600
    cutoff_iso = datetime.fromtimestamp(cutoff_dt, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    result = []
    for dag_id in get_all_dag_ids():
        offset = 0
        while True:
            params = {
                "limit": 50,
                "offset": offset,
                "order_by": "-start_date",
                "state": "failed",
            }
            # Server-side date filter (supported in both Airflow 2 and 3)
            if _api_base == "/api/v2":
                params["start_date_gte"] = cutoff_iso
            else:
                params["start_date_gte"] = cutoff_iso

            data = _get(f"/dags/{dag_id}/dagRuns", params=params)
            runs = data.get("dag_runs", [])
            if not runs:
                break

            for r in runs:
                run_id_key = "dag_run_id" if "dag_run_id" in r else "run_id"
                result.append({
                    "dag_id": dag_id,
                    "run_id": r[run_id_key],
                    "start_date": r.get("start_date"),
                    "end_date": r.get("end_date"),
                    "duration": r.get("duration"),
                })

            if len(runs) < 50:
                break
            offset += 50

    return result


def get_dag_runs_in_range(
    dag_id: str,
    start_dt: datetime,
    end_dt: datetime | None = None,
) -> list[dict]:
    """
    Return all DAG runs for one DAG within a time range, all states.

    start_dt and end_dt must be timezone-aware datetimes.
    Returns each run as: {run_id, state, start_date, end_date, duration}
    """
    params: dict = {
        "limit": 100,
        "order_by": "-start_date",
        "start_date_gte": start_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    if end_dt:
        params["start_date_lte"] = end_dt.strftime("%Y-%m-%dT%H:%M:%SZ")

    result = []
    offset = 0
    while True:
        params["offset"] = offset
        data = _get(f"/dags/{dag_id}/dagRuns", params=params)
        runs = data.get("dag_runs", [])
        result.extend(runs)
        if len(result) >= data.get("total_entries", 0) or len(runs) < 100:
            break
        offset += 100

    out = []
    for r in result:
        run_id_key = "dag_run_id" if "dag_run_id" in r else "run_id"
        out.append({
            "run_id": r[run_id_key],
            "state": r["state"],
            "start_date": r.get("start_date"),
            "end_date": r.get("end_date"),
            "duration": r.get("duration"),
        })
    return out


def get_task_instance_detail(dag_id: str, run_id: str, task_id: str) -> dict | None:
    """
    Return full detail for one task instance including operator type and max_tries.

    Used by /why to show operator + try N of M in the explanation header.
    Returns None if the task instance is not found.
    """
    data = _get(f"/dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}")
    if not data or "task_id" not in data:
        return None
    return {
        "task_id": data.get("task_id", task_id),
        "operator": data.get("operator", ""),
        "try_number": data.get("try_number", 1),
        "max_tries": data.get("max_tries", 0),
        "start_date": data.get("start_date"),
        "end_date": data.get("end_date"),
        "duration": data.get("duration"),
        "state": data.get("state", ""),
    }


def get_failed_tasks(dag_id: str, run_id: str) -> list[dict]:
    """
    Return all failed task instances for a specific DAG run.

    Each entry: {task_id, state, start_date, end_date, try_number, duration}
    """
    data = _get(f"/dags/{dag_id}/dagRuns/{run_id}/taskInstances")
    return [
        {
            "task_id": ti["task_id"],
            "state": ti["state"],
            "start_date": ti.get("start_date"),
            "end_date": ti.get("end_date"),
            "try_number": ti.get("try_number", 1),
            "duration": ti.get("duration"),
        }
        for ti in data.get("task_instances", [])
        if ti["state"] == "failed"
    ]


def get_all_task_instances(dag_id: str, run_id: str) -> list[dict]:
    """
    Return ALL task instances for a specific DAG run (all states).

    Each entry: {task_id, state, start_date, end_date, try_number, duration}
    Used by the report feature to show per-task durations.
    """
    data = _get(f"/dags/{dag_id}/dagRuns/{run_id}/taskInstances")
    return [
        {
            "task_id": ti["task_id"],
            "state": ti["state"],
            "start_date": ti.get("start_date"),
            "end_date": ti.get("end_date"),
            "try_number": ti.get("try_number", 1),
            "duration": ti.get("duration"),
        }
        for ti in data.get("task_instances", [])
    ]


def get_all_dags_runs_summary(start_dt: datetime, end_dt: datetime) -> dict[str, list[dict]]:
    """
    For every DAG, fetch runs in the given time range (all states).

    Returns {dag_id: [runs...]} for DAGs that had at least one run.

    WHY this is N API calls: Airflow has no cross-DAG runs endpoint, so we
    query each DAG separately. With many DAGs this can be slow; server-side
    start_date_gte filtering keeps each call small.
    """
    result = {}
    for dag_id in get_all_dag_ids():
        runs = get_dag_runs_in_range(dag_id, start_dt, end_dt)
        if runs:
            result[dag_id] = runs
    return result


def get_most_failing_dag(hours: int = 24 * 7) -> dict | None:
    """Return the DAG with the most failed runs in the last `hours` hours."""
    failed = get_failed_runs(hours=hours)
    counts: dict[str, int] = {}
    for run in failed:
        counts[run["dag_id"]] = counts.get(run["dag_id"], 0) + 1
    if not counts:
        return None
    top = max(counts, key=lambda k: counts[k])
    return {"dag_id": top, "fail_count": counts[top]}


# ---------------------------------------------------------------------------
# Log reading
# ---------------------------------------------------------------------------

def get_task_log(dag_id: str, run_id: str, task_id: str, attempt: int = 1) -> list[dict]:
    """
    Read a task's log file from disk and return it as a list of dicts.

    WHY read from disk rather than the API?
      The Airflow API returns log text as a raw string, discarding the
      structured JSON that Airflow 3's task runner writes.  Reading the file
      directly gives us error_detail with exc_type, exc_value, and the full
      stack — exactly what analysis.py needs.

    WHY the log format detection?
      Airflow 3 writes JSON-lines (each line is a JSON object).
      Airflow 2 writes plain text.  We detect which one by trying to parse
      the first non-empty line; if that fails, we treat every line as plain text,
      wrapping it in a minimal dict so analysis.py sees the same shape either way.
    """
    _ensure_detected()
    log_path = (
        LOG_DIR
        / f"dag_id={dag_id}"
        / f"run_id={run_id}"
        / f"task_id={task_id}"
        / f"attempt={attempt}.log"
    )
    if not log_path.exists():
        # Airflow 2 uses a different path layout
        log_path = LOG_DIR / dag_id / task_id / run_id / f"{attempt}.log"
    if not log_path.exists():
        return []

    raw_lines = [l.strip() for l in log_path.read_text(encoding="utf-8").splitlines() if l.strip()]
    if not raw_lines:
        return []

    # Detect format from the first line
    is_json = False
    try:
        json.loads(raw_lines[0])
        is_json = True
    except json.JSONDecodeError:
        pass

    result = []
    for raw in raw_lines:
        if is_json:
            try:
                result.append(json.loads(raw))
            except json.JSONDecodeError:
                result.append({"timestamp": "", "level": "info", "event": raw})
        else:
            # Plain-text Airflow 2 log — wrap each line
            level = "info"
            if " ERROR " in raw or raw.startswith("ERROR"):
                level = "error"
            elif " WARNING " in raw or raw.startswith("WARNING"):
                level = "warning"
            result.append({"timestamp": "", "level": level, "event": raw})

    return result


def extract_error_lines(log_lines: list[dict]) -> list[dict]:
    """Filter a task log down to only the error-level entries."""
    return [line for line in log_lines if line.get("level") == "error"]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def get_running_runs() -> list[dict]:
    """
    Return all currently-running DAG runs across every DAG.

    Makes one API call per DAG and collects runs with state='running'.
    Returns: [{dag_id, run_id, start_date}]
    """
    result = []
    for dag_id in get_all_dag_ids():
        data = _get(
            f"/dags/{dag_id}/dagRuns",
            params={"limit": 10, "state": "running", "order_by": "-start_date"},
        )
        for r in data.get("dag_runs", []):
            run_id_key = "dag_run_id" if "dag_run_id" in r else "run_id"
            result.append({
                "dag_id": dag_id,
                "run_id": r[run_id_key],
                "start_date": r.get("start_date"),
            })
    return result


def _parse_ts(iso: str) -> float:
    """Convert an ISO-8601 string (with or without timezone) to a Unix timestamp."""
    iso = iso.replace("Z", "+00:00")
    try:
        return datetime.fromisoformat(iso).timestamp()
    except ValueError:
        return 0.0
