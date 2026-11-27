"""
config.py — single source of truth for all machine-specific settings.

Every setting comes from environment variables (loaded from .env).
Callers import the constants directly:

    from config import AIRFLOW_URL, LOG_DIR, TIMEZONE

Nothing here raises at import time — validation happens in check.py.
"""

import os
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from dotenv import load_dotenv

load_dotenv()

# ---------------------------------------------------------------------------
# Airflow connection — works out-of-the-box when Airflow runs locally
# ---------------------------------------------------------------------------

AIRFLOW_URL: str = os.environ.get("AIRFLOW_URL", "http://localhost:8080").rstrip("/")
AIRFLOW_USER: str = os.environ.get("AIRFLOW_USER", "admin")
AIRFLOW_PASSWORD: str = os.environ.get("AIRFLOW_PASSWORD", "")

# ---------------------------------------------------------------------------
# Log directory — accepts ~, relative, and absolute paths
# ---------------------------------------------------------------------------

_log_dir_raw = os.environ.get("LOG_DIR", "~/airflow/logs")
LOG_DIR: Path = Path(_log_dir_raw).expanduser().resolve()

# ---------------------------------------------------------------------------
# Timezone — defaults to the machine's local timezone
# ---------------------------------------------------------------------------

_tz_name = os.environ.get("TIMEZONE", "").strip()

if _tz_name:
    try:
        TIMEZONE = ZoneInfo(_tz_name)
        TIMEZONE_NAME = _tz_name
    except ZoneInfoNotFoundError:
        # Keep running; check.py will surface the bad value
        TIMEZONE = None
        TIMEZONE_NAME = f"INVALID ({_tz_name!r})"
else:
    # Use the system local timezone
    import datetime
    _local_offset = datetime.datetime.now(datetime.timezone.utc).astimezone().tzinfo
    TIMEZONE = _local_offset
    TIMEZONE_NAME = str(_local_offset)

# ---------------------------------------------------------------------------
# DAG-list cache TTL (seconds) — how long get_all_dag_ids() caches results
# ---------------------------------------------------------------------------

DAG_CACHE_TTL: int = int(os.environ.get("DAG_CACHE_TTL", "60"))

# ---------------------------------------------------------------------------
# Web server port — used by server.py (FastAPI)
# ---------------------------------------------------------------------------

WEB_PORT: int = int(os.environ.get("WEB_PORT", "8501"))
