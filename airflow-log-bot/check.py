"""
check.py — pre-flight configuration check.

Run with:
    python check.py

Prints OK/FAIL for each required condition, with the fix for each failure.
Exit code 0 = all OK, 1 = any failure.
"""

import sys
from pathlib import Path


def _ok(label: str, detail: str = "") -> None:
    suffix = f"  ({detail})" if detail else ""
    print(f"  \033[32m✓\033[0m  {label}{suffix}")


def _fail(label: str, fix: str) -> None:
    print(f"  \033[31m✗\033[0m  {label}")
    print(f"       Fix: {fix}")


def run_checks() -> bool:
    """Run all checks. Returns True if everything passes."""
    all_ok = True
    print("\nAirflow Log Bot — configuration check\n")

    # ------------------------------------------------------------------
    # 1. Config loading
    # ------------------------------------------------------------------
    print("1. Config")
    try:
        import config as cfg
        _ok("config.py loaded")
    except Exception as e:
        _fail("config.py failed to load", str(e))
        print("\nCannot continue without config.\n")
        return False

    # Check required vars
    if not cfg.AIRFLOW_PASSWORD:
        _fail(
            "AIRFLOW_PASSWORD is not set",
            "Add AIRFLOW_PASSWORD=<your-password> to .env",
        )
        all_ok = False
    else:
        _ok("AIRFLOW_PASSWORD set")

    if "INVALID" in cfg.TIMEZONE_NAME:
        _fail(
            f"TIMEZONE is invalid: {cfg.TIMEZONE_NAME}",
            "Use a valid IANA timezone name, e.g. TIMEZONE=America/New_York",
        )
        all_ok = False
    else:
        _ok("Timezone", cfg.TIMEZONE_NAME)

    # ------------------------------------------------------------------
    # 2. LOG_DIR
    # ------------------------------------------------------------------
    print("\n2. Log directory")
    if not cfg.LOG_DIR.exists():
        _fail(
            f"LOG_DIR does not exist: {cfg.LOG_DIR}",
            f"Create the directory or set LOG_DIR to the correct path in .env",
        )
        all_ok = False
    else:
        log_files = list(cfg.LOG_DIR.rglob("*.log"))
        if log_files:
            _ok(f"LOG_DIR exists", str(cfg.LOG_DIR))
            _ok(f"Log files found", f"{len(log_files)} .log file(s)")
        else:
            _ok(f"LOG_DIR exists", str(cfg.LOG_DIR))
            print(f"       \033[33m?\033[0m  No .log files found — task error analysis won't work until DAGs run")

    # ------------------------------------------------------------------
    # 3. Airflow API
    # ------------------------------------------------------------------
    print("\n3. Airflow API")
    try:
        import airflow_client as ac
        info = ac.detect_airflow_version()
        _ok(f"API reachable", cfg.AIRFLOW_URL)
        _ok(f"Authenticated as", cfg.AIRFLOW_USER)
        _ok(f"Airflow version", info["version"])
        _ok(f"API base", info["api_base"])
        _ok(f"Auth type", info["auth_type"])
        _ok(f"Log format", info["log_format"])
    except RuntimeError as e:
        _fail("Airflow API not reachable or authentication failed", str(e))
        all_ok = False
    except Exception as e:
        _fail("Unexpected error connecting to Airflow", str(e))
        all_ok = False

    # ------------------------------------------------------------------
    # 4. DAG list smoke test
    # ------------------------------------------------------------------
    if all_ok:
        print("\n4. DAG list")
        try:
            import airflow_client as ac
            ids = ac.get_all_dag_ids()
            _ok(f"DAGs found", f"{len(ids)} DAG(s)")
        except Exception as e:
            _fail("Could not fetch DAG list", str(e))
            all_ok = False

    # ------------------------------------------------------------------
    # Summary
    # ------------------------------------------------------------------
    print()
    if all_ok:
        print("  \033[32mAll checks passed. Ready to run.\033[0m\n")
    else:
        print("  \033[31mSome checks failed — fix the issues above and run again.\033[0m\n")

    return all_ok


if __name__ == "__main__":
    ok = run_checks()
    sys.exit(0 if ok else 1)
