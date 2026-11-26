"""
demo_client.py — run this after Step 3 to prove airflow_client.py works.

Usage:
    .venv/bin/python demo_client.py
"""
import airflow_client as ac

# ── 1. All DAG ids ──────────────────────────────────────────────────────────
dag_ids = ac.get_all_dag_ids()
print(f"\n[1] Total DAGs known to Airflow: {len(dag_ids)}")
bot_dags = [d for d in dag_ids if d.startswith("bot_test")]
print(f"    Our test DAGs: {bot_dags}")

# ── 2. Status of each test DAG ───────────────────────────────────────────────
print("\n[2] Latest run per test DAG:")
for dag_id in sorted(bot_dags):
    info = ac.get_dag_status(dag_id)
    if info:
        print(f"    {dag_id:35s} state={info['state']}  run={info['run_id']}")
    else:
        print(f"    {dag_id:35s} (no runs)")

# ── 3. Failed runs in the last 24 h ─────────────────────────────────────────
print("\n[3] Failed runs in the last 24 h:")
failed = ac.get_failed_runs(hours=24)
if not failed:
    print("    (none)")
for run in failed:
    print(f"    {run['dag_id']}  run={run['run_id']}  started={run['start_date']}")

# ── 4. Failed tasks per failed run ──────────────────────────────────────────
print("\n[4] Failed tasks:")
for run in failed:
    tasks = ac.get_failed_tasks(run["dag_id"], run["run_id"])
    for t in tasks:
        print(f"    {run['dag_id']} / {t['task_id']}  (attempt {t['try_number']})")

# ── 5. Read log + show error lines for the python_error DAG ─────────────────
print("\n[5] Error lines from bot_test_python_error / process task:")
log = ac.get_task_log("bot_test_python_error", "bot_test_run_1", "process")
errors = ac.extract_error_lines(log)
for e in errors:
    detail = e.get("error_detail", [])
    exc = detail[0] if detail else {}
    print(f"    event   : {e.get('event','')}")
    print(f"    exc_type: {exc.get('exc_type','—')}")
    print(f"    exc_val : {exc.get('exc_value','—')[:100]}")

# ── 6. Most failing DAG (last 7 days) ───────────────────────────────────────
print("\n[6] Most failing DAG (last 7 days):")
top = ac.get_most_failing_dag(hours=24 * 7)
if top:
    print(f"    {top['dag_id']}  ({top['fail_count']} failed runs)")
else:
    print("    (no failures)")
