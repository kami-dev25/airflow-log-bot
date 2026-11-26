"""
Very fast pipeline (< 2 s total) with 7 tiny tasks, all succeed.
Useful for the "fastest DAGs" report and for showing task-level breakdowns.
"""
from airflow.sdk import dag, task
from datetime import datetime
import time


@dag(
    dag_id="bot_test_fast_many_tasks",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["bot-test"],
)
def bot_test_fast_many_tasks():

    @task
    def ping():
        print("ping: health check")
        time.sleep(0.1)
        return True

    @task
    def read_config(ok: bool):
        print("read_config: loaded 12 settings")
        time.sleep(0.1)
        return {"env": "prod", "batch_size": 100}

    @task
    def validate_config(cfg: dict):
        print(f"validate_config: env={cfg['env']}")
        time.sleep(0.1)

    @task
    def acquire_lock(cfg: dict):
        print("acquire_lock: distributed lock acquired")
        time.sleep(0.15)

    @task
    def run_task(cfg: dict):
        print(f"run_task: processing {cfg['batch_size']} items")
        time.sleep(0.3)

    @task
    def release_lock():
        print("release_lock: lock released")
        time.sleep(0.05)

    @task
    def report():
        print("report: wrote 1 metrics row")
        time.sleep(0.1)

    alive = ping()
    cfg = read_config(alive)
    validate_config(cfg)
    acquire_lock(cfg)
    run_task(cfg)
    release_lock()
    report()


bot_test_fast_many_tasks()
