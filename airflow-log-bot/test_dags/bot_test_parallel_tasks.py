"""
Fan-out / fan-in: one source task fans out to 4 parallel workers, then joins.
Worker 'worker_c' fails with a FileNotFoundError.
Tests that the bot correctly identifies the failing task in a parallel setup.
"""
from airflow.sdk import dag, task
from datetime import datetime
import time


@dag(
    dag_id="bot_test_parallel_tasks",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["bot-test"],
)
def bot_test_parallel_tasks():

    @task
    def source():
        print("source: splitting work into 4 partitions")
        time.sleep(0.5)
        return {"partitions": 4}

    @task
    def worker_a(meta: dict):
        print("worker_a: processing partition 1")
        time.sleep(1.5)
        print("worker_a: done")

    @task
    def worker_b(meta: dict):
        print("worker_b: processing partition 2")
        time.sleep(2.0)
        print("worker_b: done")

    @task
    def worker_c(meta: dict):
        print("worker_c: processing partition 3")
        time.sleep(0.8)
        raise FileNotFoundError(
            "[Errno 2] No such file or directory: '/data/staging/partition_3/manifest.json'"
        )

    @task
    def worker_d(meta: dict):
        print("worker_d: processing partition 4")
        time.sleep(1.2)
        print("worker_d: done")

    @task
    def join():
        print("join: merging results from all partitions")
        time.sleep(0.5)

    meta = source()
    worker_a(meta)
    worker_b(meta)
    worker_c(meta)
    worker_d(meta)
    join()


bot_test_parallel_tasks()
