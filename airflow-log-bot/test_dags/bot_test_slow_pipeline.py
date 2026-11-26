"""
Slow but always-successful pipeline. 4 tasks, each takes several seconds.
Good for testing the "slowest DAGs" report — this one should rank near the top.
Total ~25 s per run.
"""
from airflow.sdk import dag, task
from datetime import datetime
import time


@dag(
    dag_id="bot_test_slow_pipeline",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["bot-test"],
)
def bot_test_slow_pipeline():

    @task
    def heavy_extract():
        print("heavy_extract: scanning 10 GB log archive")
        time.sleep(8)
        print("heavy_extract: found 2.1 M records")
        return 2_100_000

    @task
    def heavy_transform(count: int):
        print(f"heavy_transform: processing {count:,} records")
        time.sleep(10)
        print("heavy_transform: deduplication done, 1.9 M unique records remain")
        return 1_900_000

    @task
    def heavy_aggregate(count: int):
        print(f"heavy_aggregate: computing statistics over {count:,} records")
        time.sleep(5)
        print("heavy_aggregate: 42 aggregate metrics computed")

    @task
    def heavy_export():
        print("heavy_export: writing Parquet files to data lake")
        time.sleep(4)
        print("heavy_export: 3 partitions written, total 980 MB")

    r1 = heavy_extract()
    r2 = heavy_transform(r1)
    heavy_aggregate(r2)
    heavy_export()


bot_test_slow_pipeline()
