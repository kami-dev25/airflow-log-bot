"""
Full ETL pipeline that always succeeds. 6 tasks at a moderate speed (~10 s total).
Good for populating the "all DAGs" report with a healthy pipeline.
"""
from airflow.sdk import dag, task
from datetime import datetime
import time


@dag(
    dag_id="bot_test_etl_success",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["bot-test"],
)
def bot_test_etl_success():

    @task
    def check_source():
        print("check_source: verifying upstream database is reachable")
        time.sleep(0.4)
        return {"host": "db.internal", "table": "events", "row_count": 12_500}

    @task
    def extract(source: dict):
        print(f"extract: pulling {source['row_count']:,} rows from {source['table']}")
        time.sleep(2.5)
        return source["row_count"]

    @task
    def transform(count: int):
        print(f"transform: normalising {count:,} records")
        time.sleep(1.8)
        return int(count * 0.98)   # 2% deduplication

    @task
    def validate(count: int):
        print(f"validate: running quality checks on {count:,} records")
        time.sleep(0.6)
        assert count > 0
        print("validate: all checks passed")
        return count

    @task
    def load(count: int):
        print(f"load: writing {count:,} rows to data warehouse")
        time.sleep(2.0)
        print("load: committed")

    @task
    def notify():
        print("notify: ETL complete — posting success metric")
        time.sleep(0.2)

    src = check_source()
    rows = extract(src)
    clean = transform(rows)
    good = validate(clean)
    load(good)
    notify()


bot_test_etl_success()
