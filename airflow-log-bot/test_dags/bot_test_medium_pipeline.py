"""
Medium-speed always-successful pipeline (~6 s total, 4 tasks).
Sits between the fast and slow DAGs in reports — good mid-tier reference.
"""
from airflow.sdk import dag, task
from datetime import datetime
import time


@dag(
    dag_id="bot_test_medium_pipeline",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["bot-test"],
)
def bot_test_medium_pipeline():

    @task
    def ingest():
        print("ingest: reading 50k records from Kafka topic")
        time.sleep(1.5)
        return 50_000

    @task
    def deduplicate(count: int):
        print(f"deduplicate: removing duplicates from {count:,} records")
        time.sleep(2.0)
        return int(count * 0.95)

    @task
    def score(count: int):
        print(f"score: running rule engine on {count:,} unique records")
        time.sleep(1.8)
        flagged = int(count * 0.03)
        print(f"score: {flagged} records flagged for review")
        return flagged

    @task
    def publish(flagged: int):
        print(f"publish: writing {flagged} flagged records to output topic")
        time.sleep(0.8)
        print("publish: done")

    r1 = ingest()
    r2 = deduplicate(r1)
    r3 = score(r2)
    publish(r3)


bot_test_medium_pipeline()
