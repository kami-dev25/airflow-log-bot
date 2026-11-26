"""
Test DAG: task sleeps longer than its execution_timeout, so Airflow kills it.
Used to verify the bot recognises and reports timeout failures.
The task sleeps 120 s but the timeout is 5 s — Airflow raises AirflowTaskTimeout.
"""
from airflow.sdk import dag, task
from datetime import datetime, timedelta
import time


@dag(
    dag_id="bot_test_timeout",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["bot-test"],
)
def bot_test_timeout():

    @task(execution_timeout=timedelta(seconds=5))
    def slow_query():
        print("slow_query: starting a very slow operation")
        time.sleep(120)   # 120 s >> 5 s timeout
        print("slow_query: this line is never reached")

    slow_query()


bot_test_timeout()
