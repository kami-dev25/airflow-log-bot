"""
Test DAG: raises a Python exception inside a @task.
Used to verify the bot extracts the traceback and classifies it as 'unknown' or
a named error type (e.g. ValueError, KeyError).
"""
from airflow.sdk import dag, task
from datetime import datetime


@dag(
    dag_id="bot_test_python_error",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["bot-test"],
)
def bot_test_python_error():

    @task
    def prepare():
        print("prepare: loading config")
        return {"key": "value"}

    @task
    def process(config: dict):
        print("process: starting")
        # Deliberate KeyError — accessing a key that doesn't exist
        missing = config["database_url"]  # noqa: F841
        print("process: this line is never reached")

    process(prepare())


bot_test_python_error()
