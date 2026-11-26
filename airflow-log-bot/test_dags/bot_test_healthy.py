"""
Test DAG: always succeeds.
Used to verify the bot correctly reports a DAG that is NOT failing.
"""
from airflow.sdk import dag, task
from datetime import datetime


@dag(
    dag_id="bot_test_healthy",
    schedule=None,          # manual trigger only — won't spam the scheduler
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["bot-test"],
)
def bot_test_healthy():

    @task
    def step_one():
        print("step_one: doing some work")
        result = sum(range(100))
        print(f"step_one: computed {result}")
        return result

    @task
    def step_two(value: int):
        print(f"step_two: received {value}, all good")

    step_two(step_one())


bot_test_healthy()
