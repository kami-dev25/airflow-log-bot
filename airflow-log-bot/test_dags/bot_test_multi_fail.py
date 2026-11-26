"""
Two independent task branches — both fail with different errors.
Good for testing that the bot lists multiple failing tasks.
Branch A: division by zero (ZeroDivisionError → unknown)
Branch B: missing environment variable (KeyError → missing)
"""
from airflow.sdk import dag, task
from datetime import datetime
import time
import os


@dag(
    dag_id="bot_test_multi_fail",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["bot-test"],
)
def bot_test_multi_fail():

    @task
    def start():
        print("start: kicking off parallel branches")
        time.sleep(0.2)

    @task
    def branch_a_compute():
        print("branch_a_compute: running financial calculation")
        time.sleep(0.8)
        total = 0
        rows = 0   # simulates empty result set
        average = total / rows   # ZeroDivisionError
        return average

    @task
    def branch_b_config():
        print("branch_b_config: reading deployment settings")
        time.sleep(0.5)
        settings: dict = {}
        region = settings["AWS_REGION"]   # KeyError — not in dict
        return region

    @task
    def branch_a_save(value):
        print(f"branch_a_save: persisting {value}")

    @task
    def branch_b_deploy(region: str):
        print(f"branch_b_deploy: deploying to {region}")

    start()
    branch_a_save(branch_a_compute())
    branch_b_deploy(branch_b_config())


bot_test_multi_fail()
