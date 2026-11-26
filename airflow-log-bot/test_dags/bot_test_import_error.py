"""
Fails with ModuleNotFoundError — a missing Python dependency.
The bot should classify this as a 'missing' error.
"""
from airflow.sdk import dag, task
from datetime import datetime
import time


@dag(
    dag_id="bot_test_import_error",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["bot-test"],
)
def bot_test_import_error():

    @task
    def setup():
        print("setup: preparing environment")
        time.sleep(0.3)

    @task
    def run_model():
        print("run_model: importing ML library")
        import importlib, sys
        if "xgboost" not in sys.modules:
            # Simulate a missing package cleanly without touching real imports
            raise ModuleNotFoundError(
                "No module named 'xgboost'. "
                "Run: pip install xgboost==2.1.0 to install the required dependency."
            )
        print("run_model: training complete")

    @task
    def save_results():
        print("save_results: this never runs")

    setup()
    run_model()
    save_results()


bot_test_import_error()
