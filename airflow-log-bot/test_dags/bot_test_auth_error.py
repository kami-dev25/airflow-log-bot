"""
Simulates an authentication / permission failure.
The bot should classify this as an 'auth' error.
"""
from airflow.sdk import dag, task
from datetime import datetime
import time


@dag(
    dag_id="bot_test_auth_error",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["bot-test"],
)
def bot_test_auth_error():

    @task
    def setup():
        print("setup: initialising credentials from vault")
        time.sleep(0.3)
        return {"service": "data-warehouse", "user": "pipeline_svc"}

    @task
    def authenticate(creds: dict):
        print(f"authenticate: logging in as {creds['user']} to {creds['service']}")
        time.sleep(0.5)
        raise PermissionError(
            "403 Forbidden: Authentication failed for user 'pipeline_svc'. "
            "Token has expired or the account does not have SELECT permission on schema 'prod'."
        )

    @task
    def query():
        print("query: this never runs")

    authenticate(setup())
    query()


bot_test_auth_error()
