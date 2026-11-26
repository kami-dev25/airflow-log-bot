"""
Fails on attempt 1, succeeds on attempt 2 (retries=1).
Good for testing that the bot reports 'success' (last run) while still having
a failure in the try history.
"""
from airflow.sdk import dag, task
from datetime import datetime
import time


@dag(
    dag_id="bot_test_flaky_retry",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["bot-test"],
)
def bot_test_flaky_retry():

    @task
    def prepare():
        print("prepare: loading job config")
        time.sleep(0.4)
        return {"job_id": "daily-report-001"}

    @task(retries=1, retry_delay=__import__("datetime").timedelta(seconds=2))
    def unreliable_api_call(job: dict):
        import os
        attempt = int(os.environ.get("AIRFLOW_CTX_TRY_NUMBER", "1"))
        print(f"unreliable_api_call: attempt {attempt} for job {job['job_id']}")
        time.sleep(1)
        if attempt < 2:
            raise RuntimeError(
                "Upstream API timeout: Max retries exceeded with url: /reports/generate. "
                "Response status 504 Gateway Timeout."
            )
        print("unreliable_api_call: succeeded on retry")
        return {"status": "ok"}

    @task
    def finish(result: dict):
        print(f"finish: job done with status={result['status']}")
        time.sleep(0.2)

    finish(unreliable_api_call(prepare()))


bot_test_flaky_retry()
