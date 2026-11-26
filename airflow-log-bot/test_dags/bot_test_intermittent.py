"""
Fails ~60% of runs by design (seeded on the minute, so results are reproducible
within a minute but vary across runs). Good for testing "how many times did X fail".
"""
from airflow.sdk import dag, task
from datetime import datetime
import random
import time


@dag(
    dag_id="bot_test_intermittent",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["bot-test"],
)
def bot_test_intermittent():

    @task
    def fetch():
        print("fetch: downloading data from upstream API")
        time.sleep(0.8)
        return {"payload": [1, 2, 3, 4, 5]}

    @task
    def process(data: dict):
        print(f"process: handling {len(data['payload'])} items")
        time.sleep(0.5)
        rng = random.Random()
        rng.seed(datetime.now().minute)
        if rng.random() < 0.6:
            raise RuntimeError(
                "Upstream API returned unexpected status code 503: Service Unavailable. "
                "Max retries exceeded with url: /api/v2/data"
            )
        print("process: completed successfully")
        return len(data["payload"])

    @task
    def notify(count: int):
        print(f"notify: sent alert for {count} items processed")

    notify(process(fetch()))


bot_test_intermittent()
