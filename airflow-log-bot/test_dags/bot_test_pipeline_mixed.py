"""
5-task sequential pipeline: extract → validate → transform → enrich → load.
The 'enrich' step raises a KeyError (missing config key).
Fast steps before it succeed, so the bot should show partial success + one failure.
"""
from airflow.sdk import dag, task
from datetime import datetime
import time


@dag(
    dag_id="bot_test_pipeline_mixed",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["bot-test"],
)
def bot_test_pipeline_mixed():

    @task
    def extract():
        print("extract: reading source data")
        time.sleep(1)
        return {"rows": 500, "source": "s3://bucket/data.csv"}

    @task
    def validate(meta: dict):
        print(f"validate: checking {meta['rows']} rows")
        time.sleep(0.5)
        assert meta["rows"] > 0, "No rows found"
        return meta

    @task
    def transform(meta: dict):
        print("transform: applying business rules")
        time.sleep(2)
        return {**meta, "transformed": True}

    @task
    def enrich(meta: dict):
        print("enrich: looking up config")
        time.sleep(0.3)
        config = {"api_key": "abc", "region": "us-east-1"}
        # This key doesn't exist — raises KeyError
        endpoint = config["enrichment_endpoint"]
        return {**meta, "endpoint": endpoint}

    @task
    def load(meta: dict):
        print(f"load: writing {meta['rows']} rows to warehouse")
        time.sleep(1.5)
        print("load: done")

    raw = extract()
    validated = validate(raw)
    transformed = transform(validated)
    enriched = enrich(transformed)
    load(enriched)


bot_test_pipeline_mixed()
