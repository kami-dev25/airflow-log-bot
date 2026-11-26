"""
Test DAG: BashOperator whose shell command exits with code 1.
Used to verify the bot handles operator-level failures (not just Python exceptions).
In real pipelines this happens when a shell script, dbt run, or spark-submit fails.
"""
from airflow.sdk import dag
from airflow.providers.standard.operators.bash import BashOperator
from datetime import datetime


@dag(
    dag_id="bot_test_bash_fail",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["bot-test"],
)
def bot_test_bash_fail():

    check_env = BashOperator(
        task_id="check_environment",
        bash_command="echo 'Checking environment...' && ls /tmp/does_not_exist_12345",
    )

    # This task would run next — but it won't, because check_env failed
    run_job = BashOperator(
        task_id="run_job",
        bash_command="echo 'This task should never run'",
    )

    check_env >> run_job


bot_test_bash_fail()
