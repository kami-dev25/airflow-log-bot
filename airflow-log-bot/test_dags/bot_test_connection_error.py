"""
Simulates a connection-refused error (no server listening on the port used).
The bot should classify this as a 'connection' error.
"""
from airflow.sdk import dag, task
from datetime import datetime
import socket


@dag(
    dag_id="bot_test_connection_error",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["bot-test"],
)
def bot_test_connection_error():

    @task
    def prepare():
        print("prepare: setting up job parameters")
        return {"host": "localhost", "port": 19999}

    @task
    def connect(params: dict):
        print(f"connect: attempting to reach {params['host']}:{params['port']}")
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(2)
        try:
            s.connect((params["host"], params["port"]))
        except (ConnectionRefusedError, OSError) as exc:
            raise ConnectionRefusedError(
                f"Connection refused: could not reach {params['host']}:{params['port']} — {exc}"
            ) from exc
        finally:
            s.close()

    @task
    def process():
        print("process: this line is never reached")

    connect(prepare())
    process()


bot_test_connection_error()
