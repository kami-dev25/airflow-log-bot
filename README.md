# Airflow Log Bot

A conversational monitoring assistant for Apache Airflow. Ask questions in plain English — no need to dig through the UI.

## Features

- **DAG status** — check if a DAG is running, failed, or healthy
- **Failure reports** — get a summary of what failed today across all DAGs or for a specific one
- **Task errors** — see which tasks failed and what the error was
- **Root cause analysis** — `/why` explains why a task failed: error line, traceback frame, probable cause, and what to check
- **Cross-DAG failure overview** — `/why-today` groups today's failures across all DAGs by cause
- **Slash commands** — `/report`, `/dag-report`, `/why`, `/why-today`, `/help`

## Setup

```bash
pip install -r requirements.txt
```

Set environment variables:

```bash
export AIRFLOW_URL=http://localhost:8080
export AIRFLOW_USER=admin
export AIRFLOW_PASSWORD=admin
export LOG_DIR=/path/to/airflow/logs   # optional
```

Run:

```bash
python server.py
```

Open `http://localhost:8501` in your browser.

## Usage

Select a DAG from the left panel, then type a question:

- "Did it fail today?"
- "What tasks failed?"
- "Why did it fail?"
- `/why` — detailed failure explanation for the selected DAG
- `/why-today` — failure causes grouped across all DAGs
- `/report` — full report for all DAGs
- `/dag-report` — report for the selected DAG

## Extending the checks table

Each error category (connection, timeout, missing file, etc.) has a list of suggested checks in `analysis.py` under `CHECKS_TABLE`. To add a new hint for a category, append a plain-English string to its list:

```python
CHECKS_TABLE["connection"].append("Check that the VPN is connected before the DAG runs.")
```

No code changes needed beyond that line.

## Notes

- Read-only: the bot never triggers, clears, or modifies anything in Airflow.
- No external APIs or ML — all analysis is rule-based.
- Credentials are read from environment variables only, never hardcoded.
