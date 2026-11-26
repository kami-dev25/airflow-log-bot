# Airflow Log Bot

A read-only internal bot that answers plain-English questions about Apache Airflow failures. Supports Airflow 2 and 3; auto-detects the version.

## What it does

**General questions:**
- "Which DAGs failed today?"
- "Which DAGs failed in the last 3 hours?"
- "Which DAG fails most often?"

**Per-DAG questions (name the DAG, or select it in the sidebar):**
- "Has `my_dag` failed today?"
- "Did `my_dag` fail in the last hour?"
- "When did `my_dag` last fail?"
- "How many times did `my_dag` fail this week?"
- "What is the status of `my_dag`?"
- "Which task failed in `my_dag`?"
- "What was the error in `my_dag`?"

**Reports:**
- "Give me a report for today"
- "Give me a report for `my_dag` this week"
- "Slowest DAGs this week"
- "Fastest DAGs today"
- "Which task in `my_dag` is slowest?"

The bot queries the Airflow REST API, reads task logs from disk, classifies errors automatically, and returns a formatted answer. It is **read-only** — it never triggers, clears, or modifies anything in Airflow.

---

## Requirements

- Python 3.11 – 3.13 (3.14 is not yet supported)
- Apache Airflow 2.x or 3.x running and reachable (locally or via Docker)
- Access to Airflow's log directory on disk

---

## Setup

### Option A — one-command start (recommended)

```bash
cd airflow-log-bot
cp .env.example .env        # then edit .env with your values
./run.sh
```

`run.sh` creates a virtual environment, installs dependencies, runs the preflight checker, and starts the Streamlit UI.

Pass `--no-check` to skip the preflight check if Airflow is not running yet:

```bash
./run.sh --no-check
```

### Option B — manual setup

**1. Start Airflow**

```bash
cd ~/airflow-local          # wherever your docker-compose.yaml lives
docker compose up -d
```

Verify:

```bash
curl -s http://localhost:8080/api/v2/version
```

**2. Create the virtual environment**

```bash
cd airflow-log-bot
python3.13 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

**3. Configure environment variables**

```bash
cp .env.example .env
```

Edit `.env`:

```
AIRFLOW_URL=http://localhost:8080   # base URL (no trailing slash)
AIRFLOW_USER=admin                  # Airflow username
AIRFLOW_PASSWORD=your_password      # Airflow password
LOG_DIR=~/airflow/logs              # path to Airflow's log directory (~, relative, or absolute)
TIMEZONE=                           # optional IANA timezone, e.g. America/New_York
DAG_CACHE_TTL=60                    # DAG list cache in seconds
```

> `.env` is gitignored — never commit it.

**4. Run the preflight checker**

```bash
.venv/bin/python check.py
```

This verifies config, Airflow connectivity, authentication, and log directory access. Exit code 0 = all good.

**5. Run the bot**

Streamlit UI (recommended):

```bash
.venv/bin/streamlit run app.py
```

Open http://localhost:8501.

Command-line interface:

```bash
.venv/bin/python bot.py
```

CLI commands: `/select <dag_id>`, `/search <text>`, `/list`, `/clear`.

### Option C — Docker

```bash
cp .env.example .env        # fill in your values
docker compose up --build
```

The bot starts at http://localhost:8501. Mount your Airflow log directory via `HOST_LOG_DIR` in `.env`:

```
HOST_LOG_DIR=/path/to/airflow/logs
```

---

## DAG selection

The Streamlit sidebar has a **DAG focus** section:

- **Search** — type any part of a DAG name; matching DAGs appear as buttons. Click to select.
- **List all DAGs** — paginated list with filter. Click any DAG to select it.
- Once a DAG is selected, **quick-action buttons** appear: "Has it failed today?", "When did it last fail?", etc. Click any to send that question instantly.
- The **✕** button clears the selection.

When a DAG is selected, questions like "did it fail?" or "what was the error?" automatically refer to that DAG — no need to type the name.

If your question names a different DAG than the one selected, the bot uses the named DAG and notes the override.

---

## Running the tests

```bash
.venv/bin/pytest tests/ -v
```

The test suite has three layers:

| File | What it tests | Needs Airflow? |
|------|--------------|----------------|
| `test_analysis.py` | Error classification logic | No |
| `test_bot.py` | Intent routing, time parsing, DAG extraction | No (mocked) |
| `test_new_features.py` | DAG search, per-DAG questions, reports, config, check command | Live tests skipped if unreachable |

Run only offline tests:

```bash
.venv/bin/pytest tests/ -v -m "not live"
```

---

## Architecture

```
config.py           ← single config source (all env vars with defaults)
airflow_client.py   ← only file that talks to Airflow (API + disk logs)
analysis.py         ← error classification (no Airflow knowledge)
bot.py              ← intent parsing, question routing, answer formatting
app.py              ← Streamlit UI (thin wrapper over bot.py)
check.py            ← preflight checker (run before starting the bot)
run.sh              ← one-command start script
```

**Data flow:**

```
User question
  → bot.py  (intent registry → extract DAG name / time range)
  → airflow_client.py  (REST API + log files on disk)
  → analysis.py  (classify error text)
  → formatted markdown answer
```

---

## How intent routing works

`bot.py` maintains an ordered list of `(compiled_regex, handler_function)` tuples. The first pattern that matches the question wins.

```python
_INTENTS: list[tuple[re.Pattern, Callable]] = [
    (re.compile(r"\breport\b|\bsummary\b|...", re.I), _intent_report),
    (re.compile(r"\bslowest\b.*\btask|...", re.I), _intent_slowest_tasks),
    ...
]
```

**To add a new question type:**

1. Write a handler function with signature `(question: str, selected_dag: str | None) -> str`.
2. Add a `(re.compile(r"your pattern", re.I), your_handler)` entry at the right position in `_INTENTS` (earlier = higher priority).
3. Add a test in `tests/test_new_features.py`.

The last entry in `_INTENTS` is a catch-all that handles unknown questions gracefully.

---

## How error classification works

`analysis.py` classifies errors into five categories using ordered regex rules (first match wins):

| Category     | Triggered by                                                   | Meaning shown to user                              |
|--------------|----------------------------------------------------------------|----------------------------------------------------|
| `connection` | `Connection refused`, `NewConnectionError`, `Max retries`      | The host/service was unreachable                   |
| `timeout`    | `AirflowTaskTimeout`, `timed out`, `TimeoutError`              | The task exceeded its time limit                   |
| `auth`       | `401`, `403`, `Authentication failed`, `Permission denied`     | Credential or permission problem                   |
| `missing`    | `KeyError`, `FileNotFoundError`, `ModuleNotFoundError`         | A required key, file, or module was not found      |
| `unknown`    | non-zero exit code, or nothing else matched                    | Shell command failed or unrecognised exception     |

To add a new rule, edit `_RULES` in `analysis.py`. Each entry is `(compiled_regex, category, meaning_string)`. Insert at the right position — first match wins.

---

## Secret redaction

Before displaying any error text, `bot.py` redacts:
- `password=…`
- `token=…`
- `secret=…`
- Connection strings with embedded credentials (`://user:pass@host`)
- Email addresses

Redaction is applied to the extracted error line only, not to the full log.

---

## Airflow version support

The bot auto-detects Airflow 2 vs 3 on first use:

| Item | Airflow 3 | Airflow 2 |
|------|-----------|-----------|
| API path | `/api/v2` | `/api/v1` |
| Auth | JWT (`POST /auth/token` → 201) | HTTP Basic Auth |
| Log format | JSON-lines | Plain text |
| Log path | `dag_id={dag}/run_id={run}/task_id={task}/attempt={n}.log` | `{dag}/{task}/{run}/{n}.log` |

---

## Test DAGs

Four DAGs in `test_dags/` are designed to trigger each error category:

| DAG | Expected failure |
|-----|-----------------|
| `bot_test_python_error` | `KeyError` → category `missing` |
| `bot_test_bash_fail` | non-zero exit code → category `unknown` |
| `bot_test_timeout` | `AirflowTaskTimeout` → category `timeout` |
| `bot_test_healthy` | no failure (success) |

Place them in your Airflow dags directory and trigger each one manually to generate log files for the integration tests.
