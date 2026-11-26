#!/usr/bin/env bash
# run.sh — one-command start for the Airflow Log Bot
#
# What this does:
#   1. Creates a Python virtual environment (.venv) if it doesn't exist
#   2. Installs pinned requirements
#   3. Runs the configuration check (config, LOG_DIR, Airflow API)
#   4. Starts the Streamlit app
#
# Usage:
#   chmod +x run.sh
#   ./run.sh
#
# To skip the check (e.g. in CI): ./run.sh --no-check

set -e
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

VENV=".venv"
PYTHON="${VENV}/bin/python"
PIP="${VENV}/bin/pip"
STREAMLIT="${VENV}/bin/streamlit"

# --- Virtual environment ---
if [ ! -f "${PYTHON}" ]; then
    echo "Creating virtual environment..."
    python3 -m venv "${VENV}"
fi

# --- Dependencies ---
echo "Installing requirements..."
"${PIP}" install --quiet -r requirements.txt

# --- Config check ---
if [[ "$1" != "--no-check" ]]; then
    echo ""
    "${PYTHON}" check.py || {
        echo ""
        echo "Fix the issues above, then run ./run.sh again."
        exit 1
    }
fi

# --- Start app ---
echo "Starting Airflow Log Bot..."
"${STREAMLIT}" run app.py --server.headless true
