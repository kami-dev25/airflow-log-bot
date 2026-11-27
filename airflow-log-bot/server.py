"""
server.py — FastAPI web server for the Airflow Log Bot.

Serves the plain-HTML/JS/CSS UI from static/ and exposes three JSON API
endpoints that the browser calls:

  GET  /api/commands     → grouped command registry for slash menu + examples
  GET  /api/dags?q=      → DAG list (filtered by optional search query)
  POST /api/ask          → {question, selected_dag?} → {answer}
  GET  /api/health       → {"status": "ok"}

Start with:
    .venv/bin/uvicorn server:app --host 0.0.0.0 --port 8501
or use run.sh.
"""

from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

import airflow_client as ac
import bot

# ---------------------------------------------------------------------------
# App
# ---------------------------------------------------------------------------

app = FastAPI(title="Airflow Log Bot", docs_url=None, redoc_url=None)

_STATIC_DIR = Path(__file__).parent / "static"


# ---------------------------------------------------------------------------
# API endpoints — all mounted before the static catch-all
# ---------------------------------------------------------------------------


@app.get("/api/health")
async def health() -> dict:
    return {"status": "ok"}


@app.get("/api/commands")
async def get_commands() -> dict:
    """Return registry entries grouped by scope for the slash menu and examples panel."""
    return bot.get_commands_grouped()


@app.get("/api/dags")
async def get_dags(q: str = "") -> dict:
    """
    Return DAG list.

    With ?q=<text>  → fuzzy-search results (up to 20).
    Without query   → full sorted list with is_paused flag.
    """
    try:
        if q.strip():
            matches = bot.search_dags(q.strip(), limit=20)
            return {"dags": [{"dag_id": m, "is_paused": False} for m in matches]}

        dags = ac.get_all_dags(force_refresh=False)
        return {
            "dags": [
                {"dag_id": d["dag_id"], "is_paused": d.get("is_paused", False)}
                for d in sorted(dags, key=lambda x: x["dag_id"])
            ]
        }
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))


class AskRequest(BaseModel):
    question: str
    selected_dag: str | None = None


@app.post("/api/ask")
async def ask(body: AskRequest) -> dict:
    """Route a question to bot.answer() and return the markdown answer."""
    try:
        reply = bot.answer(body.question, selected_dag=body.selected_dag)
        return {"answer": reply}
    except Exception as e:
        return {"answer": f"⚠️ Internal error: {e}", "error": True}


# ---------------------------------------------------------------------------
# Static UI — mounted last so API routes are matched first
# ---------------------------------------------------------------------------

if _STATIC_DIR.exists():
    app.mount("/", StaticFiles(directory=str(_STATIC_DIR), html=True), name="static")
else:
    @app.get("/")
    async def missing_static():
        return JSONResponse(
            {"error": "static/ directory not found. Run from the project root."},
            status_code=500,
        )
