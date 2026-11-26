"""
bot.py — question-to-answer layer.

Takes a plain-English question and an optional selected DAG, figures out the
user's intent, extracts parameters, calls airflow_client, and returns a
formatted markdown answer.

Public API:
  answer(question, selected_dag=None) -> str   main entry point
  get_dag_ids()                        -> list  for fuzzy matching
  search_dags(query)                   -> list  for the DAG search UI
  HELP_TEXT                            -> str   shown for unknown questions

## How to add a new question type
1. Write a handler function:
       def _intent_my_new_handler(question: str, selected_dag: str | None) -> str:
           ...
2. Add one entry to _INTENTS (order matters — first match wins):
       (re.compile(r"my pattern", re.I), _intent_my_new_handler),
3. Update HELP_TEXT and the README.
No other changes needed.
"""

import re
from datetime import datetime, timedelta, timezone
from difflib import get_close_matches
from typing import Callable

import airflow_client as ac
from analysis import analyse_task_log
from config import TIMEZONE, TIMEZONE_NAME

# ---------------------------------------------------------------------------
# Help text — shown when no intent matches
# ---------------------------------------------------------------------------

HELP_TEXT = """I can answer these questions:

**Reports**
- Give me a report for today
- Report for `<dag>` this week
- Slowest DAGs today
- Which task in `<dag>` is slowest?

**Global questions**
- Which DAGs failed today?
- Which DAGs failed in the last 3 hours?
- Which DAG fails most often?

**Per-DAG questions** (select a DAG from the menu, or name it in the question)
- Has `<dag>` failed today?
- Did `<dag>` fail in the last hour?
- When did `<dag>` last fail?
- How many times did `<dag>` fail this week?
- What is the status of `<dag>`?
- Which task failed in `<dag>`?
- What was the error in `<dag>`?

You can use a partial DAG name — I'll find the closest match.
I'll always tell you which time range I used.
"""

# ---------------------------------------------------------------------------
# Time window parsing
# ---------------------------------------------------------------------------

def _now_local() -> datetime:
    """Current time in the configured timezone."""
    return datetime.now(TIMEZONE)


def _tz_label() -> str:
    return TIMEZONE_NAME


def _parse_time_window(question: str) -> tuple[datetime, datetime, str]:
    """
    Return (start_dt, end_dt, label) for the time expression in the question.

    Both datetimes are timezone-aware UTC.
    label is a human-readable string shown in every answer so the user knows
    which window was used (e.g. "today (last 10 hours, UTC+4)").
    """
    now = _now_local()
    now_utc = now.astimezone(timezone.utc)

    # "last N minutes"
    m = re.search(r"last\s+(\d+)\s+min", question, re.I)
    if m:
        n = int(m.group(1))
        start = now_utc - timedelta(minutes=n)
        return start, now_utc, f"last {n} minute(s)"

    # "last N hours"
    m = re.search(r"last\s+(\d+)\s+hour", question, re.I)
    if m:
        n = int(m.group(1))
        start = now_utc - timedelta(hours=n)
        return start, now_utc, f"last {n} hour(s)"

    # "last N days"
    m = re.search(r"last\s+(\d+)\s+day", question, re.I)
    if m:
        n = int(m.group(1))
        start = now_utc - timedelta(days=n)
        return start, now_utc, f"last {n} day(s)"

    # "yesterday"
    if re.search(r"\byesterday\b", question, re.I):
        local_midnight_today = now.replace(hour=0, minute=0, second=0, microsecond=0)
        local_midnight_yesterday = local_midnight_today - timedelta(days=1)
        start = local_midnight_yesterday.astimezone(timezone.utc)
        end = local_midnight_today.astimezone(timezone.utc)
        date_str = local_midnight_yesterday.strftime("%Y-%m-%d")
        return start, end, f"yesterday ({date_str}, {_tz_label()})"

    # "today"
    if re.search(r"\btoday\b", question, re.I):
        local_midnight = now.replace(hour=0, minute=0, second=0, microsecond=0)
        start = local_midnight.astimezone(timezone.utc)
        hours_so_far = now.hour + 1  # +1 so midnight returns at least 1h
        return start, now_utc, f"today ({max(1, hours_so_far)} hour(s) so far, {_tz_label()})"

    # "this week"
    if re.search(r"this week|last week", question, re.I):
        # Monday of the current week (or last 7 days for "last week")
        if re.search(r"last week", question, re.I):
            start = now_utc - timedelta(days=7)
            return start, now_utc, "last 7 days"
        days_since_monday = now.weekday()
        local_monday = (now - timedelta(days=days_since_monday)).replace(
            hour=0, minute=0, second=0, microsecond=0
        )
        start = local_monday.astimezone(timezone.utc)
        return start, now_utc, f"this week (since {local_monday.strftime('%a %b %d')}, {_tz_label()})"

    # "last hour" (without a number)
    if re.search(r"\blast hour\b", question, re.I):
        start = now_utc - timedelta(hours=1)
        return start, now_utc, "last hour"

    # Default: last 24 hours
    start = now_utc - timedelta(hours=24)
    return start, now_utc, "last 24 hours"


def _parse_hours(question: str) -> int:
    """
    Backward-compatible helper used by existing handlers.
    Returns approximate number of hours for the time window.
    """
    start, end, _ = _parse_time_window(question)
    delta = end - start
    return max(1, int(delta.total_seconds() / 3600))


# ---------------------------------------------------------------------------
# DAG id extraction — exact match, then fuzzy
# ---------------------------------------------------------------------------

_dag_id_cache: list[str] = []


def get_dag_ids() -> list[str]:
    """Return all DAG ids from Airflow, cached for the session."""
    global _dag_id_cache
    if not _dag_id_cache:
        _dag_id_cache = ac.get_all_dag_ids()
    return _dag_id_cache


def search_dags(query: str, limit: int = 10) -> list[str]:
    """
    Return DAG ids matching query (case-insensitive substring + fuzzy).

    Used by the Streamlit search UI. Returns up to `limit` results,
    exact/prefix matches first.
    """
    dag_ids = get_dag_ids()
    q = query.lower().strip()
    if not q:
        return []

    # Exact substring matches first
    exact = [d for d in dag_ids if q in d.lower()]
    # Then fuzzy matches not already included
    fuzzy = get_close_matches(q, dag_ids, n=limit * 2, cutoff=0.4)
    seen = set(exact)
    for f in fuzzy:
        if f not in seen:
            exact.append(f)
            seen.add(f)

    return sorted(exact[:limit])


def _extract_dag_id(question: str) -> str | None:
    """
    Try to find a DAG id mentioned in the question.

    Strategy:
      1. Remove common stop words so they don't confuse the matcher.
      2. Try exact substring match against the real DAG list.
      3. Fall back to difflib fuzzy match.
    Returns None if nothing close enough is found.
    """
    dag_ids = get_dag_ids()

    cleaned = re.sub(
        r"\b(what|which|when|why|how|is|was|the|a|an|of|in|for|did|does|has|have|"
        r"dag|dags|task|tasks|error|status|fail|failed|failing|run|last|today|yesterday|"
        r"most|often|tell|me|show|give|check|running|broken|times|week|hour|day|many|"
        r"often|report|give|me|please|it|its|ever|recently|"
        r"slowest|fastest|slow|fast|sort|speed|duration|summary|dashboard|"
        r"minute|minutes|min|mins|second|seconds)\b",
        " ",
        question,
        flags=re.I,
    ).strip()

    if not cleaned:
        return None
    candidates = [d for d in dag_ids if cleaned.lower() in d.lower() or d.lower() in cleaned.lower()]
    if len(candidates) == 1:
        return candidates[0]
    if len(candidates) > 1:
        return min(candidates, key=len)

    words = cleaned.split()
    for word in words:
        if len(word) < 3:
            continue
        matches = get_close_matches(word, dag_ids, n=1, cutoff=0.5)
        if matches:
            return matches[0]

    matches = get_close_matches(cleaned, dag_ids, n=1, cutoff=0.4)
    if matches:
        return matches[0]

    return None


def _resolve_dag(question: str, selected_dag: str | None) -> tuple[str | None, str | None]:
    """
    Return (dag_id, note) where note is non-None when the question named a
    different DAG than selected_dag, so the caller can tell the user.
    """
    named = _extract_dag_id(question)

    if named and selected_dag and named != selected_dag:
        return named, (
            f"_(Your question mentions **{named}** — using that instead of "
            f"the selected DAG **{selected_dag}**.)_\n\n"
        )
    if named:
        return named, None
    if selected_dag:
        return selected_dag, None
    return None, None


# ---------------------------------------------------------------------------
# Formatting helpers
# ---------------------------------------------------------------------------

_STATE_ICON = {"success": "✅", "failed": "❌", "running": "🔄", "queued": "⏳"}


def _fmt_dt(iso: str | None) -> str:
    if not iso:
        return "unknown"
    return iso[:19].replace("T", " ") + " UTC"


def _fmt_duration(seconds: float | None) -> str:
    if seconds is None:
        return "—"
    if seconds < 60:
        return f"{seconds:.1f}s"
    return f"{int(seconds // 60)}m {int(seconds % 60)}s"


# ---------------------------------------------------------------------------
# Intent handlers
# All handlers have signature: (question: str, selected_dag: str | None) -> str
# ---------------------------------------------------------------------------

def _intent_dag_yes_no(question: str, selected_dag: str | None) -> str:
    """
    "Has X failed today?" / "Did X fail in the last 3 hours?"

    Answers yes or no first, then gives details.
    """
    dag_id, note = _resolve_dag(question, selected_dag)
    if not dag_id:
        return (
            "I need to know which DAG you mean. "
            "Select one from the DAG menu, or ask: 'Has `<dag_name>` failed today?'"
        )

    start_dt, end_dt, label = _parse_time_window(question)

    runs = ac.get_dag_runs_in_range(dag_id, start_dt, end_dt)
    failed = [r for r in runs if r["state"] == "failed"]

    prefix = note or ""

    if not failed:
        total = len(runs)
        run_word = f"{total} run(s)" if total else "no runs"
        return (
            f"{prefix}✅ **No** — `{dag_id}` has not failed in the {label} "
            f"({run_word} in that period)."
        )

    latest = failed[0]
    tasks = ac.get_failed_tasks(dag_id, latest["run_id"])
    task_names = ", ".join(f"`{t['task_id']}`" for t in tasks) or "unknown"

    lines = [
        f"{prefix}❌ **Yes** — `{dag_id}` failed **{len(failed)} time(s)** "
        f"in the {label}.\n",
        f"**Latest failure:**",
        f"- **Run:** `{latest['run_id']}`",
        f"- **Started:** {_fmt_dt(latest['start_date'])}",
        f"- **Failed task(s):** {task_names}",
    ]
    if len(failed) > 1:
        lines.append(f"- _(+{len(failed)-1} earlier failure(s) in the same period)_")

    return "\n".join(lines)


def _intent_last_failure(question: str, selected_dag: str | None) -> str:
    """When did X last fail?"""
    dag_id, note = _resolve_dag(question, selected_dag)
    if not dag_id:
        return (
            "I need to know which DAG you mean. "
            "Select one from the DAG menu, or ask: 'When did `<dag_name>` last fail?'"
        )

    # Look back up to 30 days for the last failure
    start_dt = datetime.now(timezone.utc) - timedelta(days=30)
    end_dt = datetime.now(timezone.utc)
    runs = ac.get_dag_runs_in_range(dag_id, start_dt, end_dt)
    failed = [r for r in runs if r["state"] == "failed"]

    prefix = note or ""

    if not failed:
        return f"{prefix}✅ `{dag_id}` has not failed in the last 30 days."

    latest = failed[0]
    tasks = ac.get_failed_tasks(dag_id, latest["run_id"])
    task_names = ", ".join(f"`{t['task_id']}`" for t in tasks) or "unknown"

    # Compute "how long ago"
    try:
        ts = datetime.fromisoformat(latest["start_date"].replace("Z", "+00:00"))
        ago_secs = (datetime.now(timezone.utc) - ts).total_seconds()
        if ago_secs < 3600:
            ago = f"{int(ago_secs/60)} minute(s) ago"
        elif ago_secs < 86400:
            ago = f"{int(ago_secs/3600)} hour(s) ago"
        else:
            ago = f"{int(ago_secs/86400)} day(s) ago"
    except Exception:
        ago = ""

    lines = [
        f"{prefix}### ❌ Last failure: `{dag_id}`\n",
        f"- **When:** {_fmt_dt(latest['start_date'])}{' (' + ago + ')' if ago else ''}",
        f"- **Run:** `{latest['run_id']}`",
        f"- **Failed task(s):** {task_names}",
        f"- **Duration:** {_fmt_duration(latest.get('duration'))}",
    ]

    # Include error classification for the first failed task
    if tasks:
        t = tasks[0]
        log = ac.get_task_log(dag_id, latest["run_id"], t["task_id"], t["try_number"])
        result = analyse_task_log(log)
        if result["error_text"]:
            err = _redact(result["error_text"])[:200]
            lines += [
                f"- **Category:** `{result['category'].upper()}`",
                f"- **Error:** `{err}`",
            ]

    return "\n".join(lines)


def _intent_failure_count(question: str, selected_dag: str | None) -> str:
    """How many times did X fail this week?"""
    dag_id, note = _resolve_dag(question, selected_dag)
    if not dag_id:
        return (
            "I need to know which DAG you mean. "
            "Select one from the DAG menu, or ask: 'How many times did `<dag_name>` fail?'"
        )

    start_dt, end_dt, label = _parse_time_window(question)
    runs = ac.get_dag_runs_in_range(dag_id, start_dt, end_dt)
    failed = [r for r in runs if r["state"] == "failed"]

    prefix = note or ""

    if not failed:
        total = len(runs)
        return (
            f"{prefix}✅ `{dag_id}` failed **0 times** in the {label} "
            f"({total} total run(s), all healthy)."
        )

    lines = [
        f"{prefix}### 📊 Failure count: `{dag_id}`\n",
        f"**Period:** {label}",
        f"**Failed runs:** {len(failed)} of {len(runs)} total\n",
        "| Run | Started | Duration |",
        "|-----|---------|----------|",
    ]
    for r in failed[:10]:
        lines.append(
            f"| `{r['run_id']}` | {_fmt_dt(r['start_date'])} | {_fmt_duration(r.get('duration'))} |"
        )
    if len(failed) > 10:
        lines.append(f"| _(+{len(failed)-10} more)_ | | |")

    return "\n".join(lines)


def _intent_failed_dags(question: str, selected_dag: str | None) -> str:
    """Which DAGs failed today / in the last N hours?"""
    start_dt, end_dt, label = _parse_time_window(question)
    hours = max(1, int((end_dt - start_dt).total_seconds() / 3600))
    runs = ac.get_failed_runs(hours=hours)

    if not runs:
        return f"✅ No failed DAG runs in the {label}. Everything looks healthy."

    grouped: dict[str, dict] = {}
    for run in runs:
        dag_id = run["dag_id"]
        if dag_id not in grouped:
            grouped[dag_id] = {"count": 0, "latest": run, "tasks": set()}
        grouped[dag_id]["count"] += 1
        if grouped[dag_id]["count"] == 1:
            tasks = ac.get_failed_tasks(dag_id, run["run_id"])
            grouped[dag_id]["tasks"] = {t["task_id"] for t in tasks}

    total = len(runs)
    dag_count = len(grouped)
    lines = [
        f"🔴 **{total} failed run(s)** across **{dag_count} DAG(s)** "
        f"in the {label}:\n"
    ]

    for dag_id, info in sorted(grouped.items(), key=lambda x: -x[1]["count"]):
        latest = info["latest"]
        task_names = ", ".join(sorted(info["tasks"])) or "unknown"
        lines.append(
            f"### ❌ {dag_id}\n"
            f"- **Failures:** {info['count']}\n"
            f"- **Latest run:** {latest['run_id']}\n"
            f"- **At:** {_fmt_dt(latest['start_date'])}\n"
            f"- **Failed task(s):** `{task_names}`\n"
        )

    return "\n".join(lines)


def _intent_dag_status(question: str, selected_dag: str | None) -> str:
    dag_id, note = _resolve_dag(question, selected_dag)
    if not dag_id:
        return "I couldn't identify which DAG you mean. Try: `status of <dag_name>`"

    info = ac.get_dag_status(dag_id)
    prefix = note or ""
    if not info:
        return f"{prefix}DAG `{dag_id}` exists but has no runs yet."

    icon = _STATE_ICON.get(info["state"], "❓")
    return (
        f"{prefix}### {icon} {info['dag_id']}\n"
        f"- **State:** {info['state'].upper()}\n"
        f"- **Run:** `{info['run_id']}`\n"
        f"- **Started:** {_fmt_dt(info['start_date'])}\n"
        f"- **Ended:** {_fmt_dt(info['end_date']) if info['end_date'] else 'still running'}\n"
        f"- **Duration:** {_fmt_duration(info.get('duration'))}"
    )


def _intent_failed_tasks(question: str, selected_dag: str | None) -> str:
    dag_id, note = _resolve_dag(question, selected_dag)
    if not dag_id:
        return "I couldn't identify which DAG you mean. Try: `which task failed in <dag_name>`"

    info = ac.get_dag_status(dag_id)
    prefix = note or ""
    if not info:
        return f"{prefix}DAG `{dag_id}` has no runs."
    if info["state"] != "failed":
        return f"{prefix}✅ The latest run of `{dag_id}` did not fail (state: **{info['state'].upper()}**)."

    tasks = ac.get_failed_tasks(dag_id, info["run_id"])
    if not tasks:
        return f"{prefix}Run `{info['run_id']}` of `{dag_id}` is marked failed but no failed tasks were found."

    lines = [f"{prefix}### ❌ Failed tasks in `{dag_id}`\n**Run:** `{info['run_id']}`\n"]
    for t in tasks:
        lines.append(
            f"- **`{t['task_id']}`** — failed at {_fmt_dt(t['start_date'])} "
            f"(attempt {t['try_number']}, {_fmt_duration(t.get('duration'))})"
        )
    return "\n".join(lines)


def _intent_error(question: str, selected_dag: str | None) -> str:
    dag_id, note = _resolve_dag(question, selected_dag)
    if not dag_id:
        return "I couldn't identify which DAG you mean. Try: `what was the error in <dag_name>`"

    info = ac.get_dag_status(dag_id)
    prefix = note or ""
    if not info:
        return f"{prefix}DAG `{dag_id}` has no runs."
    if info["state"] != "failed":
        return f"{prefix}✅ The latest run of `{dag_id}` did not fail (state: **{info['state'].upper()}**)."

    tasks = ac.get_failed_tasks(dag_id, info["run_id"])
    if not tasks:
        return f"{prefix}Run `{info['run_id']}` failed but no failed task instances were found."

    lines = [f"{prefix}### ❌ Error report: `{dag_id}`\n**Run:** `{info['run_id']}`\n"]
    for t in tasks:
        log = ac.get_task_log(dag_id, info["run_id"], t["task_id"], t["try_number"])
        result = analyse_task_log(log)
        error_text = _redact(result["error_text"]) if result["error_text"] else "(no error text found in log)"
        lines.append(
            f"**Task:** `{t['task_id']}`\n"
            f"- **Category:** `{result['category'].upper()}`\n"
            f"- **Error:** `{error_text[:200]}`\n"
            f"- **Meaning:** {result['meaning']}\n"
        )
    return "\n".join(lines)


def _fmt_duration_short(seconds: float | None) -> str:
    """Duration without decimals for table cells."""
    if seconds is None:
        return "—"
    if seconds < 60:
        return f"{int(seconds)}s"
    return f"{int(seconds // 60)}m{int(seconds % 60)}s"


def _report_single_dag(
    dag_id: str, start_dt: datetime, end_dt: datetime, label: str, note: str | None
) -> str:
    runs = ac.get_dag_runs_in_range(dag_id, start_dt, end_dt)
    prefix = note or ""

    if not runs:
        return f"{prefix}📊 No runs for `{dag_id}` in the {label}."

    # Separate running from finished
    running = [r for r in runs if r["state"] == "running"]
    finished = [r for r in runs if r["state"] != "running"]
    successes = [r for r in finished if r["state"] == "success"]
    failures = [r for r in finished if r["state"] == "failed"]

    # Duration stats for finished runs
    durations = [r["duration"] for r in finished if r["duration"] is not None]
    if durations:
        dur_min = _fmt_duration_short(min(durations))
        dur_avg = _fmt_duration_short(sum(durations) / len(durations))
        dur_max = _fmt_duration_short(max(durations))
        dur_summary = f"min {dur_min} · avg {dur_avg} · max {dur_max}"
    else:
        dur_summary = "no finished runs"

    fail_line = "✅ No failures" if not failures else f"❌ {len(failures)} failure(s)"

    lines = [
        f"{prefix}### 📊 Report: `{dag_id}`",
        f"**Period:** {label} · {fail_line}\n",
        "| Run | State | Started | Duration |",
        "|-----|-------|---------|----------|",
    ]
    for r in sorted(runs, key=lambda x: x["start_date"] or "", reverse=True)[:20]:
        icon = _STATE_ICON.get(r["state"], "❓")
        dur = _fmt_duration_short(r.get("duration"))
        # Elapsed time for running runs
        if r["state"] == "running" and r.get("start_date"):
            try:
                started = datetime.fromisoformat(r["start_date"].replace("Z", "+00:00"))
                elapsed = (datetime.now(timezone.utc) - started).total_seconds()
                dur = f"~{_fmt_duration_short(elapsed)} (running)"
            except Exception:
                dur = "running"
        lines.append(
            f"| `{r['run_id']}` | {icon} {r['state']} "
            f"| {_fmt_dt(r['start_date'])} | {dur} |"
        )

    if len(runs) > 20:
        lines.append(f"| _(+{len(runs)-20} more)_ | | | |")

    lines.append(
        f"\n**Summary:** {len(runs)} run(s) · "
        f"✅ {len(successes)} · ❌ {len(failures)} · 🔄 {len(running)}"
    )
    lines.append(f"**Duration:** {dur_summary} _(finished runs only)_")
    return "\n".join(lines)


def _report_all_dags(
    start_dt: datetime, end_dt: datetime, label: str, fastest_first: bool
) -> str:
    dag_runs = ac.get_all_dags_runs_summary(start_dt, end_dt)

    if not dag_runs:
        return f"📊 No DAG runs found in the {label}."

    sort_label = "fastest first" if fastest_first else "slowest first"

    rows: list[dict] = []
    running_dags: list[tuple[str, int, str]] = []   # (dag_id, count, start)

    for dag_id, runs in dag_runs.items():
        total = len(runs)
        successes = sum(1 for r in runs if r["state"] == "success")
        failures = sum(1 for r in runs if r["state"] == "failed")
        running = sum(1 for r in runs if r["state"] == "running")

        if running:
            running_dags.append((dag_id, running, runs[0].get("start_date", "")))

        # Duration stats (finished runs only)
        durations = [r["duration"] for r in runs if r.get("duration") is not None and r["state"] != "running"]
        avg_dur = sum(durations) / len(durations) if durations else None
        min_dur = min(durations) if durations else None
        max_dur = max(durations) if durations else None

        # Last run info
        last = max(runs, key=lambda r: r["start_date"] or "")
        rows.append({
            "dag_id": dag_id,
            "total": total,
            "successes": successes,
            "failures": failures,
            "running": running,
            "avg_dur": avg_dur,
            "min_dur": min_dur,
            "max_dur": max_dur,
            "last_state": last["state"],
            "last_start": last.get("start_date"),
        })

    # Sort: by avg_dur, DAGs with no finished runs go last
    rows.sort(
        key=lambda r: (r["avg_dur"] is None, r["avg_dur"] if r["avg_dur"] is not None else 0),
        reverse=not fastest_first,
    )

    total_dags = len(rows)
    all_failures = sum(r["failures"] for r in rows)
    fail_line = "✅ No failures" if all_failures == 0 else f"❌ {all_failures} failed run(s)"

    lines = [
        f"### 📊 Report: all DAGs",
        f"**Period:** {label} · **Sorted:** {sort_label} · {fail_line}",
        f"**DAGs with runs:** {total_dags}\n",
        "| DAG | Runs | ✅ | ❌ | 🔄 | Avg | Min–Max |",
        "|-----|------|---|---|---|-----|---------|",
    ]

    for r in rows[:30]:
        icon = "❌" if r["failures"] else ("✅" if not r["running"] else "🔄")
        avg = _fmt_duration_short(r["avg_dur"]) if r["avg_dur"] is not None else "—"
        rng = (
            f"{_fmt_duration_short(r['min_dur'])}–{_fmt_duration_short(r['max_dur'])}"
            if r["min_dur"] is not None else "—"
        )
        lines.append(
            f"| {icon} `{r['dag_id']}` | {r['total']} "
            f"| {r['successes']} | {r['failures']} | {r['running']} "
            f"| {avg} | {rng} |"
        )

    if len(rows) > 30:
        lines.append(f"| _(+{len(rows)-30} more DAGs)_ | | | | | | |")

    if running_dags:
        lines.append("\n**Currently running:**")
        for dag_id, count, start in running_dags:
            lines.append(f"- `{dag_id}` ({count} run(s) active since {_fmt_dt(start)})")

    total_all = len(ac.get_all_dag_ids())
    excluded = total_all - total_dags
    if excluded:
        lines.append(f"\n_({excluded} DAG(s) had no runs in this period and are excluded.)_")

    return "\n".join(lines)


def _intent_report(question: str, selected_dag: str | None) -> str:
    """
    "Give me a report for today" / "report for X this week" / "summary for X"

    If a DAG is selected or named: single-DAG report.
    Otherwise: all DAGs with runs in the period.
    """
    start_dt, end_dt, label = _parse_time_window(question)
    fastest_first = bool(re.search(r"fastest|quickest|fast first", question, re.I))

    dag_id, note = _resolve_dag(question, selected_dag)
    if dag_id:
        return _report_single_dag(dag_id, start_dt, end_dt, label, note)
    return _report_all_dags(start_dt, end_dt, label, fastest_first)


def _intent_slowest_tasks(question: str, selected_dag: str | None) -> str:
    """Which task in X is slowest? / Task durations for X."""
    dag_id, note = _resolve_dag(question, selected_dag)
    if not dag_id:
        return (
            "I need to know which DAG you mean. "
            "Select one from the DAG menu, or ask: 'Which task in `<dag_name>` is slowest?'"
        )

    info = ac.get_dag_status(dag_id)
    prefix = note or ""
    if not info:
        return f"{prefix}DAG `{dag_id}` has no runs."

    tasks = ac.get_all_task_instances(dag_id, info["run_id"])
    finished = [t for t in tasks if t.get("duration") is not None]
    finished.sort(key=lambda t: t["duration"], reverse=True)

    lines = [
        f"{prefix}### ⏱️ Task durations: `{dag_id}`",
        f"**Run:** `{info['run_id']}`\n",
        "| Task | State | Duration |",
        "|------|-------|----------|",
    ]
    for t in finished:
        icon = _STATE_ICON.get(t["state"], "❓")
        lines.append(f"| `{t['task_id']}` | {icon} {t['state']} | {_fmt_duration(t['duration'])} |")

    if not finished:
        lines.append("| _(no finished tasks)_ | | |")

    return "\n".join(lines)


def _intent_most_failing(question: str, selected_dag: str | None) -> str:
    start_dt, end_dt, label = _parse_time_window(question)
    hours = max(1, int((end_dt - start_dt).total_seconds() / 3600))
    top = ac.get_most_failing_dag(hours=hours)
    if not top:
        return f"✅ No failed runs in the {label}."
    return (
        f"### 🏆 Most failing DAG ({label})\n"
        f"- **DAG:** `{top['dag_id']}`\n"
        f"- **Failed runs:** {top['fail_count']}"
    )


# ---------------------------------------------------------------------------
# Intent registry
# (compiled_regex, handler_function) — first match wins.
#
# HOW TO ADD A NEW QUESTION TYPE:
#   1. Write a handler: def _intent_foo(question, selected_dag) -> str
#   2. Add one line here:  (re.compile(r"my pattern", re.I), _intent_foo),
#   3. Update HELP_TEXT.
# ---------------------------------------------------------------------------

_INTENTS: list[tuple[re.Pattern, Callable]] = [
    # Report / summary / slowest|fastest DAGs — comes first
    (re.compile(
        r"\breport\b|\bsummary\b|\bdashboard\b"
        r"|\bslowest\b.*\bdag|\bfastest\b.*\bdag"
        r"|\bdag.*\bslow|\bdag.*\bfast|\bsort.*duration|\bsort.*speed",
        re.I,
    ), _intent_report),

    # Slowest/fastest tasks within a single DAG
    (re.compile(r"\bslowest\b.*\btask|\btask\b.*\bslowest|\btask.*duration", re.I), _intent_slowest_tasks),

    # "which DAG fails most often" — must come before failed_dags
    (re.compile(r"most.{0,15}fail|fail.{0,15}most|most.{0,15}often", re.I),    _intent_most_failing),

    # "when did X last fail" / "last failure of X"
    # Uses \bwhen\b so it doesn't swallow "did X fail" yes/no questions.
    (re.compile(r"\bwhen\b.*fail|\blast failure\b|\blast time\b.*fail", re.I),  _intent_last_failure),

    # "how many times did X fail" / "how often" / "failure count"
    # Must come before the yes/no intent because both contain "did...fail".
    (re.compile(r"\bhow many\b|\bhow often\b|\bfail count\b", re.I),            _intent_failure_count),

    # "has/did X fail today/this week/etc." — yes/no with details
    # 'fail' (not \bfail\b) catches "failed", "failing" too.
    (re.compile(r"\b(has|did)\b.*fail", re.I),                                  _intent_dag_yes_no),

    # "which DAGs failed today" — global list
    (re.compile(r"which dag.{0,30}fail|failed dag|dag.{0,10}fail|what.{0,10}fail", re.I), _intent_failed_dags),

    # "status of X" / "is X running"
    (re.compile(r"status|is.{0,10}running|is.{0,10}fail|last run", re.I),      _intent_dag_status),

    # "which task failed in X"
    (re.compile(r"which task|what task|failed task|task.{0,10}fail", re.I),     _intent_failed_tasks),

    # "what was the error in X" / "why did X fail"
    (re.compile(r"error|why.{0,10}fail|what.{0,10}wrong|exception|log", re.I), _intent_error),
]


# ---------------------------------------------------------------------------
# Secret redaction
# ---------------------------------------------------------------------------

_REDACT_PATTERNS = [
    (re.compile(r"password=\S+", re.I), "password=***"),
    (re.compile(r"token=\S+", re.I), "token=***"),
    (re.compile(r"secret=\S+", re.I), "secret=***"),
    (re.compile(r"://[^:]+:[^@]+@", re.I), "://*:*@"),
    (re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.\w+\b"), "***@***.***"),
]


def _redact(text: str) -> str:
    for pattern, replacement in _REDACT_PATTERNS:
        text = pattern.sub(replacement, text)
    return text


# ---------------------------------------------------------------------------
# Main entry point
# ---------------------------------------------------------------------------

def answer(question: str, selected_dag: str | None = None) -> str:
    """
    Map a plain-English question to a formatted markdown answer.

    selected_dag: the DAG currently focused in the UI (optional).
    When set, per-DAG questions ("did it fail?") use it automatically.
    """
    if not question.strip():
        return HELP_TEXT

    for pattern, handler in _INTENTS:
        if pattern.search(question):
            try:
                return handler(question, selected_dag)
            except RuntimeError as e:
                return f"⚠️ Error: {e}"

    return HELP_TEXT


# ---------------------------------------------------------------------------
# CLI loop
# ---------------------------------------------------------------------------

def main():
    selected_dag: str | None = None
    dag_ids = get_dag_ids()

    print("Airflow Log Bot  (type 'help' or Ctrl+C to quit)\n")
    print("CLI commands: /search <text>, /list, /select <dag_id>, /clear\n")

    while True:
        prompt = f"[{selected_dag}] You: " if selected_dag else "You: "
        try:
            question = input(prompt).strip()
        except (KeyboardInterrupt, EOFError):
            print("\nBye.")
            break

        if not question:
            continue

        # --- CLI commands ---
        if question.lower() in ("help", "?"):
            print(HELP_TEXT)
            continue
        if question.lower() in ("quit", "exit", "q"):
            print("Bye.")
            break
        if question.lower() == "/clear":
            selected_dag = None
            print("DAG selection cleared.\n")
            continue
        m = re.match(r"/select\s+(\S+)", question, re.I)
        if m:
            candidate = m.group(1)
            if candidate in dag_ids:
                selected_dag = candidate
                print(f"Selected DAG: {selected_dag}\n")
            else:
                matches = get_close_matches(candidate, dag_ids, n=3, cutoff=0.4)
                if matches:
                    print(f"DAG '{candidate}' not found. Did you mean: {', '.join(matches)}?\n")
                else:
                    print(f"DAG '{candidate}' not found.\n")
            continue
        m = re.match(r"/search\s+(.+)", question, re.I)
        if m:
            results = search_dags(m.group(1))
            if results:
                print("Matching DAGs:")
                for r in results:
                    print(f"  {r}")
                print(f"\nType /select <dag_id> to select one.\n")
            else:
                print("No matching DAGs found.\n")
            continue
        if question.lower() == "/list":
            print("All DAGs (alphabetical):")
            for d in sorted(dag_ids):
                print(f"  {d}")
            print(f"\n{len(dag_ids)} DAG(s) total.\n")
            continue

        print(f"\nBot: {answer(question, selected_dag=selected_dag)}\n")


if __name__ == "__main__":
    main()
