"""
bot.py — question-to-answer layer.

Takes a plain-English question and an optional selected DAG, figures out the
user's intent, extracts parameters, calls airflow_client, and returns a
formatted markdown answer.

Public API
----------
  answer(question, selected_dag=None) -> str   main entry point
  get_dag_ids()                        -> list  all known DAG ids
  search_dags(query, limit)            -> list  for the search UI
  get_commands_grouped()               -> dict  for the slash menu API
  REGISTRY                             -> list  all Intent entries
  HELP_TEXT                            -> str   shown for unknown questions

Scope rules
-----------
  * General intents (scope="general") always cover ALL DAGs and
    NEVER read selected_dag — a selected DAG in the sidebar cannot
    narrow a general question.
  * DAG-specific intents (scope="dag") require a DAG.  If none is
    named in the question and none is selected they return an error.
  * Every answer begins with a one-line scope header.
  * Slash commands enforce scope strictly:
      /report   → always all-DAGs
      /dag-report → always single-DAG, errors if none selected
"""

import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from difflib import get_close_matches
from typing import Callable

import airflow_client as ac
from analysis import (
    analyse_task_log,
    classify_special,
    extract_last_traceback_frame,
    extract_context_lines,
    normalize_error,
    CHECKS_TABLE,
)
from config import TIMEZONE, TIMEZONE_NAME

# ---------------------------------------------------------------------------
# Help text
# ---------------------------------------------------------------------------

HELP_TEXT = """\
I can answer these questions.  Type `/` to open the command menu.

**All DAGs (general)**
- `/today` — which DAGs failed today?
- `/report [today|24h|week]` — all-DAGs report with duration stats
- `/slowest` — all DAGs sorted slowest first
- `/fastest` — all DAGs sorted fastest first
- `/running` — which DAG runs are active right now?
- `/most-failing` — which DAG has the most failures?
- `/hour [N]` — failures in the last N hours
- `/why-today` — group today's failures by probable cause

**Selected DAG** (pick one from the DAG panel first, or name it)
- `/failed [today|24h|week]` — has this DAG failed?
- `/last-failure` — when did it last fail?
- `/runs [today|24h|week]` — how many times did it fail?
- `/status` — latest run status
- `/dag-report [today|24h|week]` — full report for this DAG
- `/tasks` — which tasks failed in the latest run?
- `/error` — what was the error?
- `/why` — detailed explanation of why it failed
- `/slow-tasks` — task duration table

You can also ask in plain English — partial DAG names are matched automatically.
"""

# ---------------------------------------------------------------------------
# Time window parsing
# ---------------------------------------------------------------------------


def _now_local() -> datetime:
    return datetime.now(TIMEZONE)


def _tz_label() -> str:
    return TIMEZONE_NAME


def _parse_time_window(question: str) -> tuple[datetime, datetime, str]:
    """
    Return (start_dt, end_dt, label) for the time expression in the question.
    Both datetimes are timezone-aware UTC.
    """
    now = _now_local()
    now_utc = now.astimezone(timezone.utc)

    m = re.search(r"last\s+(\d+)\s+min", question, re.I)
    if m:
        n = int(m.group(1))
        return now_utc - timedelta(minutes=n), now_utc, f"last {n} minute(s)"

    m = re.search(r"last\s+(\d+)\s+hour", question, re.I)
    if m:
        n = int(m.group(1))
        return now_utc - timedelta(hours=n), now_utc, f"last {n} hour(s)"

    m = re.search(r"last\s+(\d+)\s+day", question, re.I)
    if m:
        n = int(m.group(1))
        return now_utc - timedelta(days=n), now_utc, f"last {n} day(s)"

    if re.search(r"\byesterday\b", question, re.I):
        local_midnight_today = now.replace(hour=0, minute=0, second=0, microsecond=0)
        local_midnight_yesterday = local_midnight_today - timedelta(days=1)
        start = local_midnight_yesterday.astimezone(timezone.utc)
        end = local_midnight_today.astimezone(timezone.utc)
        return start, end, f"yesterday ({local_midnight_yesterday.strftime('%Y-%m-%d')}, {_tz_label()})"

    if re.search(r"\btoday\b", question, re.I):
        local_midnight = now.replace(hour=0, minute=0, second=0, microsecond=0)
        start = local_midnight.astimezone(timezone.utc)
        hours_so_far = now.hour + 1
        return start, now_utc, f"today ({max(1, hours_so_far)} hour(s) so far, {_tz_label()})"

    if re.search(r"this week|last week", question, re.I):
        if re.search(r"last week", question, re.I):
            return now_utc - timedelta(days=7), now_utc, "last 7 days"
        days_since_monday = now.weekday()
        local_monday = (now - timedelta(days=days_since_monday)).replace(
            hour=0, minute=0, second=0, microsecond=0
        )
        start = local_monday.astimezone(timezone.utc)
        return start, now_utc, f"this week (since {local_monday.strftime('%a %b %d')}, {_tz_label()})"

    if re.search(r"\blast hour\b", question, re.I):
        return now_utc - timedelta(hours=1), now_utc, "last hour"

    # Default: last 24 hours
    return now_utc - timedelta(hours=24), now_utc, "last 24 hours"


def _parse_hours(question: str) -> int:
    start, end, _ = _parse_time_window(question)
    return max(1, int((end - start).total_seconds() / 3600))


# ---------------------------------------------------------------------------
# DAG id extraction
# ---------------------------------------------------------------------------

_dag_id_cache: list[str] = []


def get_dag_ids() -> list[str]:
    global _dag_id_cache
    if not _dag_id_cache:
        _dag_id_cache = ac.get_all_dag_ids()
    return _dag_id_cache


def search_dags(query: str, limit: int = 10) -> list[str]:
    dag_ids = get_dag_ids()
    q = query.lower().strip()
    if not q:
        return []
    exact = [d for d in dag_ids if q in d.lower()]
    fuzzy = get_close_matches(q, dag_ids, n=limit * 2, cutoff=0.4)
    seen = set(exact)
    for f in fuzzy:
        if f not in seen:
            exact.append(f)
            seen.add(f)
    return sorted(exact[:limit])


def _extract_dag_id(question: str) -> str | None:
    """Find a DAG id mentioned in the question via exact substring + fuzzy match."""
    dag_ids = get_dag_ids()
    cleaned = re.sub(
        r"\b(what|which|when|why|how|is|was|the|a|an|of|in|for|did|does|has|have|"
        r"dag|dags|task|tasks|error|status|fail|failed|failing|run|last|today|yesterday|"
        r"most|often|tell|me|show|give|check|running|broken|times|week|hour|day|many|"
        r"often|report|give|me|please|it|its|ever|recently|this|one|"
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

    for word in cleaned.split():
        if len(word) < 3:
            continue
        matches = get_close_matches(word, dag_ids, n=1, cutoff=0.5)
        if matches:
            return matches[0]

    matches = get_close_matches(cleaned, dag_ids, n=1, cutoff=0.4)
    return matches[0] if matches else None


def _resolve_dag(question: str, selected_dag: str | None) -> tuple[str | None, str | None]:
    """Return (dag_id, note) using both the question text and selected_dag."""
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
# Scope line helpers (prepended to every answer)
# ---------------------------------------------------------------------------


def _scope_all(label: str) -> str:
    return f"**Scope:** all DAGs · {label} ({_tz_label()})"


def _scope_dag(dag_id: str, label: str) -> str:
    return f"**Scope:** DAG `{dag_id}` · {label} ({_tz_label()})"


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


def _fmt_duration_short(seconds: float | None) -> str:
    if seconds is None:
        return "—"
    if seconds < 60:
        return f"{int(seconds)}s"
    return f"{int(seconds // 60)}m{int(seconds % 60)}s"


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
# Intent handlers
#
# General handlers:   ignore selected_dag entirely
# DAG-specific handlers: use _resolve_dag; return error if no DAG found
# Every handler returns a string that STARTS with a scope line.
# ---------------------------------------------------------------------------


def _intent_failed_dags(question: str, _selected_dag: str | None) -> str:
    """General — which DAGs failed today / in the last N hours?"""
    start_dt, end_dt, label = _parse_time_window(question)
    hours = max(1, int((end_dt - start_dt).total_seconds() / 3600))
    runs = ac.get_failed_runs(hours=hours)

    scope = _scope_all(label)

    if not runs:
        return f"{scope}\n\n✅ No failed DAG runs in the {label}. Everything looks healthy."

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
        scope,
        "",
        f"🔴 **{total} failed run(s)** across **{dag_count} DAG(s)** in the {label}:\n",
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


def _intent_running(question: str, _selected_dag: str | None) -> str:
    """General — which DAG runs are currently active?"""
    scope = _scope_all("right now")
    runs = ac.get_running_runs()
    if not runs:
        return f"{scope}\n\n✅ No DAG runs are currently active."

    lines = [scope, "", f"🔄 **{len(runs)} active run(s):**\n"]
    for r in sorted(runs, key=lambda x: x["start_date"] or ""):
        lines.append(
            f"- **`{r['dag_id']}`** — run `{r['run_id']}`, "
            f"started {_fmt_dt(r['start_date'])}"
        )
    return "\n".join(lines)


def _intent_most_failing(question: str, _selected_dag: str | None) -> str:
    """General — which DAG has the most failures?"""
    start_dt, end_dt, label = _parse_time_window(question)
    hours = max(1, int((end_dt - start_dt).total_seconds() / 3600))
    top = ac.get_most_failing_dag(hours=hours)
    scope = _scope_all(label)
    if not top:
        return f"{scope}\n\n✅ No failed runs in the {label}."
    return (
        f"{scope}\n\n"
        f"### 🏆 Most failing DAG ({label})\n"
        f"- **DAG:** `{top['dag_id']}`\n"
        f"- **Failed runs:** {top['fail_count']}"
    )


def _report_single_dag(
    dag_id: str, start_dt: datetime, end_dt: datetime, label: str, note: str | None
) -> str:
    runs = ac.get_dag_runs_in_range(dag_id, start_dt, end_dt)
    prefix = note or ""
    if not runs:
        return f"{prefix}📊 No runs for `{dag_id}` in the {label}."

    running = [r for r in runs if r["state"] == "running"]
    finished = [r for r in runs if r["state"] != "running"]
    successes = [r for r in finished if r["state"] == "success"]
    failures = [r for r in finished if r["state"] == "failed"]

    durations = [r["duration"] for r in finished if r["duration"] is not None]
    if durations:
        dur_summary = (
            f"min {_fmt_duration_short(min(durations))} · "
            f"avg {_fmt_duration_short(sum(durations)/len(durations))} · "
            f"max {_fmt_duration_short(max(durations))}"
        )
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
    start_dt: datetime, end_dt: datetime, label: str, fastest_first: bool = False
) -> str:
    dag_runs = ac.get_all_dags_runs_summary(start_dt, end_dt)
    if not dag_runs:
        return f"📊 No DAG runs found in the {label}."

    sort_label = "fastest first" if fastest_first else "slowest first"
    rows: list[dict] = []
    running_dags: list[tuple[str, int, str]] = []

    for dag_id, runs in dag_runs.items():
        total = len(runs)
        successes = sum(1 for r in runs if r["state"] == "success")
        failures = sum(1 for r in runs if r["state"] == "failed")
        running = sum(1 for r in runs if r["state"] == "running")
        if running:
            running_dags.append((dag_id, running, runs[0].get("start_date", "")))
        durations = [r["duration"] for r in runs if r.get("duration") is not None and r["state"] != "running"]
        avg_dur = sum(durations) / len(durations) if durations else None
        last = max(runs, key=lambda r: r["start_date"] or "")
        rows.append({
            "dag_id": dag_id, "total": total,
            "successes": successes, "failures": failures, "running": running,
            "avg_dur": avg_dur,
            "min_dur": min(durations) if durations else None,
            "max_dur": max(durations) if durations else None,
            "last_state": last["state"],
        })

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


def _intent_report_all(question: str, _selected_dag: str | None) -> str:
    """General — all-DAGs report (never uses selected_dag)."""
    start_dt, end_dt, label = _parse_time_window(question)
    fastest_first = bool(re.search(r"fastest|quickest", question, re.I))
    scope = _scope_all(label)
    return f"{scope}\n\n{_report_all_dags(start_dt, end_dt, label, fastest_first)}"


def _intent_slowest_dags(question: str, _selected_dag: str | None) -> str:
    """General — all DAGs sorted slowest first."""
    start_dt, end_dt, label = _parse_time_window(question)
    scope = _scope_all(label)
    return f"{scope}\n\n{_report_all_dags(start_dt, end_dt, label, fastest_first=False)}"


def _intent_fastest_dags(question: str, _selected_dag: str | None) -> str:
    """General — all DAGs sorted fastest first."""
    start_dt, end_dt, label = _parse_time_window(question)
    scope = _scope_all(label)
    return f"{scope}\n\n{_report_all_dags(start_dt, end_dt, label, fastest_first=True)}"


def _intent_dag_report(question: str, selected_dag: str | None) -> str:
    """DAG-specific — single-DAG report (errors if no DAG)."""
    dag_id, note = _resolve_dag(question, selected_dag)
    if not dag_id:
        return (
            "⚠️ `/dag-report` needs a DAG selected.\n\n"
            "Pick one from the DAG panel, or ask: 'Report for `<dag_name>` today'."
        )
    start_dt, end_dt, label = _parse_time_window(question)
    scope = _scope_dag(dag_id, label)
    return f"{scope}\n\n{_report_single_dag(dag_id, start_dt, end_dt, label, note)}"


def _intent_report_smart(question: str, selected_dag: str | None) -> str:
    """
    Free-text report — auto-detects scope.

    Uses only a DAG named in the question text; selected_dag is ignored for
    plain "report" questions per the strict scope rule.  To get a single-DAG
    report use /dag-report or name the DAG explicitly.
    """
    start_dt, end_dt, label = _parse_time_window(question)
    fastest_first = bool(re.search(r"fastest|quickest", question, re.I))

    # Explicit dag-reference words → single-DAG scope
    if re.search(r"\b(this dag|this one|for it)\b", question, re.I):
        dag_id, note = _resolve_dag(question, selected_dag)
        if dag_id:
            scope = _scope_dag(dag_id, label)
            return f"{scope}\n\n{_report_single_dag(dag_id, start_dt, end_dt, label, note)}"

    # DAG name explicitly in question → single-DAG scope
    named = _extract_dag_id(question)
    if named:
        scope = _scope_dag(named, label)
        return f"{scope}\n\n{_report_single_dag(named, start_dt, end_dt, label, None)}"

    # Default: all-DAGs
    scope = _scope_all(label)
    return f"{scope}\n\n{_report_all_dags(start_dt, end_dt, label, fastest_first)}"


def _intent_dag_yes_no(question: str, selected_dag: str | None) -> str:
    dag_id, note = _resolve_dag(question, selected_dag)
    if not dag_id:
        return (
            "⚠️ I need to know which DAG you mean.\n\n"
            "Select one from the DAG panel, or ask: 'Has `<dag_name>` failed today?'"
        )
    start_dt, end_dt, label = _parse_time_window(question)
    scope = _scope_dag(dag_id, label)
    runs = ac.get_dag_runs_in_range(dag_id, start_dt, end_dt)
    failed = [r for r in runs if r["state"] == "failed"]
    prefix = note or ""

    if not failed:
        total = len(runs)
        run_word = f"{total} run(s)" if total else "no runs"
        return (
            f"{scope}\n\n"
            f"{prefix}✅ **No** — `{dag_id}` has not failed in the {label} "
            f"({run_word} in that period)."
        )

    latest = failed[0]
    tasks = ac.get_failed_tasks(dag_id, latest["run_id"])
    task_names = ", ".join(f"`{t['task_id']}`" for t in tasks) or "unknown"
    lines = [
        scope, "",
        f"{prefix}❌ **Yes** — `{dag_id}` failed **{len(failed)} time(s)** "
        f"in the {label}.\n",
        "**Latest failure:**",
        f"- **Run:** `{latest['run_id']}`",
        f"- **Started:** {_fmt_dt(latest['start_date'])}",
        f"- **Failed task(s):** {task_names}",
    ]
    if len(failed) > 1:
        lines.append(f"- _(+{len(failed)-1} earlier failure(s) in the same period)_")
    return "\n".join(lines)


def _intent_last_failure(question: str, selected_dag: str | None) -> str:
    dag_id, note = _resolve_dag(question, selected_dag)
    if not dag_id:
        return (
            "⚠️ I need to know which DAG you mean.\n\n"
            "Select one from the DAG panel, or ask: 'When did `<dag_name>` last fail?'"
        )
    scope = _scope_dag(dag_id, "last 30 days")
    start_dt = datetime.now(timezone.utc) - timedelta(days=30)
    end_dt = datetime.now(timezone.utc)
    runs = ac.get_dag_runs_in_range(dag_id, start_dt, end_dt)
    failed = [r for r in runs if r["state"] == "failed"]
    prefix = note or ""

    if not failed:
        return f"{scope}\n\n{prefix}✅ `{dag_id}` has not failed in the last 30 days."

    latest = failed[0]
    tasks = ac.get_failed_tasks(dag_id, latest["run_id"])
    task_names = ", ".join(f"`{t['task_id']}`" for t in tasks) or "unknown"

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
        scope, "",
        f"{prefix}### ❌ Last failure: `{dag_id}`\n",
        f"- **When:** {_fmt_dt(latest['start_date'])}{' (' + ago + ')' if ago else ''}",
        f"- **Run:** `{latest['run_id']}`",
        f"- **Failed task(s):** {task_names}",
        f"- **Duration:** {_fmt_duration(latest.get('duration'))}",
    ]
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
    dag_id, note = _resolve_dag(question, selected_dag)
    if not dag_id:
        return (
            "⚠️ I need to know which DAG you mean.\n\n"
            "Select one from the DAG panel, or ask: 'How many times did `<dag_name>` fail?'"
        )
    start_dt, end_dt, label = _parse_time_window(question)
    scope = _scope_dag(dag_id, label)
    runs = ac.get_dag_runs_in_range(dag_id, start_dt, end_dt)
    failed = [r for r in runs if r["state"] == "failed"]
    prefix = note or ""

    if not failed:
        total = len(runs)
        return (
            f"{scope}\n\n"
            f"{prefix}✅ `{dag_id}` failed **0 times** in the {label} "
            f"({total} total run(s), all healthy)."
        )

    lines = [
        scope, "",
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


def _intent_dag_status(question: str, selected_dag: str | None) -> str:
    dag_id, note = _resolve_dag(question, selected_dag)
    if not dag_id:
        return "⚠️ I couldn't identify which DAG you mean. Try: `status of <dag_name>`"
    scope = _scope_dag(dag_id, "latest run")
    info = ac.get_dag_status(dag_id)
    prefix = note or ""
    if not info:
        return f"{scope}\n\n{prefix}DAG `{dag_id}` exists but has no runs yet."
    icon = _STATE_ICON.get(info["state"], "❓")
    return (
        f"{scope}\n\n"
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
        return "⚠️ I couldn't identify which DAG you mean. Try: `which task failed in <dag_name>`"
    scope = _scope_dag(dag_id, "latest run")
    info = ac.get_dag_status(dag_id)
    prefix = note or ""
    if not info:
        return f"{scope}\n\n{prefix}DAG `{dag_id}` has no runs."
    if info["state"] != "failed":
        return (
            f"{scope}\n\n"
            f"{prefix}✅ The latest run of `{dag_id}` did not fail "
            f"(state: **{info['state'].upper()}**)."
        )
    tasks = ac.get_failed_tasks(dag_id, info["run_id"])
    if not tasks:
        return (
            f"{scope}\n\n"
            f"{prefix}Run `{info['run_id']}` of `{dag_id}` is marked failed "
            "but no failed tasks were found."
        )
    lines = [scope, "", f"{prefix}### ❌ Failed tasks in `{dag_id}`\n**Run:** `{info['run_id']}`\n"]
    for t in tasks:
        lines.append(
            f"- **`{t['task_id']}`** — failed at {_fmt_dt(t['start_date'])} "
            f"(attempt {t['try_number']}, {_fmt_duration(t.get('duration'))})"
        )
    return "\n".join(lines)


def _intent_error(question: str, selected_dag: str | None) -> str:
    dag_id, note = _resolve_dag(question, selected_dag)
    if not dag_id:
        return "⚠️ I couldn't identify which DAG you mean. Try: `what was the error in <dag_name>`"
    scope = _scope_dag(dag_id, "latest run")
    info = ac.get_dag_status(dag_id)
    prefix = note or ""
    if not info:
        return f"{scope}\n\n{prefix}DAG `{dag_id}` has no runs."
    if info["state"] != "failed":
        return (
            f"{scope}\n\n"
            f"{prefix}✅ The latest run of `{dag_id}` did not fail "
            f"(state: **{info['state'].upper()}**)."
        )
    tasks = ac.get_failed_tasks(dag_id, info["run_id"])
    if not tasks:
        return (
            f"{scope}\n\n"
            f"{prefix}Run `{info['run_id']}` failed but no failed task instances were found."
        )
    lines = [scope, "", f"{prefix}### ❌ Error report: `{dag_id}`\n**Run:** `{info['run_id']}`\n"]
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


# ---------------------------------------------------------------------------
# /why helpers
# ---------------------------------------------------------------------------

_DISCLAIMER = (
    "\n\n---\n"
    "*This is a probable cause based on the log, not a verified diagnosis.*"
)


def _fmt_ts(iso: str | None) -> str:
    """Format an ISO-8601 timestamp for display, or return '—'."""
    if not iso:
        return "—"
    try:
        dt = datetime.fromisoformat(iso.replace("Z", "+00:00")).astimezone(TIMEZONE)
        return dt.strftime("%Y-%m-%d %H:%M:%S")
    except ValueError:
        return iso


def _build_error_history(
    dag_id: str,
    task_id: str,
    normalized_error: str,
) -> list[str]:
    """
    Look back 7 days and count how often the same normalized error occurred
    for this task.  Returns formatted lines (may be empty list if no data).

    WHY N API calls: each failed run requires a separate task-instance fetch
    plus a log fetch, but over 7 days the number of failed runs is small on
    a healthy system.
    """
    end_dt = _now_local()
    start_dt = end_dt - timedelta(days=7)
    try:
        runs = ac.get_dag_runs_in_range(dag_id, start_dt, end_dt)
    except RuntimeError:
        return []

    same_dates: list[str] = []
    last_success: str | None = None

    for run in runs:
        state = run.get("state", "")
        if state == "success":
            d = run.get("start_date") or run.get("end_date") or ""
            if d and (not last_success or d > last_success):
                last_success = d
            continue
        if state != "failed":
            continue
        try:
            failed_tasks = ac.get_failed_tasks(dag_id, run["run_id"])
            for ft in failed_tasks:
                if ft["task_id"] != task_id:
                    continue
                log = ac.get_task_log(dag_id, run["run_id"], ft["task_id"], ft["try_number"])
                res = analyse_task_log(log)
                if res["error_text"] and normalize_error(_redact(res["error_text"])) == normalized_error:
                    same_dates.append(run.get("start_date") or "")
        except RuntimeError:
            pass

    if not same_dates and not last_success:
        return []

    lines: list[str] = ["**Error history (last 7 days):**"]
    if same_dates:
        lines.append(f"- Same error seen **{len(same_dates)}** time(s) for task `{task_id}`")
        first = min(d for d in same_dates if d)
        if first:
            lines.append(f"- First seen: `{_fmt_ts(first)}`")
    if last_success:
        lines.append(f"- Last successful DAG run: `{_fmt_ts(last_success)}`")
    lines.append("")
    return lines


def _build_task_why(
    dag_id: str,
    run_id: str,
    task: dict,
    all_tasks: list[dict],
) -> list[str]:
    """
    Build the Why section for one task.  Returns a list of markdown lines.
    `all_tasks` is used to name the upstream root when state=upstream_failed.
    """
    task_id = task["task_id"]
    state = task.get("state", "failed")

    # Detailed task instance (operator, max_tries)
    detail = None
    try:
        detail = ac.get_task_instance_detail(dag_id, run_id, task_id)
    except RuntimeError:
        pass
    operator = (detail or {}).get("operator") or "unknown"
    max_tries = (detail or {}).get("max_tries", 0)
    try_num = task.get("try_number", 1)
    dur = _fmt_duration(task.get("duration")) if task.get("duration") else "—"
    start = _fmt_ts(task.get("start_date"))

    lines: list[str] = [
        f"#### Task `{task_id}`",
        "| Field | Value |",
        "|-------|-------|",
        f"| Operator | `{operator}` |",
        f"| Try | {try_num} of {max_tries + 1} |",
        f"| Started | {start} |",
        f"| Duration | {dur} |",
        f"| State | ❌ {state} |",
        "",
    ]

    # upstream_failed: special case — no log to fetch
    if state == "upstream_failed":
        root_failed = [t["task_id"] for t in all_tasks if t.get("state") == "failed"]
        special_expl = (
            "This task was not executed because a task it depends on failed. "
            "Find the root failed task and fix it."
        )
        if root_failed:
            roots = ", ".join(f"`{r}`" for r in root_failed)
            special_expl = (
                f"This task was not executed because an upstream task failed. "
                f"Root failed task(s): {roots}. Fix the root failure first."
            )
        lines += [
            "**Probable cause:** `upstream_failed` _(special ending)_",
            f"> {special_expl}",
            "",
            "**What to check:**",
        ]
        for c in CHECKS_TABLE.get("upstream_failed", []):
            lines.append(f"- {c}")
        lines.append("")
        return lines

    # Fetch and analyse the log
    log = ac.get_task_log(dag_id, run_id, task_id, try_num)
    result = analyse_task_log(log)
    error_text_raw = result["error_text"]
    error_text = _redact(error_text_raw) if error_text_raw else ""

    # 1. Error line
    if not log:
        lines.append("**Log:** _(log file not found — Airflow may not have written it yet)_\n")
    elif not error_text:
        lines.append("**Error:** _(no error text found in log — the task may have been killed externally)_\n")
    else:
        lines.append(f"**Error:** `{error_text[:300]}`\n")

    # 2. Last traceback frame
    frame = result.get("last_frame")
    if frame and frame.get("file"):
        loc = f"`{frame['file']}`"
        if frame.get("lineno"):
            loc += f" line {frame['lineno']}"
        if frame.get("func"):
            loc += f" in `{frame['func']}`"
        lines.append(f"**Last traceback frame:** {loc}\n")

    # 3. Context lines (redacted, up to 15)
    context = result.get("context_lines", [])
    if context:
        lines.append("**Context (lines before error):**")
        lines.append("```")
        for cl in context[-15:]:
            lines.append(_redact(cl)[:200])
        lines.append("```\n")

    # 4. Probable cause (special ending takes priority)
    special = classify_special(error_text, state) if error_text else result.get("special")
    if special:
        s_type, s_expl = special
        lines.append(f"**Probable cause:** `{s_type}` _(special ending)_")
        lines.append(f"> {s_expl}\n")
        checks = CHECKS_TABLE.get(s_type, CHECKS_TABLE["unknown"])
    else:
        category = result["category"]
        meaning = result["meaning"]
        rule_label = "matched rule" if category != "unknown" else "unknown error"
        lines.append(f"**Probable cause:** `{category}` _({rule_label}: {category})_")
        lines.append(f"> {meaning}\n")
        checks = result.get("checks", CHECKS_TABLE.get(category, CHECKS_TABLE["unknown"]))

    # 5. What to check
    lines.append("**What to check:**")
    for c in checks:
        lines.append(f"- {c}")
    lines.append("")

    # 6. History
    if error_text_raw:
        norm = normalize_error(_redact(error_text_raw))
        history = _build_error_history(dag_id, task_id, norm)
        lines.extend(history)

    return lines


def _intent_why(question: str, selected_dag: str | None) -> str:
    """DAG-specific — explain in detail why the latest run failed."""
    dag_id, note = _resolve_dag(question, selected_dag)
    if not dag_id:
        return (
            "⚠️ I couldn't identify which DAG you mean.\n\n"
            "Select one from the DAG panel, or ask: `why did <dag_name> fail?`"
        )
    scope = _scope_dag(dag_id, "latest run")
    info = ac.get_dag_status(dag_id)
    prefix = note or ""
    if not info:
        return f"{scope}\n\n{prefix}DAG `{dag_id}` has no runs."

    if info["state"] not in ("failed", "upstream_failed"):
        return (
            f"{scope}\n\n"
            f"{prefix}✅ The latest run of `{dag_id}` did not fail "
            f"(state: **{info['state'].upper()}**).\n"
            f"Run: `{info['run_id']}`"
        )

    all_tasks = ac.get_all_task_instances(dag_id, info["run_id"])
    failed_tasks = [t for t in all_tasks if t.get("state") == "failed"]
    upstream_tasks = [t for t in all_tasks if t.get("state") == "upstream_failed"]

    if not failed_tasks and not upstream_tasks:
        return (
            f"{scope}\n\n"
            f"{prefix}Run `{info['run_id']}` has state `{info['state']}` "
            "but no failed task instances were found."
        )

    lines = [
        scope, "",
        f"{prefix}### ❌ Why did `{dag_id}` fail?",
        f"**Run:** `{info['run_id']}`\n",
    ]

    for t in failed_tasks:
        lines.extend(_build_task_why(dag_id, info["run_id"], t, all_tasks))

    if upstream_tasks:
        lines.append("#### Skipped by upstream failure")
        for t in upstream_tasks:
            lines.append(f"- `{t['task_id']}` — not executed (upstream_failed)")
        lines.append("")

    lines.append(_DISCLAIMER)
    return "\n".join(lines)


def _intent_why_today(question: str, _selected_dag: str | None) -> str:
    """General — group today's failures across all DAGs by probable cause."""
    start_dt, end_dt, label = _parse_time_window(question)
    scope = _scope_all(label)

    try:
        failed_runs = ac.get_failed_runs(hours=24)
    except RuntimeError as e:
        return f"{scope}\n\n⚠️ Could not fetch failed runs: {e}"

    if not failed_runs:
        return f"{scope}\n\n✅ No failures found today across all DAGs."

    # For each failed run collect (dag_id, task_id, error_text, category/special)
    groups: dict[str, list[tuple[str, str, str]]] = {}  # category → [(dag_id, task_id, error)]

    for run in failed_runs:
        dag_id = run["dag_id"]
        run_id = run["run_id"]
        try:
            tasks = ac.get_failed_tasks(dag_id, run_id)
        except RuntimeError:
            tasks = []

        if not tasks:
            groups.setdefault("unknown", []).append((dag_id, "(dag-level)", "DAG failed with no task errors"))
            continue

        for t in tasks:
            try:
                log = ac.get_task_log(dag_id, run_id, t["task_id"], t["try_number"])
                result = analyse_task_log(log)
            except RuntimeError:
                groups.setdefault("unknown", []).append((dag_id, t["task_id"], "could not read log"))
                continue

            error_text = _redact(result["error_text"]) if result["error_text"] else ""
            special = classify_special(error_text, t.get("state", ""))
            key = special[0] if special else result["category"]
            groups.setdefault(key, []).append((dag_id, t["task_id"], error_text[:120] or "(no error text)"))

    lines = [scope, "", f"### ❌ Today's failure causes ({sum(len(v) for v in groups.values())} failed task(s))\n"]

    for category, entries in sorted(groups.items()):
        lines.append(f"**{category}** ({len(entries)} failure(s))")
        lines.append("| DAG | Task | Error snippet |")
        lines.append("|-----|------|---------------|")
        for dag_id, task_id, error in entries:
            lines.append(f"| `{dag_id}` | `{task_id}` | {error} |")
        lines.append("")

    return "\n".join(lines)


def _intent_slowest_tasks(question: str, selected_dag: str | None) -> str:
    dag_id, note = _resolve_dag(question, selected_dag)
    if not dag_id:
        return (
            "⚠️ I need to know which DAG you mean.\n\n"
            "Select one from the DAG panel, or ask: 'Which task in `<dag_name>` is slowest?'"
        )
    scope = _scope_dag(dag_id, "latest run")
    info = ac.get_dag_status(dag_id)
    prefix = note or ""
    if not info:
        return f"{scope}\n\n{prefix}DAG `{dag_id}` has no runs."
    tasks = ac.get_all_task_instances(dag_id, info["run_id"])
    finished = sorted(
        [t for t in tasks if t.get("duration") is not None],
        key=lambda t: t["duration"],
        reverse=True,
    )
    lines = [
        scope, "",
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


# ---------------------------------------------------------------------------
# Intent registry
# ---------------------------------------------------------------------------

@dataclass
class Intent:
    name: str
    scope: str             # "general" | "dag"
    pattern: re.Pattern
    handler: Callable
    slash: str             # e.g. "/today"
    args_hint: str         # e.g. "" | "[N]" | "[today|24h|week]"
    description: str
    slash_question: str    # question text used when the slash command is dispatched
    examples: list[str] = field(default_factory=list)


REGISTRY: list[Intent] = [
    # ── GENERAL ──────────────────────────────────────────────────────────────
    Intent(
        name="report_all",
        scope="general",
        # Free text uses the smart handler so "report for bot_X" routes single-DAG.
        # /report command always calls _intent_report_all via _dispatch_slash override.
        pattern=re.compile(
            r"\breport\b(?!.*\b(this dag|this one|for it)\b)|\bsummary\b(?!.*\bdag\b)"
            r"|\bdashboard\b",
            re.I,
        ),
        handler=_intent_report_smart,
        slash="/report",
        args_hint="[today|24h|week]",
        description="All-DAGs report with duration stats",
        slash_question="Give me a report for today",
        examples=["Give me a report for today", "Summary for the last 24 hours", "Report for this week"],
    ),
    Intent(
        name="slowest_dags",
        scope="general",
        pattern=re.compile(r"\bslowest\b.*\bdag|\bdag.*\bslowest|\bslow.*dags", re.I),
        handler=_intent_slowest_dags,
        slash="/slowest",
        args_hint="[today|24h|week]",
        description="All DAGs sorted slowest first",
        slash_question="Slowest DAGs today",
        examples=["Slowest DAGs today", "Which DAGs are slowest this week?"],
    ),
    Intent(
        name="fastest_dags",
        scope="general",
        pattern=re.compile(r"\bfastest\b.*\bdag|\bdag.*\bfastest|\bfast.*dags", re.I),
        handler=_intent_fastest_dags,
        slash="/fastest",
        args_hint="[today|24h|week]",
        description="All DAGs sorted fastest first",
        slash_question="Fastest DAGs today",
        examples=["Fastest DAGs today", "Which DAGs are quickest?"],
    ),
    Intent(
        name="most_failing",
        scope="general",
        pattern=re.compile(r"most.{0,15}fail|fail.{0,15}most|most.{0,15}often", re.I),
        handler=_intent_most_failing,
        slash="/most-failing",
        args_hint="[today|24h|week]",
        description="Which DAG has the most failures",
        slash_question="Which DAG fails most often this week?",
        examples=["Which DAG fails most often?", "Most failing DAG this week"],
    ),
    Intent(
        name="running_dags",
        scope="general",
        pattern=re.compile(r"\brunning\b|\bactive run|\bcurrently run|\bwhat.*run\b", re.I),
        handler=_intent_running,
        slash="/running",
        args_hint="",
        description="All currently-active DAG runs",
        slash_question="What DAGs are currently running?",
        examples=["What is running now?", "Which DAGs are active?"],
    ),
    Intent(
        name="failed_dags",
        scope="general",
        pattern=re.compile(
            # \bdags?\b (not dag.*) so "my_dag fail" (underscore is a word char)
            # doesn't fire this general intent while "DAGs failed" still matches.
            r"which \bdags?\b.{0,30}fail|\bfailed dag\b|\bdags?\b.{0,10}fail|\bwhat\b.{0,10}fail",
            re.I
        ),
        handler=_intent_failed_dags,
        slash="/today",
        args_hint="",
        description="Failures today (all DAGs)",
        slash_question="Which DAGs failed today?",
        examples=["Which DAGs failed today?", "What failed in the last 3 hours?"],
    ),
    Intent(
        name="why_today",
        scope="general",
        pattern=re.compile(r"\bwhy.{0,20}today\b|\bcause.{0,20}today\b|\bfailure cause", re.I),
        handler=_intent_why_today,
        slash="/why-today",
        args_hint="",
        description="Group today's failures across all DAGs by probable cause",
        slash_question="Why did DAGs fail today?",
        examples=["Why did DAGs fail today?", "Group today's failures by cause"],
    ),
    # ── DAG-SPECIFIC ─────────────────────────────────────────────────────────
    Intent(
        name="dag_report",
        scope="dag",
        pattern=re.compile(r"\breport\b.*\b(this dag|this one|for it)\b|\bdag.?report\b", re.I),
        handler=_intent_dag_report,
        slash="/dag-report",
        args_hint="[today|24h|week]",
        description="Report for the selected DAG",
        slash_question="Give me a report for {dag} today",
        examples=["Report for this DAG today", "This DAG's report for this week"],
    ),
    # why_dag, last_failure, and failure_count MUST all precede dag_yes_no.
    # "Why did X fail?", "When did X fail?", and "How many times did X fail?"
    # all contain "did...fail" which dag_yes_no would swallow if it came first.
    Intent(
        name="why_dag",
        scope="dag",
        pattern=re.compile(r"\bwhy\b.*fail|\breason\b.*fail|\broot cause\b|\bexplain.*fail", re.I),
        handler=_intent_why,
        slash="/why",
        args_hint="",
        description="Detailed explanation of why the latest run failed",
        slash_question="Why did {dag} fail?",
        examples=["Why did this DAG fail?", "Explain why this DAG failed", "Root cause of failure"],
    ),
    Intent(
        name="last_failure",
        scope="dag",
        pattern=re.compile(r"\bwhen\b.*fail|\blast failure\b|\blast time\b.*fail", re.I),
        handler=_intent_last_failure,
        slash="/last-failure",
        args_hint="",
        description="When did the selected DAG last fail?",
        slash_question="When did {dag} last fail?",
        examples=["When did this DAG last fail?", "Last failure of this DAG"],
    ),
    Intent(
        name="failure_count",
        scope="dag",
        pattern=re.compile(r"\bhow many\b|\bhow often\b|\bfail count\b", re.I),
        handler=_intent_failure_count,
        slash="/runs",
        args_hint="[today|24h|week]",
        description="Failure count for the selected DAG",
        slash_question="How many times did {dag} fail this week?",
        examples=["How many times did this DAG fail?", "Failure count for this DAG this week"],
    ),
    Intent(
        name="dag_yes_no",
        scope="dag",
        pattern=re.compile(r"\b(has|did)\b.*fail", re.I),
        handler=_intent_dag_yes_no,
        slash="/failed",
        args_hint="[today|24h|week]",
        description="Has the selected DAG failed?",
        slash_question="Has {dag} failed today?",
        examples=["Has this DAG failed today?", "Did it fail in the last 3 hours?"],
    ),
    Intent(
        name="dag_status",
        scope="dag",
        pattern=re.compile(r"\bstatus\b|\bis.{0,10}running\b|\blast run\b", re.I),
        handler=_intent_dag_status,
        slash="/status",
        args_hint="",
        description="Latest run status for the selected DAG",
        slash_question="What is the status of {dag}?",
        examples=["What is the status of this DAG?", "Is this DAG running?"],
    ),
    Intent(
        name="failed_tasks",
        scope="dag",
        pattern=re.compile(r"\bwhich task\b|\bwhat task\b|\bfailed task\b|\btask.{0,10}fail", re.I),
        handler=_intent_failed_tasks,
        slash="/tasks",
        args_hint="",
        description="Which tasks failed in the latest run?",
        slash_question="Which task failed in {dag}?",
        examples=["Which task failed in this DAG?", "Failed tasks in this DAG"],
    ),
    Intent(
        name="error_detail",
        scope="dag",
        pattern=re.compile(r"\berror\b|\bwhat.{0,10}wrong\b|\bexception\b|\blog\b", re.I),
        handler=_intent_error,
        slash="/error",
        args_hint="",
        description="Error details from the latest failure",
        slash_question="What was the error in {dag}?",
        examples=["What was the error in this DAG?", "Exception in this DAG"],
    ),
    Intent(
        name="slow_tasks",
        scope="dag",
        pattern=re.compile(r"\bslowest\b.*\btask|\btask\b.*\bslowest|\btask.*duration", re.I),
        handler=_intent_slowest_tasks,
        slash="/slow-tasks",
        args_hint="",
        description="Task durations in the latest run",
        slash_question="Which task in {dag} is slowest?",
        examples=["Which task in this DAG is slowest?", "Task durations in this DAG"],
    ),
]

# Also expose the smart free-text report intent (not in the main registry pattern
# list — it's the fallback for unhandled "report" questions from free text).
_REPORT_SMART_PATTERN = re.compile(r"\breport\b|\bsummary\b|\bdashboard\b", re.I)


# ---------------------------------------------------------------------------
# Public convenience functions for the FastAPI layer
# ---------------------------------------------------------------------------


def get_commands_grouped() -> dict:
    """Return registry entries grouped by scope for the slash menu and examples panel."""
    general = []
    dag = []
    for intent in REGISTRY:
        entry = {
            "name": intent.name,
            "slash": intent.slash,
            "args_hint": intent.args_hint,
            "description": intent.description,
            "examples": intent.examples,
        }
        (general if intent.scope == "general" else dag).append(entry)
    return {"general": general, "dag": dag}


# ---------------------------------------------------------------------------
# Slash command dispatcher
# ---------------------------------------------------------------------------


def _dispatch_slash(command_line: str, selected_dag: str | None) -> str:
    """Handle a /command [args] string."""
    parts = command_line.strip().split(None, 1)
    cmd = parts[0].lower()
    args = parts[1].strip() if len(parts) > 1 else ""

    if cmd in ("/help", "/?"):
        return HELP_TEXT

    # /hour [N] is a special case of failed_dags
    if cmd == "/hour":
        n = args if args.isdigit() else "1"
        unit = "hours" if int(n) != 1 else "hour"
        return _intent_failed_dags(f"Which DAGs failed in the last {n} {unit}?", None)

    # /report always means all-DAGs regardless of selected_dag.
    # /dag-report always means single-DAG (errors if none selected).
    # These override whatever handler the registry entry points to for free text.
    if cmd == "/report":
        q = "Give me a report" + (f" {args}" if args else " for today")
        return _intent_report_all(q, None)
    if cmd == "/dag-report":
        if not selected_dag:
            return (
                "⚠️ **`/dag-report` needs a DAG selected.**\n\n"
                "Pick one from the DAG panel on the left."
            )
        q = f"Give me a report for {selected_dag}" + (f" {args}" if args else " for today")
        return _intent_dag_report(q, selected_dag)

    for intent in REGISTRY:
        if intent.slash == cmd:
            if intent.scope == "dag" and not selected_dag:
                return (
                    f"⚠️ **`{cmd}` needs a DAG selected.**\n\n"
                    "Pick one from the DAG panel on the left, or name it in your question. "
                    f"For example: `{intent.examples[0] if intent.examples else 'ask in plain English'}`"
                )
            q = intent.slash_question.format(dag=selected_dag or "")
            if args:
                q += " " + args
            # General handlers ignore selected_dag; DAG handlers use it.
            handler_dag = selected_dag if intent.scope == "dag" else None
            return intent.handler(q, handler_dag)

    return f"Unknown command `{cmd}`. Type `/help` for available commands."


# ---------------------------------------------------------------------------
# Main entry point
# ---------------------------------------------------------------------------


def answer(question: str, selected_dag: str | None = None) -> str:
    """
    Map a plain-English question (or slash command) to a formatted markdown answer.

    selected_dag: the DAG currently focused in the UI.  For general questions
    it is intentionally ignored — scope is always "all DAGs".  For DAG-specific
    questions it is used only when no DAG is named in the question text itself.
    """
    q = question.strip()
    if not q:
        return HELP_TEXT

    if q.startswith("/"):
        try:
            return _dispatch_slash(q, selected_dag)
        except RuntimeError as e:
            return f"⚠️ Error: {e}"

    for intent in REGISTRY:
        if intent.pattern.search(q):
            # Enforce scope rule: general handlers never see selected_dag
            handler_dag = selected_dag if intent.scope == "dag" else None
            try:
                return intent.handler(q, handler_dag)
            except RuntimeError as e:
                return f"⚠️ Error: {e}"

    # Fallback: catch any remaining "report|summary" free-text that slipped
    # through (e.g. "give me a report for bot_test_timeout" with a DAG name).
    if _REPORT_SMART_PATTERN.search(q):
        try:
            return _intent_report_smart(q, selected_dag)
        except RuntimeError as e:
            return f"⚠️ Error: {e}"

    return HELP_TEXT


# ---------------------------------------------------------------------------
# CLI loop
# ---------------------------------------------------------------------------


def main():
    selected_dag: str | None = None
    dag_ids = get_dag_ids()

    print("Airflow Log Bot  (type '/help' or Ctrl+C to quit)\n")
    print("CLI: /search <text>, /list, /select <dag_id>, /clear, or any /command\n")

    while True:
        prompt = f"[{selected_dag}] You: " if selected_dag else "You: "
        try:
            question = input(prompt).strip()
        except (KeyboardInterrupt, EOFError):
            print("\nBye.")
            break

        if not question:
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
                hint = f"Did you mean: {', '.join(matches)}?" if matches else "No matches found."
                print(f"DAG '{candidate}' not found. {hint}\n")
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
