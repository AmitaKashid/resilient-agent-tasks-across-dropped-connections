from __future__ import annotations

from textwrap import shorten


def plan_task(goal: str, total_steps: int = 6) -> dict:
    """Create a deterministic execution plan for a long-running agent task."""
    total_steps = max(2, min(total_steps, 12))
    clean_goal = goal.strip() or "Complete a resilient background task"
    themes = [
        "interpret request and define success criteria",
        "prepare resumable execution context",
        "execute the core unit of work",
        "checkpoint progress and artifacts",
        "verify consistency after possible disconnect",
        "compile final result and recovery notes",
    ]
    steps = []
    for number in range(1, total_steps + 1):
        theme = themes[(number - 1) % len(themes)]
        steps.append(
            {
                "number": number,
                "title": f"Step {number}: {theme.title()}",
                "instruction": f"For goal '{shorten(clean_goal, width=80)}', {theme}.",
            }
        )
    return {"goal": clean_goal, "steps": steps}


def execute_step(task_id: str, step_number: int, instruction: str) -> dict:
    """Simulate one idempotent unit of background work."""
    return {
        "task_id": task_id,
        "step_number": step_number,
        "status": "ok",
        "summary": f"Completed unit {step_number}: {instruction}",
        "checkpoint_key": f"{task_id}:step:{step_number}",
    }


def compile_report(task_id: str, findings: list[dict]) -> str:
    """Compile a final text report from structured step findings."""
    lines = [
        f"Task {task_id} completed.",
        "",
        "Recovered execution trace:",
    ]
    for item in findings:
        lines.append(f"- step {item['step_number']}: {item['status']} — {item['summary']}")
    lines.extend(
        [
            "",
            "Continuity guarantee: the task state, artifacts, and event sequence were held server-side; "
            "a reconnecting client can replay events after its last received sequence id.",
        ]
    )
    return "\n".join(lines)
