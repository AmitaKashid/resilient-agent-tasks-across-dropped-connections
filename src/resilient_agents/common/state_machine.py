from __future__ import annotations

from dataclasses import dataclass

from resilient_agents.common.models import TERMINAL_STATES, TaskState


ALLOWED_TRANSITIONS: dict[TaskState, set[TaskState]] = {
    TaskState.submitted: {TaskState.working, TaskState.canceled, TaskState.failed},
    TaskState.working: {
        TaskState.input_required,
        TaskState.completed,
        TaskState.canceled,
        TaskState.failed,
    },
    TaskState.input_required: {TaskState.working, TaskState.canceled, TaskState.failed},
    TaskState.completed: set(),
    TaskState.canceled: set(),
    TaskState.failed: set(),
    TaskState.unknown: {TaskState.submitted, TaskState.working, TaskState.failed},
}


@dataclass(frozen=True)
class Transition:
    source: TaskState
    target: TaskState
    reason: str


def can_transition(source: TaskState, target: TaskState) -> bool:
    return target in ALLOWED_TRANSITIONS[source]


def assert_transition(source: TaskState, target: TaskState) -> Transition:
    if source in TERMINAL_STATES:
        raise ValueError(f"Cannot leave terminal state {source!s}")
    if not can_transition(source, target):
        raise ValueError(f"Invalid task transition: {source!s} -> {target!s}")
    return Transition(source=source, target=target, reason="valid")
