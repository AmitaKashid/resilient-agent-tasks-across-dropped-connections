import pytest

from resilient_agents.common.models import TaskState
from resilient_agents.common.state_machine import assert_transition, can_transition


def test_valid_lifecycle_transitions() -> None:
    assert can_transition(TaskState.submitted, TaskState.working)
    assert can_transition(TaskState.working, TaskState.input_required)
    assert can_transition(TaskState.input_required, TaskState.working)
    assert can_transition(TaskState.working, TaskState.completed)


def test_terminal_states_cannot_move() -> None:
    with pytest.raises(ValueError):
        assert_transition(TaskState.completed, TaskState.working)


def test_invalid_transition_is_rejected() -> None:
    with pytest.raises(ValueError):
        assert_transition(TaskState.submitted, TaskState.completed)
