from pathlib import Path

from resilient_agents.common.models import Artifact, Message, TaskState, TextPart
from resilient_agents.worker.store import TaskStore


def db(tmp_path: Path) -> str:
    return str(tmp_path / "tasks.sqlite3")


async def test_reconnect_from_future_sequence_on_terminal_task_returns_no_events(tmp_path: Path) -> None:
    store = TaskStore(db_path=db(tmp_path))
    task = await store.create_task(Message(role="user", parts=[TextPart(text="future")]))
    await store.transition(task.id, TaskState.working, "started")
    await store.transition(task.id, TaskState.completed, "done")

    events = []
    async for event in store.stream_events(task.id, after_seq=100, include_snapshot=False):
        events.append(event)

    assert events == []


async def test_reconnect_can_skip_snapshot_and_replay_only_missed_events(tmp_path: Path) -> None:
    store = TaskStore(db_path=db(tmp_path))
    task = await store.create_task(Message(role="user", parts=[TextPart(text="skip snapshot")]))
    await store.transition(task.id, TaskState.working, "started")
    await store.add_artifact(task.id, Artifact(name="a1", parts=[TextPart(text="one")]))
    await store.add_artifact(task.id, Artifact(name="a2", parts=[TextPart(text="two")]))
    await store.transition(task.id, TaskState.completed, "done")

    events = []
    async for event in store.stream_events(task.id, after_seq=2, include_snapshot=False):
        events.append(event)

    assert [event.seq for event in events] == [3, 4]
    assert events[0].artifact_update.artifact.name == "a2"


async def test_snapshot_does_not_advance_replay_cursor(tmp_path: Path) -> None:
    store = TaskStore(db_path=db(tmp_path))
    task = await store.create_task(Message(role="user", parts=[TextPart(text="snapshot")]))
    snapshot = await store.snapshot_event(task.id)

    assert snapshot.seq is None
    assert snapshot.task.id == task.id
