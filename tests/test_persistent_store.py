from pathlib import Path

from resilient_agents.common.models import Artifact, Message, PushNotificationConfig, TaskState, TextPart
from resilient_agents.worker.store import TaskStore


def db(tmp_path: Path) -> str:
    return str(tmp_path / "tasks.sqlite3")


async def test_task_and_events_survive_store_reconstruction(tmp_path: Path) -> None:
    path = db(tmp_path)
    store = TaskStore(db_path=path)
    task = await store.create_task(Message(role="user", parts=[TextPart(text="persist me")]))
    await store.transition(task.id, TaskState.working, "started")
    await store.add_artifact(task.id, Artifact(name="checkpoint", parts=[TextPart(text="saved")]))

    reloaded = TaskStore(db_path=path)
    task_after_restart = await reloaded.get_task(task.id)
    events = await reloaded.replay_events(task.id)

    assert task_after_restart is not None
    assert task_after_restart.id == task.id
    assert [event.seq for event in events] == [1, 2]
    assert events[1].artifact_update.artifact.name == "checkpoint"


async def test_push_configs_survive_store_reconstruction(tmp_path: Path) -> None:
    path = db(tmp_path)
    store = TaskStore(db_path=path)
    task = await store.create_task(Message(role="user", parts=[TextPart(text="notify")]))
    config = await store.add_push_config(task.id, PushNotificationConfig(url="http://localhost:8003/webhooks/a2a"))

    reloaded = TaskStore(db_path=path)
    configs = await reloaded.list_push_configs(task.id)

    assert len(configs) == 1
    assert configs[0].id == config.id


async def test_checkpoint_reports_latest_sequence_and_artifacts(tmp_path: Path) -> None:
    store = TaskStore(db_path=db(tmp_path))
    task = await store.create_task(Message(role="user", parts=[TextPart(text="checkpoint")]))
    await store.transition(task.id, TaskState.working, "started")
    await store.add_artifact(task.id, Artifact(name="a", parts=[TextPart(text="first")]))

    checkpoint = await store.checkpoint(task.id)

    assert checkpoint["latestSeq"] == 2
    assert checkpoint["artifactCount"] == 1
    assert checkpoint["state"] == TaskState.working


async def test_cancel_flag_is_persisted(tmp_path: Path) -> None:
    path = db(tmp_path)
    store = TaskStore(db_path=path)
    task = await store.create_task(Message(role="user", parts=[TextPart(text="cancel")]))
    await store.cancel(task.id)

    reloaded = TaskStore(db_path=path)
    runtime = await reloaded.get_runtime(task.id)

    assert runtime is not None
    assert runtime.cancel_requested is True
    assert runtime.task.status.state == TaskState.canceled


async def test_list_tasks_filters_by_state_and_context(tmp_path: Path) -> None:
    store = TaskStore(db_path=db(tmp_path))
    first = await store.create_task(Message(role="user", contextId="ctx-1", parts=[TextPart(text="one")]))
    second = await store.create_task(Message(role="user", contextId="ctx-2", parts=[TextPart(text="two")]))
    await store.transition(first.id, TaskState.working, "started")
    await store.transition(second.id, TaskState.working, "started")
    await store.transition(second.id, TaskState.completed, "done")

    working = await store.list_tasks(status=TaskState.working)
    ctx2 = await store.list_tasks(context_id="ctx-2")

    assert [task.id for task in working] == [first.id]
    assert [task.id for task in ctx2] == [second.id]


async def test_delete_missing_push_config_raises_key_error(tmp_path: Path) -> None:
    store = TaskStore(db_path=db(tmp_path))
    task = await store.create_task(Message(role="user", parts=[TextPart(text="missing config")]))

    try:
        await store.delete_push_config(task.id, "missing")
    except KeyError as exc:
        assert "missing" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("Expected KeyError")
