from resilient_agents.common.models import Artifact, Message, TaskState, TextPart
from resilient_agents.worker.store import TaskStore


async def test_replay_after_disconnect_returns_missed_events() -> None:
    store = TaskStore()
    task = await store.create_task(Message(role="user", parts=[TextPart(text="demo")]))

    await store.transition(task.id, TaskState.working, "started")
    await store.add_artifact(task.id, Artifact(name="a1", parts=[TextPart(text="first")]))
    await store.add_artifact(task.id, Artifact(name="a2", parts=[TextPart(text="second")]))
    await store.transition(task.id, TaskState.completed, "done")

    recovered = []
    async for event in store.stream_events(task.id, after_seq=1, include_snapshot=False):
        recovered.append(event)

    assert [event.seq for event in recovered] == [2, 3, 4]
    assert recovered[-1].status_update.status.state == TaskState.completed
