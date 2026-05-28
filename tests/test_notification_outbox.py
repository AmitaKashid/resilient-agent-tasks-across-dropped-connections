from datetime import UTC, datetime, timedelta
from pathlib import Path

from resilient_agents.common.models import DeliveryStatus, Message, PushNotificationConfig, TaskState, TextPart
from resilient_agents.worker.store import TaskStore


def db(tmp_path: Path) -> str:
    return str(tmp_path / "tasks.sqlite3")


async def test_status_transition_enqueues_notification_delivery(tmp_path: Path) -> None:
    store = TaskStore(db_path=db(tmp_path))
    task = await store.create_task(Message(role="user", parts=[TextPart(text="notify")]))
    await store.add_push_config(task.id, PushNotificationConfig(url="http://localhost:8003/webhooks/a2a"))

    event = await store.transition(task.id, TaskState.working, "started")
    deliveries = await store.enqueue_notifications_for_event(task.id, event.response)
    due = await store.due_deliveries()

    assert len(deliveries) == 1
    assert len(due) == 1
    delivery, payload = due[0]
    assert delivery.status == DeliveryStatus.pending
    assert payload["statusUpdate"]["status"]["state"] == "working"


async def test_delivery_can_be_marked_delivered(tmp_path: Path) -> None:
    store = TaskStore(db_path=db(tmp_path))
    task = await store.create_task(Message(role="user", parts=[TextPart(text="delivered")]))
    await store.add_push_config(task.id, PushNotificationConfig(url="http://localhost:8003/webhooks/a2a"))
    event = await store.transition(task.id, TaskState.working, "started")
    delivery = (await store.enqueue_notifications_for_event(task.id, event.response))[0]

    await store.mark_delivery_delivering(delivery.id)
    await store.mark_delivery_delivered(delivery.id)
    deliveries = await store.list_deliveries()

    assert deliveries[0].status == DeliveryStatus.delivered


async def test_delivery_failure_retries_then_dead_letters(tmp_path: Path) -> None:
    store = TaskStore(db_path=db(tmp_path))
    task = await store.create_task(Message(role="user", parts=[TextPart(text="retry")]))
    await store.add_push_config(task.id, PushNotificationConfig(url="http://localhost:8003/webhooks/a2a"))
    event = await store.transition(task.id, TaskState.working, "started")
    delivery = (await store.enqueue_notifications_for_event(task.id, event.response))[0]
    retry_at = (datetime.now(UTC) - timedelta(seconds=1)).isoformat().replace("+00:00", "Z")

    await store.mark_delivery_failed(delivery.id, error="boom", next_attempt_at=retry_at, max_attempts=2)
    failed_once = (await store.list_deliveries())[0]
    await store.mark_delivery_failed(delivery.id, error="boom again", next_attempt_at=retry_at, max_attempts=2)
    dead = (await store.list_deliveries())[0]

    assert failed_once.status == DeliveryStatus.failed
    assert dead.status == DeliveryStatus.dead_lettered
    assert dead.attempts == 2


async def test_outbox_filter_by_status(tmp_path: Path) -> None:
    store = TaskStore(db_path=db(tmp_path))
    task = await store.create_task(Message(role="user", parts=[TextPart(text="filter")]))
    await store.add_push_config(task.id, PushNotificationConfig(url="http://localhost:8003/webhooks/a2a"))
    event = await store.transition(task.id, TaskState.working, "started")
    delivery = (await store.enqueue_notifications_for_event(task.id, event.response))[0]
    await store.mark_delivery_delivered(delivery.id)

    delivered = await store.list_deliveries(status=DeliveryStatus.delivered)
    pending = await store.list_deliveries(status=DeliveryStatus.pending)

    assert len(delivered) == 1
    assert pending == []
