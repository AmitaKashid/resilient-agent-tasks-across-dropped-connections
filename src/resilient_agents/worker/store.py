from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from typing import Any

from resilient_agents.common.models import (
    Artifact,
    DeliveryStatus,
    Message,
    NotificationDelivery,
    PushNotificationConfig,
    StreamResponse,
    Task,
    TaskArtifactUpdateEvent,
    TaskState,
    TaskStatus,
    TaskStatusUpdateEvent,
    TERMINAL_STATES,
    now_iso,
)
from resilient_agents.common.settings import get_settings
from resilient_agents.common.state_machine import assert_transition
from resilient_agents.worker.persistence import SQLiteTaskRepository


@dataclass
class StoredEvent:
    seq: int
    response: StreamResponse


@dataclass
class RuntimeTask:
    task: Task
    condition: asyncio.Condition = field(default_factory=asyncio.Condition)
    cancel_requested: bool = False
    waiting_input: asyncio.Queue[Message] = field(default_factory=asyncio.Queue)


class TaskStore:
    """Async facade around a durable SQLite task/event/outbox repository."""

    def __init__(self, db_path: str | None = None, repository: SQLiteTaskRepository | None = None) -> None:
        self.repository = repository or SQLiteTaskRepository(db_path or get_settings().storage_path)
        self._runtime: dict[str, RuntimeTask] = {}
        self._lock = asyncio.Lock()

    async def create_task(self, message: Message) -> Task:
        context_id = message.context_id or message.metadata.get("contextId")
        task_kwargs = {
            "status": TaskStatus(state=TaskState.submitted),
            "history": [message],
            "metadata": {"createdAt": now_iso(), "storage": "sqlite"},
        }
        if context_id:
            task_kwargs["contextId"] = context_id
        task = Task(**task_kwargs)
        runtime = RuntimeTask(task=task)
        async with self._lock:
            self.repository.save_task(task)
            self._runtime[task.id] = runtime
        return task

    async def hydrate_task(self, task_id: str) -> RuntimeTask | None:
        async with self._lock:
            if task_id in self._runtime:
                return self._runtime[task_id]
            task = self.repository.get_task(task_id)
            if task is None:
                return None
            runtime = RuntimeTask(task=task, cancel_requested=self.repository.get_cancel_requested(task_id))
            self._runtime[task_id] = runtime
            return runtime

    async def get_runtime(self, task_id: str) -> RuntimeTask | None:
        return await self.hydrate_task(task_id)

    async def get_task(self, task_id: str) -> Task | None:
        runtime = await self.hydrate_task(task_id)
        return runtime.task if runtime else None

    async def list_tasks(
        self,
        *,
        status: TaskState | None = None,
        context_id: str | None = None,
        include_artifacts: bool = True,
    ) -> list[Task]:
        async with self._lock:
            tasks = self.repository.list_tasks(status=status, context_id=context_id)
        if not include_artifacts:
            return [task.model_copy(update={"artifacts": []}) for task in tasks]
        return tasks

    async def add_push_config(self, task_id: str, config: PushNotificationConfig) -> PushNotificationConfig:
        runtime = await self.hydrate_task(task_id)
        if runtime is None:
            raise KeyError(task_id)
        async with self._lock:
            return self.repository.add_push_config(task_id, config)

    async def list_push_configs(self, task_id: str) -> list[PushNotificationConfig]:
        if await self.hydrate_task(task_id) is None:
            raise KeyError(task_id)
        async with self._lock:
            return self.repository.list_push_configs(task_id)

    async def delete_push_config(self, task_id: str, config_id: str) -> None:
        if await self.hydrate_task(task_id) is None:
            raise KeyError(task_id)
        async with self._lock:
            deleted = self.repository.delete_push_config(task_id, config_id)
        if not deleted:
            raise KeyError(config_id)

    async def cancel(self, task_id: str) -> Task:
        runtime = await self.hydrate_task(task_id)
        if runtime is None:
            raise KeyError(task_id)
        runtime.cancel_requested = True
        async with self._lock:
            self.repository.set_cancel_requested(task_id, True)
        if runtime.task.status.state in TERMINAL_STATES:
            return runtime.task
        await self.transition(task_id, TaskState.canceled, "Cancellation requested by client")
        return runtime.task

    async def continue_with_input(self, task_id: str, message: Message) -> Task:
        runtime = await self.hydrate_task(task_id)
        if runtime is None:
            raise KeyError(task_id)
        runtime.task.history.append(message)
        async with self._lock:
            self.repository.save_task(runtime.task, cancel_requested=runtime.cancel_requested)
        await runtime.waiting_input.put(message)
        return runtime.task

    async def transition(self, task_id: str, state: TaskState, text: str) -> StoredEvent:
        runtime = await self.hydrate_task(task_id)
        if runtime is None:
            raise KeyError(task_id)
        assert_transition(runtime.task.status.state, state)
        message = Message(
            role="agent",
            parts=[{"kind": "text", "text": text}],
            taskId=task_id,
            contextId=runtime.task.context_id,
        )
        runtime.task.status = TaskStatus(state=state, message=message)
        event = TaskStatusUpdateEvent(
            taskId=task_id,
            contextId=runtime.task.context_id,
            status=runtime.task.status,
            metadata={"emittedAt": now_iso()},
        )
        stored = await self._append_event(runtime, StreamResponse(statusUpdate=event))
        return stored

    async def add_artifact(
        self,
        task_id: str,
        artifact: Artifact,
        *,
        append: bool = False,
        last_chunk: bool = False,
        metadata: dict[str, Any] | None = None,
    ) -> StoredEvent:
        runtime = await self.hydrate_task(task_id)
        if runtime is None:
            raise KeyError(task_id)
        runtime.task.artifacts.append(artifact)
        event = TaskArtifactUpdateEvent(
            taskId=task_id,
            contextId=runtime.task.context_id,
            artifact=artifact,
            append=append,
            lastChunk=last_chunk,
            metadata=metadata or {"emittedAt": now_iso()},
        )
        return await self._append_event(runtime, StreamResponse(artifactUpdate=event))

    async def snapshot_event(self, task_id: str) -> StreamResponse:
        runtime = await self.hydrate_task(task_id)
        if runtime is None:
            raise KeyError(task_id)
        return StreamResponse(task=runtime.task)

    async def checkpoint(self, task_id: str) -> dict[str, Any]:
        runtime = await self.hydrate_task(task_id)
        if runtime is None:
            raise KeyError(task_id)
        async with self._lock:
            latest_seq = self.repository.latest_seq(task_id)
            deliveries = self.repository.list_deliveries(limit=20)
        return {
            "taskId": task_id,
            "contextId": runtime.task.context_id,
            "state": runtime.task.status.state,
            "latestSeq": latest_seq,
            "artifactCount": len(runtime.task.artifacts),
            "cancelRequested": runtime.cancel_requested,
            "recentDeliveryCount": len(deliveries),
        }

    async def enqueue_notifications_for_event(
        self, task_id: str, response: StreamResponse
    ) -> list[NotificationDelivery]:
        configs = await self.list_push_configs(task_id)
        if not configs or response.seq is None:
            return []
        payload = response.model_dump(by_alias=True, mode="json", exclude_none=True)
        deliveries: list[NotificationDelivery] = []
        async with self._lock:
            for config in configs:
                deliveries.append(
                    self.repository.enqueue_notification(
                        task_id=task_id,
                        seq=response.seq,
                        config=config,
                        payload=payload,
                    )
                )
        return deliveries

    async def due_deliveries(self, *, limit: int = 25) -> list[tuple[NotificationDelivery, dict[str, Any]]]:
        async with self._lock:
            return self.repository.due_deliveries(now=now_iso(), limit=limit)

    async def mark_delivery_delivering(self, delivery_id: str) -> None:
        async with self._lock:
            self.repository.mark_delivering(delivery_id)

    async def mark_delivery_delivered(self, delivery_id: str) -> None:
        async with self._lock:
            self.repository.mark_delivered(delivery_id)

    async def mark_delivery_failed(
        self,
        delivery_id: str,
        *,
        error: str,
        next_attempt_at: str,
        max_attempts: int,
    ) -> None:
        async with self._lock:
            self.repository.mark_failed(
                delivery_id,
                error=error,
                next_attempt_at=next_attempt_at,
                max_attempts=max_attempts,
            )

    async def list_deliveries(
        self, *, status: DeliveryStatus | None = None, limit: int = 100
    ) -> list[NotificationDelivery]:
        async with self._lock:
            return self.repository.list_deliveries(status=status, limit=limit)

    async def _append_event(self, runtime: RuntimeTask, response: StreamResponse) -> StoredEvent:
        async with runtime.condition:
            async with self._lock:
                seq = self.repository.append_event(runtime.task.id, response)
                self.repository.save_task(runtime.task, cancel_requested=runtime.cancel_requested)
            stored = StoredEvent(seq=seq, response=response)
            runtime.condition.notify_all()
            return stored


    async def replay_events(self, task_id: str, *, after_seq: int = 0) -> list[StreamResponse]:
        if await self.hydrate_task(task_id) is None:
            raise KeyError(task_id)
        async with self._lock:
            return self.repository.list_events(task_id, after_seq=after_seq)

    async def stream_events(
        self,
        task_id: str,
        *,
        after_seq: int = 0,
        include_snapshot: bool = True,
    ) -> AsyncIterator[StreamResponse]:
        runtime = await self.hydrate_task(task_id)
        if runtime is None:
            raise KeyError(task_id)

        if include_snapshot:
            yield await self.snapshot_event(task_id)

        cursor = after_seq
        while True:
            async with self._lock:
                pending = self.repository.list_events(task_id, after_seq=cursor)
                latest_seq = self.repository.latest_seq(task_id)
            if not pending:
                if runtime.task.status.state in TERMINAL_STATES:
                    return
                async with runtime.condition:
                    try:
                        await asyncio.wait_for(runtime.condition.wait(), timeout=1.0)
                    except TimeoutError:
                        pass
                continue

            for event in pending:
                if event.seq is not None:
                    cursor = event.seq
                yield event
                if runtime.task.status.state in TERMINAL_STATES and cursor >= latest_seq:
                    return
