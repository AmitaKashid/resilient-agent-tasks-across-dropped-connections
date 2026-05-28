from __future__ import annotations

import asyncio
from typing import Annotated

from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse

from resilient_agents.common.models import (
    DeliveryStatus,
    Message,
    PushNotificationConfig,
    SendMessageRequest,
    TaskListResponse,
    TaskState,
    a2a_error,
)
from resilient_agents.common.settings import get_settings
from resilient_agents.common.sse import as_sse_bytes
from resilient_agents.worker.executor import WorkerExecutor
from resilient_agents.worker.notifier import PushNotifier
from resilient_agents.worker.store import TaskStore

A2A_MEDIA_TYPE = "application/a2a+json"

store = TaskStore()
settings = get_settings()
notifier = PushNotifier(store, settings=settings)
executor = WorkerExecutor(store, settings=settings, notifier=notifier)

app = FastAPI(
    title="Resilient Worker Agent",
    description=(
        "A2A-style worker that persists long-running tasks, streams replayable events, "
        "and delivers signed push notifications through an outbox."
    ),
    version="0.2.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[settings.cors_allow_origins] if settings.cors_allow_origins != "*" else ["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.on_event("startup")
async def start_outbox_worker() -> None:
    notifier.start_background_worker()


@app.on_event("shutdown")
async def stop_outbox_worker() -> None:
    await notifier.stop_background_worker()


def error(status_code: int, status: str, message: str, reason: str, **metadata: object) -> JSONResponse:
    return JSONResponse(
        status_code=status_code,
        content=a2a_error(status_code, status, message, reason, **metadata),
        media_type=A2A_MEDIA_TYPE,
    )


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok", "service": "worker", "storage": settings.storage_path}


@app.get("/.well-known/agent-card.json")
async def agent_card() -> dict:
    return {
        "name": "Resilient Worker Agent",
        "description": (
            "Runs long-lived tasks, streams progress, supports durable replay "
            "subscriptions and outbox-backed push notifications."
        ),
        "url": settings.worker_url,
        "version": "0.2.0",
        "protocolVersion": "1.0",
        "capabilities": {
            "streaming": True,
            "pushNotifications": True,
            "stateTransitionHistory": True,
            "durableEventReplay": True,
            "notificationOutbox": True,
        },
        "skills": [
            {
                "id": "resilient-task-execution",
                "name": "Resilient task execution",
                "description": "Execute a task in resumable checkpoints and recover missed events after disconnect.",
                "inputModes": ["text/plain"],
                "outputModes": ["text/plain", "application/json"],
            }
        ],
    }


@app.post("/message:send")
async def message_send(payload: SendMessageRequest) -> JSONResponse:
    if payload.message.task_id:
        try:
            task = await store.continue_with_input(payload.message.task_id, payload.message)
            return JSONResponse(task.model_dump(by_alias=True, mode="json"), media_type=A2A_MEDIA_TYPE)
        except KeyError:
            return error(404, "NOT_FOUND", "Task not found", "TASK_NOT_FOUND", taskId=payload.message.task_id)

    task = await store.create_task(payload.message)
    if payload.configuration.push_notification:
        await store.add_push_config(task.id, payload.configuration.push_notification)
    asyncio.create_task(executor.run(task.id))
    return JSONResponse(task.model_dump(by_alias=True, mode="json"), media_type=A2A_MEDIA_TYPE)


@app.post("/message:stream")
async def message_stream(payload: SendMessageRequest) -> StreamingResponse:
    task = await store.create_task(payload.message)
    if payload.configuration.push_notification:
        await store.add_push_config(task.id, payload.configuration.push_notification)
    asyncio.create_task(executor.run(task.id))
    return StreamingResponse(
        as_sse_bytes(store.stream_events(task.id, after_seq=0, include_snapshot=True)),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.get("/tasks")
async def list_tasks(
    status: TaskState | None = None,
    context_id: Annotated[str | None, Query(alias="contextId")] = None,
    page_size: Annotated[int, Query(alias="pageSize", ge=1, le=100)] = 50,
    include_artifacts: Annotated[bool, Query(alias="includeArtifacts")] = True,
) -> JSONResponse:
    tasks = await store.list_tasks(status=status, context_id=context_id, include_artifacts=include_artifacts)
    selected = tasks[:page_size]
    response = TaskListResponse(tasks=selected, pageSize=page_size, totalSize=len(tasks), nextPageToken="")
    return JSONResponse(response.model_dump(by_alias=True, mode="json"), media_type=A2A_MEDIA_TYPE)


@app.get("/tasks/{task_id}")
async def get_task(task_id: str) -> JSONResponse:
    task = await store.get_task(task_id)
    if task is None:
        return error(404, "NOT_FOUND", "Task not found", "TASK_NOT_FOUND", taskId=task_id)
    return JSONResponse(task.model_dump(by_alias=True, mode="json"), media_type=A2A_MEDIA_TYPE)


@app.get("/tasks/{task_id}/checkpoint")
async def get_checkpoint(task_id: str) -> JSONResponse:
    try:
        checkpoint = await store.checkpoint(task_id)
    except KeyError:
        return error(404, "NOT_FOUND", "Task not found", "TASK_NOT_FOUND", taskId=task_id)
    return JSONResponse(checkpoint, media_type=A2A_MEDIA_TYPE)


@app.get("/tasks/{task_id}/events")
async def get_task_events(
    task_id: str,
    from_seq: Annotated[int, Query(alias="fromSeq", ge=0)] = 0,
) -> JSONResponse:
    try:
        events = await store.replay_events(task_id, after_seq=from_seq)
    except KeyError:
        return error(404, "NOT_FOUND", "Task not found", "TASK_NOT_FOUND", taskId=task_id)
    return JSONResponse(
        {
            "taskId": task_id,
            "fromSeq": from_seq,
            "events": [event.model_dump(by_alias=True, mode="json", exclude_none=True) for event in events],
        },
        media_type=A2A_MEDIA_TYPE,
    )


@app.post("/tasks/{task_id}:cancel")
async def cancel_task(task_id: str) -> JSONResponse:
    try:
        task = await store.cancel(task_id)
    except KeyError:
        return error(404, "NOT_FOUND", "Task not found", "TASK_NOT_FOUND", taskId=task_id)
    return JSONResponse(task.model_dump(by_alias=True, mode="json"), media_type=A2A_MEDIA_TYPE)


@app.post("/tasks/{task_id}:subscribe")
async def subscribe_task(
    task_id: str,
    request: Request,
    from_seq: Annotated[int, Query(alias="fromSeq", ge=0)] = 0,
    last_event_id: Annotated[str | None, Header(alias="Last-Event-ID")] = None,
) -> StreamingResponse:
    if await store.get_task(task_id) is None:
        raise HTTPException(status_code=404, detail="Task not found")

    after_seq = from_seq
    if last_event_id and last_event_id.isdigit():
        after_seq = max(after_seq, int(last_event_id))

    async def guarded_stream():
        async for event in store.stream_events(task_id, after_seq=after_seq, include_snapshot=True):
            if await request.is_disconnected():
                break
            yield event
            await asyncio.sleep(0)

    return StreamingResponse(
        as_sse_bytes(guarded_stream()),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@app.post("/tasks/{task_id}/pushNotificationConfigs")
async def create_push_config(task_id: str, config: PushNotificationConfig) -> JSONResponse:
    try:
        created = await store.add_push_config(task_id, config)
    except KeyError:
        return error(404, "NOT_FOUND", "Task not found", "TASK_NOT_FOUND", taskId=task_id)
    return JSONResponse(created.model_dump(by_alias=True, mode="json"), media_type=A2A_MEDIA_TYPE)


@app.get("/tasks/{task_id}/pushNotificationConfigs")
async def list_push_configs(task_id: str) -> JSONResponse:
    try:
        configs = await store.list_push_configs(task_id)
    except KeyError:
        return error(404, "NOT_FOUND", "Task not found", "TASK_NOT_FOUND", taskId=task_id)
    return JSONResponse(
        {"configs": [c.model_dump(by_alias=True, mode="json") for c in configs], "nextPageToken": ""},
        media_type=A2A_MEDIA_TYPE,
    )


@app.get("/tasks/{task_id}/pushNotificationConfigs/{config_id}")
async def get_push_config(task_id: str, config_id: str) -> JSONResponse:
    try:
        configs = await store.list_push_configs(task_id)
    except KeyError:
        return error(404, "NOT_FOUND", "Task not found", "TASK_NOT_FOUND", taskId=task_id)
    for config in configs:
        if config.id == config_id:
            return JSONResponse(config.model_dump(by_alias=True, mode="json"), media_type=A2A_MEDIA_TYPE)
    return error(404, "NOT_FOUND", "Push config not found", "PUSH_CONFIG_NOT_FOUND", taskId=task_id, configId=config_id)


@app.delete("/tasks/{task_id}/pushNotificationConfigs/{config_id}")
async def delete_push_config(task_id: str, config_id: str) -> JSONResponse:
    try:
        await store.delete_push_config(task_id, config_id)
    except KeyError:
        return error(
            404,
            "NOT_FOUND",
            "Push config not found",
            "PUSH_CONFIG_NOT_FOUND",
            taskId=task_id,
            configId=config_id,
        )
    return JSONResponse({}, media_type=A2A_MEDIA_TYPE)


@app.get("/admin/notification-outbox")
async def list_notification_outbox(
    status: DeliveryStatus | None = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
) -> JSONResponse:
    deliveries = await store.list_deliveries(status=status, limit=limit)
    return JSONResponse(
        {"deliveries": [d.model_dump(by_alias=True, mode="json") for d in deliveries]},
        media_type=A2A_MEDIA_TYPE,
    )


@app.post("/admin/notification-outbox:drain")
async def drain_notification_outbox() -> JSONResponse:
    processed = await notifier.drain_once()
    return JSONResponse({"processed": processed}, media_type=A2A_MEDIA_TYPE)
