from __future__ import annotations

import json
from typing import Annotated, Any

import httpx
from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from resilient_agents.common.settings import get_settings

settings = get_settings()

app = FastAPI(
    title="Coordinator Agent",
    description="A small A2A client/coordinator that starts worker tasks and demonstrates reconnect recovery.",
    version="0.2.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok", "service": "coordinator"}


@app.post("/demo/start")
async def start_demo(
    goal: str = "Build a resilient task that survives dropped connections",
    disconnect_after: Annotated[int, Query(ge=1)] = 3,
) -> JSONResponse:
    """Start a task, read a few SSE events, then intentionally close the stream."""
    request = {
        "message": {
            "role": "user",
            "parts": [{"kind": "text", "text": goal}],
        },
        "configuration": {
            "acceptedOutputModes": ["text/plain", "application/json"],
            "pushNotification": {
                "url": settings.webhook_url,
                "authentication": {"scheme": "Bearer"},
            },
        },
    }
    seen: list[dict[str, Any]] = []
    task_id: str | None = None
    last_seq = 0

    async with httpx.AsyncClient(timeout=None) as client:
        async with client.stream("POST", f"{settings.worker_url}/message:stream", json=request) as response:
            response.raise_for_status()
            async for line in response.aiter_lines():
                if not line.startswith("data: "):
                    continue
                event = json.loads(line.removeprefix("data: "))
                seen.append(event)
                if event.get("seq") is not None:
                    last_seq = max(last_seq, int(event["seq"]))
                if task := event.get("task"):
                    task_id = task["id"]
                if len(seen) >= disconnect_after:
                    break

    return JSONResponse(
        {
            "taskId": task_id,
            "lastSeqBeforeDisconnect": last_seq,
            "eventsSeenBeforeDisconnect": seen,
            "next": f"POST /demo/resubscribe?task_id={task_id}&from_seq={last_seq}",
        }
    )


@app.post("/demo/resubscribe")
async def resubscribe_demo(task_id: str, from_seq: int = 0, max_events: int = 20) -> JSONResponse:
    recovered: list[dict[str, Any]] = []
    last_seq = from_seq
    async with httpx.AsyncClient(timeout=None) as client:
        async with client.stream(
            "POST",
            f"{settings.worker_url}/tasks/{task_id}:subscribe",
            params={"fromSeq": from_seq},
        ) as response:
            response.raise_for_status()
            async for line in response.aiter_lines():
                if not line.startswith("data: "):
                    continue
                event = json.loads(line.removeprefix("data: "))
                recovered.append(event)
                if event.get("seq") is not None:
                    last_seq = max(last_seq, int(event["seq"]))
                if _is_terminal(event) or len(recovered) >= max_events:
                    break
    return JSONResponse({"taskId": task_id, "fromSeq": from_seq, "lastSeq": last_seq, "recovered": recovered})


@app.get("/worker/tasks/{task_id}")
async def get_worker_task(task_id: str) -> JSONResponse:
    async with httpx.AsyncClient(timeout=10) as client:
        result = await client.get(f"{settings.worker_url}/tasks/{task_id}")
        return JSONResponse(status_code=result.status_code, content=result.json())


def _is_terminal(event: dict[str, Any]) -> bool:
    status_update = event.get("statusUpdate")
    if not status_update:
        return False
    return status_update.get("status", {}).get("state") in {"completed", "failed", "canceled"}
