from __future__ import annotations

from typing import Annotated

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from resilient_agents.common.security import SQLiteReplayProtector, verify_notification
from resilient_agents.common.settings import get_settings

settings = get_settings()

app = FastAPI(
    title="Client Webhook Receiver",
    description=(
        "Receives A2A push notifications, verifies JWT payload binding, "
        "and rejects replayed notifications with a durable jti store."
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

replay = SQLiteReplayProtector(settings.webhook_replay_store_path)
notifications: list[dict] = []


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok", "service": "webhook", "replayStore": settings.webhook_replay_store_path}


@app.post("/webhooks/a2a")
async def receive_a2a_notification(
    request: Request,
    authorization: Annotated[str | None, Header()] = None,
) -> JSONResponse:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing Bearer token")

    payload = await request.json()
    token = authorization.removeprefix("Bearer ").strip()
    try:
        claims = verify_notification(token, payload, replay)
    except Exception as exc:
        raise HTTPException(status_code=401, detail=str(exc)) from exc

    notifications.append({"claims": claims, "payload": payload})
    return JSONResponse({"accepted": True, "seq": claims.get("seq"), "taskId": claims.get("sub")})


@app.get("/notifications")
async def list_notifications() -> dict:
    return {"count": len(notifications), "notifications": notifications}


@app.delete("/notifications")
async def clear_notifications() -> dict[str, int]:
    count = len(notifications)
    notifications.clear()
    return {"deleted": count}
