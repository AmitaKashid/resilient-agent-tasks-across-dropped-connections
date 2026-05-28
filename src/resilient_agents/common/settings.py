from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _float_env(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)))
    except ValueError:
        return default


def _int_env(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except ValueError:
        return default


def _path_env(name: str, default: str) -> str:
    value = os.getenv(name, default)
    if value.startswith("sqlite:///"):
        value = value.removeprefix("sqlite:///")
    if value not in {":memory:", ""}:
        Path(value).parent.mkdir(parents=True, exist_ok=True)
    return value


@dataclass(frozen=True)
class Settings:
    push_jwt_secret: str = os.getenv("PUSH_JWT_SECRET", "dev-only-change-me-32-byte-secret")
    push_jwt_issuer: str = os.getenv("PUSH_JWT_ISSUER", "resilient-worker")
    push_jwt_audience: str = os.getenv("PUSH_JWT_AUDIENCE", "resilient-client-webhook")
    worker_url: str = os.getenv("WORKER_URL", "http://localhost:8001")
    webhook_url: str = os.getenv("WEBHOOK_URL", "http://localhost:8003/webhooks/a2a")
    task_step_delay_seconds: float = _float_env("TASK_STEP_DELAY_SECONDS", 0.4)
    tool_gateway_mode: str = os.getenv("TOOL_GATEWAY_MODE", "local")
    mcp_server_url: str = os.getenv("MCP_SERVER_URL", "http://localhost:8002/mcp")
    storage_path: str = _path_env("TASK_STORE_PATH", "./runtime/resilient_tasks.sqlite3")
    webhook_replay_store_path: str = _path_env("WEBHOOK_REPLAY_STORE_PATH", "./runtime/webhook_replay.sqlite3")
    notification_retry_base_seconds: int = _int_env("NOTIFICATION_RETRY_BASE_SECONDS", 2)
    notification_max_attempts: int = _int_env("NOTIFICATION_MAX_ATTEMPTS", 5)
    notification_worker_interval_seconds: float = _float_env("NOTIFICATION_WORKER_INTERVAL_SECONDS", 1.0)
    cors_allow_origins: str = os.getenv("CORS_ALLOW_ORIGINS", "*")
    otel_enabled: bool = os.getenv("OTEL_ENABLED", "false").lower() in {"1", "true", "yes"}


def get_settings() -> Settings:
    return Settings()
