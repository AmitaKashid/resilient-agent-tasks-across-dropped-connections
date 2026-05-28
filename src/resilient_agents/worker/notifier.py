from __future__ import annotations

import asyncio
import logging
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx

from resilient_agents.common.models import NotificationDelivery, StreamResponse
from resilient_agents.common.security import sign_notification
from resilient_agents.common.settings import Settings, get_settings
from resilient_agents.worker.store import TaskStore

logger = logging.getLogger(__name__)


class PushNotifier:
    """Durable outbox delivery worker for A2A-style push notifications."""

    def __init__(self, store: TaskStore, settings: Settings | None = None) -> None:
        self.store = store
        self.settings = settings or get_settings()
        self._task: asyncio.Task | None = None
        self._stop = asyncio.Event()

    async def enqueue_for_event(self, task_id: str, response: StreamResponse) -> list[NotificationDelivery]:
        return await self.store.enqueue_notifications_for_event(task_id, response)

    async def drain_once(self, *, limit: int = 25) -> int:
        deliveries = await self.store.due_deliveries(limit=limit)
        delivered_or_failed = 0
        for delivery, payload in deliveries:
            await self._deliver(delivery, payload)
            delivered_or_failed += 1
        return delivered_or_failed

    def start_background_worker(self) -> None:
        if self._task is None or self._task.done():
            self._stop.clear()
            self._task = asyncio.create_task(self._run_loop())

    async def stop_background_worker(self) -> None:
        self._stop.set()
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def _run_loop(self) -> None:
        while not self._stop.is_set():
            try:
                await self.drain_once()
            except Exception:  # pragma: no cover - background loops should not kill the app
                logger.exception("notification outbox drain failed")
            await asyncio.sleep(self.settings.notification_worker_interval_seconds)

    async def _deliver(self, delivery: NotificationDelivery, payload: dict[str, Any]) -> None:
        await self.store.mark_delivery_delivering(delivery.id)
        token = sign_notification(
            payload,
            task_id=delivery.task_id,
            seq=delivery.seq,
            settings=self.settings,
        )
        headers = {
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/a2a+json",
            "X-A2A-Notification-Seq": str(delivery.seq),
            "X-A2A-Delivery-Id": delivery.id,
        }

        try:
            async with httpx.AsyncClient(timeout=10) as client:
                result = await client.post(delivery.url, json=payload, headers=headers)
                result.raise_for_status()
            await self.store.mark_delivery_delivered(delivery.id)
        except Exception as exc:  # pragma: no cover - real networks are nondeterministic
            delay = self._retry_delay_seconds(delivery.attempts)
            next_attempt = (datetime.now(UTC) + timedelta(seconds=delay)).isoformat().replace("+00:00", "Z")
            await self.store.mark_delivery_failed(
                delivery.id,
                error=str(exc),
                next_attempt_at=next_attempt,
                max_attempts=self.settings.notification_max_attempts,
            )
            logger.warning(
                "push notification delivery failed",
                extra={"delivery_id": delivery.id, "task_id": delivery.task_id, "error": str(exc)},
            )

    def _retry_delay_seconds(self, attempts: int) -> int:
        return self.settings.notification_retry_base_seconds * (2 ** max(attempts, 0))
