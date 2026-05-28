from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any
from uuid import uuid4

from resilient_agents.common.models import (
    DeliveryStatus,
    NotificationDelivery,
    PushNotificationConfig,
    StreamResponse,
    Task,
    TaskState,
    now_iso,
)


class SQLiteTaskRepository:
    """Durable task/event/outbox store backed by SQLite.

    The runtime still uses asyncio Conditions for live subscribers, but the source of truth for
    task snapshots, replayable events, push configs, and notification delivery state is durable.
    This makes the disconnect story realistic: a client can recover from a broken SSE stream and,
    in development mode, from a worker restart as well.
    """

    def __init__(self, path: str = "./runtime/resilient_tasks.sqlite3") -> None:
        if path != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.path = path
        self.conn = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA foreign_keys=ON")
        self._init_schema()

    def close(self) -> None:
        self.conn.close()

    def _init_schema(self) -> None:
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS tasks (
                id TEXT PRIMARY KEY,
                context_id TEXT NOT NULL,
                state TEXT NOT NULL,
                task_json TEXT NOT NULL,
                cancel_requested INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_tasks_context ON tasks(context_id);
            CREATE INDEX IF NOT EXISTS idx_tasks_state ON tasks(state);

            CREATE TABLE IF NOT EXISTS task_events (
                task_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                response_json TEXT NOT NULL,
                created_at TEXT NOT NULL,
                PRIMARY KEY (task_id, seq),
                FOREIGN KEY (task_id) REFERENCES tasks(id) ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS push_notification_configs (
                id TEXT PRIMARY KEY,
                task_id TEXT NOT NULL,
                config_json TEXT NOT NULL,
                created_at TEXT NOT NULL,
                FOREIGN KEY (task_id) REFERENCES tasks(id) ON DELETE CASCADE
            );

            CREATE TABLE IF NOT EXISTS notification_outbox (
                id TEXT PRIMARY KEY,
                task_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                config_id TEXT NOT NULL,
                url TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                status TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                next_attempt_at TEXT NOT NULL,
                last_error TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                FOREIGN KEY (task_id) REFERENCES tasks(id) ON DELETE CASCADE
            );

            CREATE INDEX IF NOT EXISTS idx_outbox_due
            ON notification_outbox(status, next_attempt_at, attempts);
            """
        )

    @staticmethod
    def _dump(obj: Any) -> str:
        if hasattr(obj, "model_dump"):
            obj = obj.model_dump(by_alias=True, mode="json", exclude_none=True)
        return json.dumps(obj, sort_keys=True, separators=(",", ":"))

    @staticmethod
    def _load(value: str) -> dict[str, Any]:
        return json.loads(value)

    def save_task(self, task: Task, *, cancel_requested: bool = False) -> None:
        now = now_iso()
        payload = self._dump(task)
        self.conn.execute(
            """
            INSERT INTO tasks (id, context_id, state, task_json, cancel_requested, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
                context_id=excluded.context_id,
                state=excluded.state,
                task_json=excluded.task_json,
                cancel_requested=excluded.cancel_requested,
                updated_at=excluded.updated_at
            """,
            (task.id, task.context_id, task.status.state.value, payload, int(cancel_requested), now, now),
        )

    def get_task(self, task_id: str) -> Task | None:
        row = self.conn.execute("SELECT task_json FROM tasks WHERE id = ?", (task_id,)).fetchone()
        if row is None:
            return None
        return Task.model_validate(self._load(row["task_json"]))

    def list_tasks(self, *, status: TaskState | None = None, context_id: str | None = None) -> list[Task]:
        clauses: list[str] = []
        params: list[Any] = []
        if status is not None:
            clauses.append("state = ?")
            params.append(status.value)
        if context_id is not None:
            clauses.append("context_id = ?")
            params.append(context_id)
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        rows = self.conn.execute(
            f"SELECT task_json FROM tasks{where} ORDER BY updated_at DESC", params
        ).fetchall()
        return [Task.model_validate(self._load(row["task_json"])) for row in rows]

    def set_cancel_requested(self, task_id: str, value: bool) -> None:
        self.conn.execute(
            "UPDATE tasks SET cancel_requested = ?, updated_at = ? WHERE id = ?",
            (int(value), now_iso(), task_id),
        )

    def get_cancel_requested(self, task_id: str) -> bool:
        row = self.conn.execute("SELECT cancel_requested FROM tasks WHERE id = ?", (task_id,)).fetchone()
        return bool(row and row["cancel_requested"])

    def append_event(self, task_id: str, response: StreamResponse) -> int:
        row = self.conn.execute(
            "SELECT COALESCE(MAX(seq), 0) AS max_seq FROM task_events WHERE task_id = ?", (task_id,)
        ).fetchone()
        seq = int(row["max_seq"]) + 1
        response.seq = seq
        self.conn.execute(
            """
            INSERT INTO task_events (task_id, seq, response_json, created_at)
            VALUES (?, ?, ?, ?)
            """,
            (task_id, seq, self._dump(response), now_iso()),
        )
        return seq

    def list_events(self, task_id: str, *, after_seq: int = 0) -> list[StreamResponse]:
        rows = self.conn.execute(
            """
            SELECT response_json FROM task_events
            WHERE task_id = ? AND seq > ?
            ORDER BY seq ASC
            """,
            (task_id, after_seq),
        ).fetchall()
        return [StreamResponse.model_validate(self._load(row["response_json"])) for row in rows]

    def latest_seq(self, task_id: str) -> int:
        row = self.conn.execute(
            "SELECT COALESCE(MAX(seq), 0) AS max_seq FROM task_events WHERE task_id = ?", (task_id,)
        ).fetchone()
        return int(row["max_seq"] if row else 0)

    def add_push_config(self, task_id: str, config: PushNotificationConfig) -> PushNotificationConfig:
        config.task_id = task_id
        self.conn.execute(
            """
            INSERT INTO push_notification_configs (id, task_id, config_json, created_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET config_json = excluded.config_json
            """,
            (config.id, task_id, self._dump(config), now_iso()),
        )
        return config

    def list_push_configs(self, task_id: str) -> list[PushNotificationConfig]:
        rows = self.conn.execute(
            "SELECT config_json FROM push_notification_configs WHERE task_id = ? ORDER BY created_at ASC",
            (task_id,),
        ).fetchall()
        return [PushNotificationConfig.model_validate(self._load(row["config_json"])) for row in rows]

    def delete_push_config(self, task_id: str, config_id: str) -> bool:
        result = self.conn.execute(
            "DELETE FROM push_notification_configs WHERE task_id = ? AND id = ?", (task_id, config_id)
        )
        return result.rowcount > 0

    def enqueue_notification(
        self,
        *,
        task_id: str,
        seq: int,
        config: PushNotificationConfig,
        payload: dict[str, Any],
    ) -> NotificationDelivery:
        now = now_iso()
        delivery_id = str(uuid4())
        self.conn.execute(
            """
            INSERT INTO notification_outbox
            (id, task_id, seq, config_id, url, payload_json, status, attempts, next_attempt_at, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?)
            """,
            (
                delivery_id,
                task_id,
                seq,
                config.id,
                str(config.url),
                self._dump(payload),
                DeliveryStatus.pending.value,
                now,
                now,
                now,
            ),
        )
        return self.get_delivery(delivery_id)  # type: ignore[return-value]

    def get_delivery(self, delivery_id: str) -> NotificationDelivery | None:
        row = self.conn.execute(
            "SELECT * FROM notification_outbox WHERE id = ?", (delivery_id,)
        ).fetchone()
        return self._row_to_delivery(row) if row else None

    def due_deliveries(self, *, now: str, limit: int = 25) -> list[tuple[NotificationDelivery, dict[str, Any]]]:
        rows = self.conn.execute(
            """
            SELECT * FROM notification_outbox
            WHERE status IN (?, ?) AND next_attempt_at <= ?
            ORDER BY created_at ASC
            LIMIT ?
            """,
            (DeliveryStatus.pending.value, DeliveryStatus.failed.value, now, limit),
        ).fetchall()
        return [(self._row_to_delivery(row), self._load(row["payload_json"])) for row in rows]

    def mark_delivering(self, delivery_id: str) -> None:
        self.conn.execute(
            "UPDATE notification_outbox SET status = ?, updated_at = ? WHERE id = ?",
            (DeliveryStatus.delivering.value, now_iso(), delivery_id),
        )

    def mark_delivered(self, delivery_id: str) -> None:
        self.conn.execute(
            "UPDATE notification_outbox SET status = ?, updated_at = ? WHERE id = ?",
            (DeliveryStatus.delivered.value, now_iso(), delivery_id),
        )

    def mark_failed(
        self,
        delivery_id: str,
        *,
        error: str,
        next_attempt_at: str,
        max_attempts: int,
    ) -> None:
        row = self.conn.execute(
            "SELECT attempts FROM notification_outbox WHERE id = ?", (delivery_id,)
        ).fetchone()
        attempts = int(row["attempts"] if row else 0) + 1
        status = DeliveryStatus.dead_lettered.value if attempts >= max_attempts else DeliveryStatus.failed.value
        self.conn.execute(
            """
            UPDATE notification_outbox
            SET status = ?, attempts = ?, next_attempt_at = ?, last_error = ?, updated_at = ?
            WHERE id = ?
            """,
            (status, attempts, next_attempt_at, error[:500], now_iso(), delivery_id),
        )

    def list_deliveries(self, *, status: DeliveryStatus | None = None, limit: int = 100) -> list[NotificationDelivery]:
        if status is None:
            rows = self.conn.execute(
                "SELECT * FROM notification_outbox ORDER BY created_at DESC LIMIT ?", (limit,)
            ).fetchall()
        else:
            rows = self.conn.execute(
                "SELECT * FROM notification_outbox WHERE status = ? ORDER BY created_at DESC LIMIT ?",
                (status.value, limit),
            ).fetchall()
        return [self._row_to_delivery(row) for row in rows]

    @staticmethod
    def _row_to_delivery(row: sqlite3.Row) -> NotificationDelivery:
        return NotificationDelivery(
            id=row["id"],
            taskId=row["task_id"],
            seq=row["seq"],
            configId=row["config_id"],
            url=row["url"],
            status=row["status"],
            attempts=row["attempts"],
            nextAttemptAt=row["next_attempt_at"],
            lastError=row["last_error"],
            createdAt=row["created_at"],
            updatedAt=row["updated_at"],
        )
