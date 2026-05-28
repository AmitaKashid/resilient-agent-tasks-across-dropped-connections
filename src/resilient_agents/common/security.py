from __future__ import annotations

import hashlib
import json
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import jwt

from resilient_agents.common.settings import Settings, get_settings


def canonical_json(payload: dict) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"))


def event_hash(payload: dict) -> str:
    return hashlib.sha256(canonical_json(payload).encode()).hexdigest()


def sign_notification(
    payload: dict,
    *,
    task_id: str,
    seq: int,
    settings: Settings | None = None,
    expires_in_seconds: int = 120,
) -> str:
    settings = settings or get_settings()
    now = datetime.now(UTC)
    claims = {
        "iss": settings.push_jwt_issuer,
        "aud": settings.push_jwt_audience,
        "sub": task_id,
        "jti": str(uuid4()),
        "iat": int(now.timestamp()),
        "nbf": int(now.timestamp()),
        "exp": int((now + timedelta(seconds=expires_in_seconds)).timestamp()),
        "seq": seq,
        "event_hash": event_hash(payload),
    }
    return jwt.encode(claims, settings.push_jwt_secret, algorithm="HS256")


class ReplayProtector:
    def __init__(self) -> None:
        self._seen_jti: set[str] = set()

    def remember_once(self, jti: str, *, expires_at: int | None = None) -> bool:
        if jti in self._seen_jti:
            return False
        self._seen_jti.add(jti)
        return True


class SQLiteReplayProtector:
    """Persistent JWT replay protection for webhook receivers."""

    def __init__(self, path: str) -> None:
        if path != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS seen_jti (
                jti TEXT PRIMARY KEY,
                expires_at INTEGER NOT NULL,
                created_at INTEGER NOT NULL
            )
            """
        )

    def remember_once(self, jti: str, *, expires_at: int | None = None) -> bool:
        now = int(datetime.now(UTC).timestamp())
        self.conn.execute("DELETE FROM seen_jti WHERE expires_at < ?", (now,))
        try:
            self.conn.execute(
                "INSERT INTO seen_jti (jti, expires_at, created_at) VALUES (?, ?, ?)",
                (jti, expires_at or now + 3600, now),
            )
            return True
        except sqlite3.IntegrityError:
            return False


ReplayStore = ReplayProtector | SQLiteReplayProtector


def verify_notification(
    token: str,
    payload: dict,
    replay: ReplayStore,
    *,
    settings: Settings | None = None,
) -> dict:
    settings = settings or get_settings()
    claims = jwt.decode(
        token,
        settings.push_jwt_secret,
        algorithms=["HS256"],
        audience=settings.push_jwt_audience,
        issuer=settings.push_jwt_issuer,
    )
    if claims.get("event_hash") != event_hash(payload):
        raise ValueError("Notification payload hash does not match JWT event_hash")
    if not replay.remember_once(claims["jti"], expires_at=claims.get("exp")):
        raise ValueError("Replay detected: JWT jti already processed")
    return claims
