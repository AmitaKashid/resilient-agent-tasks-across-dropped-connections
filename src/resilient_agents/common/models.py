from __future__ import annotations

from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Literal
from uuid import uuid4

from pydantic import BaseModel, Field, HttpUrl, model_validator


def now_iso() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


class TaskState(StrEnum):
    submitted = "submitted"
    working = "working"
    input_required = "input-required"
    completed = "completed"
    canceled = "canceled"
    failed = "failed"
    unknown = "unknown"


TERMINAL_STATES = {TaskState.completed, TaskState.canceled, TaskState.failed}


class TextPart(BaseModel):
    kind: Literal["text"] = "text"
    text: str


class DataPart(BaseModel):
    kind: Literal["data"] = "data"
    data: dict[str, Any]


Part = TextPart | DataPart


class Message(BaseModel):
    message_id: str = Field(default_factory=lambda: str(uuid4()), alias="messageId")
    role: Literal["user", "agent"]
    parts: list[Part]
    task_id: str | None = Field(default=None, alias="taskId")
    context_id: str | None = Field(default=None, alias="contextId")
    reference_task_ids: list[str] = Field(default_factory=list, alias="referenceTaskIds")
    metadata: dict[str, Any] = Field(default_factory=dict)

    model_config = {"populate_by_name": True}

    def text(self) -> str:
        return "\n".join(part.text for part in self.parts if isinstance(part, TextPart))


class TaskStatus(BaseModel):
    state: TaskState
    message: Message | None = None
    timestamp: str = Field(default_factory=now_iso)


class Artifact(BaseModel):
    artifact_id: str = Field(default_factory=lambda: str(uuid4()), alias="artifactId")
    name: str | None = None
    description: str | None = None
    parts: list[Part]
    metadata: dict[str, Any] = Field(default_factory=dict)

    model_config = {"populate_by_name": True}


class Task(BaseModel):
    id: str = Field(default_factory=lambda: str(uuid4()))
    context_id: str = Field(default_factory=lambda: str(uuid4()), alias="contextId")
    status: TaskStatus
    history: list[Message] = Field(default_factory=list)
    artifacts: list[Artifact] = Field(default_factory=list)
    metadata: dict[str, Any] = Field(default_factory=dict)

    model_config = {"populate_by_name": True}


class TaskStatusUpdateEvent(BaseModel):
    task_id: str = Field(alias="taskId")
    context_id: str = Field(alias="contextId")
    status: TaskStatus
    metadata: dict[str, Any] = Field(default_factory=dict)

    model_config = {"populate_by_name": True}


class TaskArtifactUpdateEvent(BaseModel):
    task_id: str = Field(alias="taskId")
    context_id: str = Field(alias="contextId")
    artifact: Artifact
    append: bool = False
    last_chunk: bool = Field(default=False, alias="lastChunk")
    metadata: dict[str, Any] = Field(default_factory=dict)

    model_config = {"populate_by_name": True}


class StreamResponse(BaseModel):
    task: Task | None = None
    message: Message | None = None
    status_update: TaskStatusUpdateEvent | None = Field(default=None, alias="statusUpdate")
    artifact_update: TaskArtifactUpdateEvent | None = Field(default=None, alias="artifactUpdate")
    seq: int | None = None

    model_config = {"populate_by_name": True}

    @model_validator(mode="after")
    def exactly_one_payload(self) -> "StreamResponse":
        payloads = [self.task, self.message, self.status_update, self.artifact_update]
        if sum(x is not None for x in payloads) != 1:
            raise ValueError("StreamResponse must contain exactly one payload")
        return self


class PushAuthentication(BaseModel):
    scheme: str = "Bearer"
    credentials: str | None = None


class PushNotificationConfig(BaseModel):
    id: str = Field(default_factory=lambda: str(uuid4()))
    task_id: str | None = Field(default=None, alias="taskId")
    url: HttpUrl | str
    token: str | None = None
    authentication: PushAuthentication | None = None

    model_config = {"populate_by_name": True}




class DeliveryStatus(StrEnum):
    pending = "pending"
    delivering = "delivering"
    delivered = "delivered"
    failed = "failed"
    dead_lettered = "dead-lettered"


class NotificationDelivery(BaseModel):
    id: str
    task_id: str = Field(alias="taskId")
    seq: int
    config_id: str = Field(alias="configId")
    url: str
    status: DeliveryStatus
    attempts: int = 0
    next_attempt_at: str = Field(alias="nextAttemptAt")
    last_error: str | None = Field(default=None, alias="lastError")
    created_at: str = Field(alias="createdAt")
    updated_at: str = Field(alias="updatedAt")

    model_config = {"populate_by_name": True}


class SendMessageConfiguration(BaseModel):
    accepted_output_modes: list[str] = Field(default_factory=lambda: ["text/plain"], alias="acceptedOutputModes")
    push_notification: PushNotificationConfig | None = Field(default=None, alias="pushNotification")
    metadata: dict[str, Any] = Field(default_factory=dict)

    model_config = {"populate_by_name": True}


class SendMessageRequest(BaseModel):
    message: Message
    configuration: SendMessageConfiguration = Field(default_factory=SendMessageConfiguration)
    metadata: dict[str, Any] = Field(default_factory=dict)


class TaskListResponse(BaseModel):
    tasks: list[Task]
    next_page_token: str = Field(default="", alias="nextPageToken")
    page_size: int = Field(alias="pageSize")
    total_size: int = Field(alias="totalSize")

    model_config = {"populate_by_name": True}


class ErrorInfo(BaseModel):
    type_: str = Field(default="type.googleapis.com/google.rpc.ErrorInfo", alias="@type")
    reason: str
    domain: str = "a2a-protocol.org"
    metadata: dict[str, Any] = Field(default_factory=dict)

    model_config = {"populate_by_name": True}


class A2AErrorBody(BaseModel):
    error: dict[str, Any]


def a2a_error(status_code: int, status: str, message: str, reason: str, **metadata: Any) -> dict[str, Any]:
    return {
        "error": {
            "code": status_code,
            "status": status,
            "message": message,
            "details": [
                ErrorInfo(reason=reason, metadata={"timestamp": now_iso(), **metadata}).model_dump(
                    by_alias=True
                )
            ],
        }
    }
