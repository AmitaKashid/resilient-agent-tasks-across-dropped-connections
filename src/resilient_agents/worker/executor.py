from __future__ import annotations

import asyncio
import logging

from resilient_agents.common.models import Artifact, DataPart, TaskState, TextPart, TERMINAL_STATES
from resilient_agents.common.observability import TraceRecorder
from resilient_agents.common.settings import Settings, get_settings
from resilient_agents.worker.mcp_gateway import ToolGateway, build_tool_gateway
from resilient_agents.worker.notifier import PushNotifier
from resilient_agents.worker.store import StoredEvent, TaskStore

logger = logging.getLogger(__name__)


class WorkerExecutor:
    def __init__(
        self,
        store: TaskStore,
        *,
        settings: Settings | None = None,
        gateway: ToolGateway | None = None,
        notifier: PushNotifier | None = None,
    ) -> None:
        self.store = store
        self.settings = settings or get_settings()
        self.gateway = gateway or build_tool_gateway(self.settings.tool_gateway_mode)
        self.notifier = notifier or PushNotifier(store, settings=self.settings)
        self.tracer = TraceRecorder(enabled=self.settings.otel_enabled)

    async def run(self, task_id: str, *, total_steps: int = 6) -> None:
        task = await self.store.get_task(task_id)
        if task is None:
            return
        goal = task.history[0].text() if task.history else "Run background task"
        findings: list[dict] = []

        try:
            await self._transition_and_notify(task_id, TaskState.working, "Worker accepted task and started execution")
            with self.tracer.span("mcp.plan", task_id=task_id):
                plan = await self.gateway.plan(goal, total_steps=total_steps)

            for step in plan:
                runtime = await self.store.get_runtime(task_id)
                if runtime is None or runtime.cancel_requested or runtime.task.status.state in TERMINAL_STATES:
                    return

                if "ask-input" in goal.lower() and step.number == 3:
                    await self._transition_and_notify(
                        task_id,
                        TaskState.input_required,
                        "Need a client confirmation before continuing step 3",
                    )
                    # Wait for /message:send continuation.
                    await runtime.waiting_input.get()
                    await self._transition_and_notify(
                        task_id,
                        TaskState.working,
                        "Client supplied the missing input; execution resumed",
                    )

                await asyncio.sleep(self.settings.task_step_delay_seconds)
                with self.tracer.span("mcp.run_step", task_id=task_id, step=step.number):
                    finding = await self.gateway.run_step(task_id, step)
                findings.append(finding)
                artifact = Artifact(
                    name=f"checkpoint-{step.number}",
                    description="Resumable task checkpoint emitted by the worker",
                    parts=[
                        DataPart(data=finding),
                        TextPart(text=finding["summary"]),
                    ],
                    metadata={"step": step.number, "checkpointKey": finding["checkpoint_key"]},
                )
                await self.store.add_artifact(task_id, artifact, append=True, last_chunk=False)

            with self.tracer.span("mcp.final_report", task_id=task_id):
                report = await self.gateway.final_report(task_id, findings)
            await self.store.add_artifact(
                task_id,
                Artifact(
                    name="final-report",
                    description="Final result assembled after all resumable steps completed",
                    parts=[TextPart(text=report)],
                    metadata={"artifactType": "final"},
                ),
                append=False,
                last_chunk=True,
            )
            await self._transition_and_notify(task_id, TaskState.completed, "Task completed successfully")
        except Exception as exc:
            logger.exception("worker execution failed", extra={"task_id": task_id})
            runtime = await self.store.get_runtime(task_id)
            if runtime and runtime.task.status.state not in TERMINAL_STATES:
                await self._transition_and_notify(task_id, TaskState.failed, f"Task failed: {exc}")

    async def _transition_and_notify(self, task_id: str, state: TaskState, text: str) -> StoredEvent:
        stored = await self.store.transition(task_id, state, text)
        await self.notifier.enqueue_for_event(task_id, stored.response)
        return stored
