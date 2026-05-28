from __future__ import annotations

import json
from contextlib import AsyncExitStack
from dataclasses import dataclass
from typing import Any, Protocol

from resilient_agents.common.settings import get_settings
from resilient_agents.mcp_tools.local_tools import compile_report, execute_step, plan_task


@dataclass(frozen=True)
class PlannedStep:
    number: int
    title: str
    instruction: str


class ToolGateway(Protocol):
    async def plan(self, goal: str, total_steps: int) -> list[PlannedStep]: ...
    async def run_step(self, task_id: str, step: PlannedStep) -> dict: ...
    async def final_report(self, task_id: str, findings: list[dict]) -> str: ...


class LocalMCPCompatibleGateway:
    """Deterministic gateway with the same tool contract as the MCP server."""

    async def plan(self, goal: str, total_steps: int) -> list[PlannedStep]:
        result = plan_task(goal=goal, total_steps=total_steps)
        return [PlannedStep(**item) for item in result["steps"]]

    async def run_step(self, task_id: str, step: PlannedStep) -> dict:
        return execute_step(task_id=task_id, step_number=step.number, instruction=step.instruction)

    async def final_report(self, task_id: str, findings: list[dict]) -> str:
        return compile_report(task_id=task_id, findings=findings)


class RemoteMCPGateway:
    """Remote MCP client transport using the official MCP Python SDK when installed.

    This mode connects to a Streamable HTTP MCP server, initializes a ClientSession, and
    calls the same three tools that the local gateway uses. It is intentionally thin: the
    worker stays decoupled from tool implementation details and only depends on tool names
    plus structured arguments.
    """

    def __init__(self, server_url: str) -> None:
        self.server_url = server_url

    async def _call_tool(self, name: str, arguments: dict[str, Any]) -> Any:
        try:
            from mcp import ClientSession
            from mcp.client.streamable_http import streamablehttp_client
        except Exception as exc:  # pragma: no cover - depends on optional SDK install
            raise RuntimeError(
                "Remote MCP mode requires the official `mcp` Python SDK. "
                "Install project dependencies and run the MCP server with streamable HTTP."
            ) from exc

        async with AsyncExitStack() as stack:
            read_stream, write_stream, _ = await stack.enter_async_context(
                streamablehttp_client(self.server_url)
            )
            session = await stack.enter_async_context(ClientSession(read_stream, write_stream))
            await session.initialize()
            result = await session.call_tool(name, arguments=arguments)
            return self._extract_structured_result(result)

    @staticmethod
    def _extract_structured_result(result: Any) -> Any:
        if hasattr(result, "structuredContent") and result.structuredContent is not None:
            return result.structuredContent
        if hasattr(result, "structured_content") and result.structured_content is not None:
            return result.structured_content
        content = getattr(result, "content", None)
        if content:
            text = getattr(content[0], "text", None)
            if text is not None:
                try:
                    return json.loads(text)
                except json.JSONDecodeError:
                    return text
        return result

    async def plan(self, goal: str, total_steps: int) -> list[PlannedStep]:
        result = await self._call_tool(
            "plan_resilient_task", {"goal": goal, "total_steps": total_steps}
        )
        if isinstance(result, str):
            result = json.loads(result)
        return [PlannedStep(**item) for item in result["steps"]]

    async def run_step(self, task_id: str, step: PlannedStep) -> dict:
        result = await self._call_tool(
            "execute_resilient_step",
            {"task_id": task_id, "step_number": step.number, "instruction": step.instruction},
        )
        if isinstance(result, str):
            result = json.loads(result)
        return result

    async def final_report(self, task_id: str, findings: list[dict]) -> str:
        result = await self._call_tool(
            "compile_resilient_report", {"task_id": task_id, "findings": findings}
        )
        if isinstance(result, dict) and "text" in result:
            return str(result["text"])
        return str(result)


def build_tool_gateway(mode: str = "local") -> ToolGateway:
    normalized = mode.lower().strip()
    if normalized == "local":
        return LocalMCPCompatibleGateway()
    if normalized in {"remote", "mcp", "streamable-http"}:
        return RemoteMCPGateway(get_settings().mcp_server_url)
    raise ValueError(f"Unknown TOOL_GATEWAY_MODE={mode!r}; expected local or remote")
