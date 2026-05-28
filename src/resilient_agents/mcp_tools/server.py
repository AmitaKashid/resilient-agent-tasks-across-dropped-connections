from __future__ import annotations

from mcp.server.fastmcp import FastMCP

from resilient_agents.mcp_tools.local_tools import compile_report, execute_step, plan_task

mcp = FastMCP("Resilient Task Tools", json_response=True)


@mcp.tool()
def plan_resilient_task(goal: str, total_steps: int = 6) -> dict:
    """Plan a long-running task into small resumable units of work."""
    return plan_task(goal=goal, total_steps=total_steps)


@mcp.tool()
def execute_resilient_step(task_id: str, step_number: int, instruction: str) -> dict:
    """Execute a single idempotent task step and return a checkpoint."""
    return execute_step(task_id=task_id, step_number=step_number, instruction=instruction)


@mcp.tool()
def compile_resilient_report(task_id: str, findings: list[dict]) -> str:
    """Compile the final artifact from step-level findings."""
    return compile_report(task_id=task_id, findings=findings)


if __name__ == "__main__":
    mcp.run(transport="streamable-http")
