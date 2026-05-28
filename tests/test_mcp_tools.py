from resilient_agents.mcp_tools.local_tools import compile_report, execute_step, plan_task


def test_local_tools_have_stable_contract() -> None:
    plan = plan_task("resilient upload", total_steps=3)
    assert len(plan["steps"]) == 3
    finding = execute_step("task-1", 1, plan["steps"][0]["instruction"])
    assert finding["checkpoint_key"] == "task-1:step:1"
    report = compile_report("task-1", [finding])
    assert "Continuity guarantee" in report
