"""Pluggable "LLM" used by the planning Activity.

The default implementation is a deterministic mock, so the prototype runs with
no API keys and produces repeatable demo output. To plug in a real model, pass
any object with a ``draft_plan(task, context) -> AgentPlan`` method (for example
a thin wrapper around an OpenAI or Anthropic client) to ``set_planner``.

Note on determinism: the LLM call lives in an *Activity*, never in Workflow
code. Activities may be non-deterministic; their results are recorded in the
Workflow's Event History and reused on replay. That is how Temporal makes
non-deterministic AI calls safe inside a durable workflow.
"""

from typing import Protocol

from durable_agent.models import AgentPlan, PlanStep


class Planner(Protocol):
    def draft_plan(self, task: str, context: str) -> AgentPlan: ...


class MockPlanner:
    """Rule-based stand-in for an LLM planner."""

    model_name = "mock-llm"

    def draft_plan(self, task: str, context: str) -> AgentPlan:
        return AgentPlan(
            summary=f"Proposed remediation plan for: {task}",
            steps=[
                PlanStep(
                    name="gather_context",
                    description=f"Collect recent logs and config relevant to '{task}'.",
                ),
                PlanStep(
                    name="diagnose",
                    description="Identify the most likely root cause and blast radius.",
                ),
                PlanStep(
                    name="propose_change",
                    description="Draft the change (e.g. roll back a config, scale a service).",
                    requires_approval=True,
                ),
                PlanStep(
                    name="apply_change",
                    description="Apply the approved change through the change-management API.",
                    requires_approval=True,
                ),
            ],
            risk="medium",
            model=self.model_name,
        )


_planner: Planner = MockPlanner()


def set_planner(planner: Planner) -> None:
    global _planner
    _planner = planner


def get_planner() -> Planner:
    return _planner
