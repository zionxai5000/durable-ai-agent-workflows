"""Dataclasses passed between the Workflow, Activities, Signals and Queries."""

from dataclasses import dataclass, field
from typing import List, Optional


@dataclass
class AgentRequest:
    """Input to the agent workflow."""

    request_id: str
    task: str
    requester: str = "demo-user"
    # How long to wait for a human decision before escalating (Temporal timer).
    approval_timeout_seconds: int = 3600
    # How long to keep waiting after escalation before expiring the request.
    escalation_timeout_seconds: int = 86400
    # When True, the plan's execution step crashes the worker once, right after
    # the downstream side effect is recorded, to demonstrate crash recovery.
    simulate_crash_during_execution: bool = False
    # When True, the "gather context" activity fails on its first attempt to
    # show Temporal's automatic Activity retries.
    simulate_transient_context_failure: bool = True


@dataclass
class PlanStep:
    name: str
    description: str
    requires_approval: bool = False


@dataclass
class AgentPlan:
    summary: str
    steps: List[PlanStep] = field(default_factory=list)
    risk: str = "medium"
    model: str = "mock-llm"


@dataclass
class ApprovalDecision:
    approved: bool
    approver: str
    note: str = ""


@dataclass
class ExecutionReceipt:
    idempotency_key: str
    action: str
    downstream_reference: str
    # True when this call found the side effect already recorded and did NOT
    # repeat it (i.e. a retry after a crash was made safe).
    deduplicated: bool = False
    attempts: int = 1


@dataclass
class AgentResult:
    request_id: str
    outcome: str  # "executed" | "rejected" | "expired"
    detail: str
    plan: Optional[AgentPlan] = None
    decision: Optional[ApprovalDecision] = None
    receipt: Optional[ExecutionReceipt] = None
    escalated: bool = False


@dataclass
class WorkflowStatus:
    stage: str
    escalated: bool
    plan_summary: Optional[str]
    decision: Optional[str]
    history: List[str] = field(default_factory=list)
