"""The durable AI-agent Workflow.

Flow:
  1. gather_context (Activity, retried automatically on transient failure)
  2. draft_plan     (Activity that calls the LLM; the LLM is mocked by default)
  3. wait for a human decision delivered by the ``submit_decision`` Signal,
     with a Temporal timer; if the timer fires first, escalate and keep waiting
  4. if approved: execute_approved_action (Activity, idempotent via a key)
  5. return an AgentResult

State (stage, decision, escalation flag) lives in the Workflow. Temporal
persists every step in the Event History, so if the Worker dies the Workflow
is replayed on another Worker and continues exactly where it left off.
"""

import asyncio
from datetime import timedelta
from typing import List, Optional

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from durable_agent.activities import (
        ExecuteInput,
        NotifyInput,
        PlanInput,
        draft_plan,
        execute_approved_action,
        gather_context,
        notify,
    )
    from durable_agent.models import (
        AgentPlan,
        AgentRequest,
        AgentResult,
        ApprovalDecision,
        ExecutionReceipt,
        WorkflowStatus,
    )

DEFAULT_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(seconds=10),
    maximum_attempts=5,
)


@workflow.defn
class DurableAgentWorkflow:
    def __init__(self) -> None:
        self._stage = "starting"
        self._decision: Optional[ApprovalDecision] = None
        self._escalated = False
        self._plan: Optional[AgentPlan] = None
        self._history: List[str] = []

    # ----- helpers -------------------------------------------------------
    def _set_stage(self, stage: str) -> None:
        self._stage = stage
        self._history.append(stage)
        workflow.logger.info("stage -> %s", stage)

    # ----- Signal: human approval ----------------------------------------
    @workflow.signal
    def submit_decision(self, decision: ApprovalDecision) -> None:
        """A human (or an upstream approval tool) sends approve/reject here."""
        if self._decision is None:
            self._decision = decision
            workflow.logger.info(
                "decision received: approved=%s by %s", decision.approved, decision.approver
            )

    # ----- Query: read-only status ---------------------------------------
    @workflow.query
    def status(self) -> WorkflowStatus:
        return WorkflowStatus(
            stage=self._stage,
            escalated=self._escalated,
            plan_summary=self._plan.summary if self._plan else None,
            decision=(
                None
                if self._decision is None
                else ("approved" if self._decision.approved else "rejected")
            ),
            history=list(self._history),
        )

    # ----- main ----------------------------------------------------------
    @workflow.run
    async def run(self, request: AgentRequest) -> AgentResult:
        activity_opts = dict(
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=DEFAULT_RETRY,
        )

        # 1. Gather context (demonstrates automatic Activity retries).
        self._set_stage("gathering_context")
        context: str = await workflow.execute_activity(
            gather_context, request, **activity_opts
        )

        # 2. LLM planning step (runs as an Activity).
        self._set_stage("drafting_plan")
        self._plan = await workflow.execute_activity(
            draft_plan, PlanInput(request=request, context=context), **activity_opts
        )

        # 3. Human-in-the-loop: wait for a Signal, bounded by a durable timer.
        self._set_stage("awaiting_approval")
        if not await self._wait_for_decision(request.approval_timeout_seconds):
            self._escalated = True
            self._set_stage("escalated")
            await workflow.execute_activity(
                notify,
                NotifyInput(
                    request_id=request.request_id,
                    kind="escalation",
                    message="No approval received in time; escalating to the on-call approver.",
                ),
                **activity_opts,
            )
            self._set_stage("awaiting_approval_after_escalation")
            if not await self._wait_for_decision(request.escalation_timeout_seconds):
                self._set_stage("expired")
                return AgentResult(
                    request_id=request.request_id,
                    outcome="expired",
                    detail="No human decision arrived before the escalation window closed.",
                    plan=self._plan,
                    escalated=True,
                )

        assert self._decision is not None
        if not self._decision.approved:
            self._set_stage("rejected")
            return AgentResult(
                request_id=request.request_id,
                outcome="rejected",
                detail=f"Rejected by {self._decision.approver}: {self._decision.note}".strip(),
                plan=self._plan,
                decision=self._decision,
                escalated=self._escalated,
            )

        # 4. Execute the approved action. The idempotency key is derived from
        #    the Workflow ID, which is stable across Worker crashes and replays.
        self._set_stage("executing")
        idempotency_key = f"{workflow.info().workflow_id}:apply_change"
        raw = await workflow.execute_activity(
            execute_approved_action,
            ExecuteInput(
                request_id=request.request_id,
                action=self._plan.summary if self._plan else request.task,
                idempotency_key=idempotency_key,
                simulate_crash_after_side_effect=request.simulate_crash_during_execution,
            ),
            # Short on purpose: if the Worker process dies mid-Activity, Temporal
            # notices when this timeout expires and retries on a healthy Worker.
            start_to_close_timeout=timedelta(seconds=10),
            retry_policy=RetryPolicy(
                initial_interval=timedelta(seconds=1),
                maximum_attempts=5,
            ),
        )
        receipt = ExecutionReceipt(
            idempotency_key=idempotency_key,
            action=self._plan.summary if self._plan else request.task,
            downstream_reference=raw["downstream_reference"],
            deduplicated=bool(raw["deduplicated"]),
            attempts=int(raw["attempt"]),
        )

        self._set_stage("completed")
        return AgentResult(
            request_id=request.request_id,
            outcome="executed",
            detail=f"Change applied as {receipt.downstream_reference}.",
            plan=self._plan,
            decision=self._decision,
            receipt=receipt,
            escalated=self._escalated,
        )

    async def _wait_for_decision(self, timeout_seconds: int) -> bool:
        """Return True if a decision arrived within the timeout, else False."""
        try:
            await workflow.wait_condition(
                lambda: self._decision is not None,
                timeout=timedelta(seconds=timeout_seconds),
            )
            return True
        except asyncio.TimeoutError:
            return False
