"""Workflow and Activity tests using Temporal's time-skipping test environment.

Run:  pytest -q
The test environment downloads a small test server binary on first run.
"""

import asyncio
import uuid
from datetime import timedelta

import pytest
from temporalio import activity
from temporalio.client import WorkflowFailureError
from temporalio.testing import ActivityEnvironment, WorkflowEnvironment
from temporalio.worker import Worker

from durable_agent import TASK_QUEUE, downstream
from durable_agent.activities import (
    ExecuteInput,
    draft_plan,
    execute_approved_action,
    gather_context,
    notify,
)
from durable_agent.models import AgentRequest, ApprovalDecision
from durable_agent.workflows import DurableAgentWorkflow

pytestmark = pytest.mark.asyncio

ALL_ACTIVITIES = [gather_context, draft_plan, execute_approved_action, notify]


def _id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


async def _wait_for_stage(handle, stage: str, tries: int = 100) -> None:
    for _ in range(tries):
        s = await handle.query(DurableAgentWorkflow.status)
        if s.stage == stage:
            return
        await asyncio.sleep(0.1)
    raise AssertionError(f"workflow never reached stage {stage!r}")


@pytest.fixture
async def env():
    async with await WorkflowEnvironment.start_time_skipping() as e:
        yield e


async def test_happy_path_approval_executes_once(env):
    async with Worker(env.client, task_queue=TASK_QUEUE, workflows=[DurableAgentWorkflow], activities=ALL_ACTIVITIES):
        wid = _id("happy")
        handle = await env.client.start_workflow(
            DurableAgentWorkflow.run,
            AgentRequest(request_id=wid, task="checkout 5xx spike"),
            id=wid,
            task_queue=TASK_QUEUE,
        )
        await _wait_for_stage(handle, "awaiting_approval")
        status = await handle.query(DurableAgentWorkflow.status)
        assert status.plan_summary and "checkout 5xx spike" in status.plan_summary
        assert status.decision is None

        await handle.signal(
            DurableAgentWorkflow.submit_decision,
            ApprovalDecision(approved=True, approver="alex"),
        )
        result = await handle.result()

    assert result.outcome == "executed"
    assert result.receipt is not None
    assert result.receipt.deduplicated is False
    assert len(downstream.ledger_entries()) == 1


async def test_activity_retry_after_transient_failure(env):
    """gather_context fails on attempt 1; Temporal retries it and the workflow proceeds."""
    async with Worker(env.client, task_queue=TASK_QUEUE, workflows=[DurableAgentWorkflow], activities=ALL_ACTIVITIES):
        wid = _id("retry")
        handle = await env.client.start_workflow(
            DurableAgentWorkflow.run,
            AgentRequest(request_id=wid, task="flaky context store", simulate_transient_context_failure=True),
            id=wid,
            task_queue=TASK_QUEUE,
        )
        await _wait_for_stage(handle, "awaiting_approval")
        attempts = downstream.attempts("gather_context")
        await handle.signal(DurableAgentWorkflow.submit_decision, ApprovalDecision(approved=True, approver="alex"))
        result = await handle.result()

    assert attempts == [1, 2], f"expected attempt 1 to fail and attempt 2 to succeed, got {attempts}"
    assert result.outcome == "executed"


async def test_rejection_skips_execution(env):
    async with Worker(env.client, task_queue=TASK_QUEUE, workflows=[DurableAgentWorkflow], activities=ALL_ACTIVITIES):
        wid = _id("reject")
        handle = await env.client.start_workflow(
            DurableAgentWorkflow.run,
            AgentRequest(request_id=wid, task="risky schema migration"),
            id=wid,
            task_queue=TASK_QUEUE,
        )
        await _wait_for_stage(handle, "awaiting_approval")
        await handle.signal(
            DurableAgentWorkflow.submit_decision,
            ApprovalDecision(approved=False, approver="alex", note="needs a rollback plan"),
        )
        result = await handle.result()

    assert result.outcome == "rejected"
    assert "rollback" in result.detail
    assert downstream.ledger_entries() == {}


async def test_timer_escalation_then_approval(env):
    """No decision before the approval timer -> escalation; approval after escalation still executes."""
    async with Worker(env.client, task_queue=TASK_QUEUE, workflows=[DurableAgentWorkflow], activities=ALL_ACTIVITIES):
        wid = _id("escalate")
        handle = await env.client.start_workflow(
            DurableAgentWorkflow.run,
            AgentRequest(
                request_id=wid,
                task="payment retries failing",
                approval_timeout_seconds=600,          # 10 minutes
                escalation_timeout_seconds=3600,       # 1 hour
            ),
            id=wid,
            task_queue=TASK_QUEUE,
        )
        await _wait_for_stage(handle, "awaiting_approval")
        await _wait_for_stage_after_skip(env, handle, "awaiting_approval_after_escalation", timedelta(minutes=11))
        status = await handle.query(DurableAgentWorkflow.status)
        assert status.escalated is True

        await handle.signal(DurableAgentWorkflow.submit_decision, ApprovalDecision(approved=True, approver="oncall"))
        result = await handle.result()

    assert result.outcome == "executed"
    assert result.escalated is True


async def _wait_for_stage_after_skip(env, handle, stage, skip):
    # Advancing the test clock fires the workflow's durable timer.
    await env.sleep(skip)
    await _wait_for_stage(handle, stage)


async def test_expires_when_no_decision_after_escalation(env):
    async with Worker(env.client, task_queue=TASK_QUEUE, workflows=[DurableAgentWorkflow], activities=ALL_ACTIVITIES):
        wid = _id("expired")
        handle = await env.client.start_workflow(
            DurableAgentWorkflow.run,
            AgentRequest(
                request_id=wid,
                task="abandoned change",
                approval_timeout_seconds=60,
                escalation_timeout_seconds=120,
            ),
            id=wid,
            task_queue=TASK_QUEUE,
        )
        result = await handle.result()  # time-skipping jumps past both timers

    assert result.outcome == "expired"
    assert result.escalated is True
    assert downstream.ledger_entries() == {}


async def test_crash_after_side_effect_does_not_duplicate():
    """Worker dies after the downstream change is recorded but before the Activity
    reports completion. Temporal retries the Activity; the idempotency key makes
    the retry return the original downstream reference instead of applying twice."""
    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with Worker(env.client, task_queue=TASK_QUEUE, workflows=[DurableAgentWorkflow], activities=ALL_ACTIVITIES):
            wid = _id("crash")
            handle = await env.client.start_workflow(
                DurableAgentWorkflow.run,
                AgentRequest(request_id=wid, task="restart payment workers", simulate_crash_during_execution=True),
                id=wid,
                task_queue=TASK_QUEUE,
            )
            await _wait_for_stage(handle, "awaiting_approval")
            await handle.signal(DurableAgentWorkflow.submit_decision, ApprovalDecision(approved=True, approver="alex"))
            result = await handle.result()

    assert result.outcome == "executed"
    assert result.receipt is not None
    assert result.receipt.attempts >= 2, "the execute Activity should have been retried after the crash"
    assert result.receipt.deduplicated is True, "the retry must detect the already-applied side effect"
    ledger = downstream.ledger_entries()
    assert len(ledger) == 1, f"side effect must be applied exactly once, ledger={ledger}"


async def test_execute_activity_is_idempotent_directly():
    """Call the execute Activity twice with the same idempotency key."""
    aenv = ActivityEnvironment()
    inp = ExecuteInput(request_id="r1", action="apply config", idempotency_key="wf-123:apply_change")
    first = await aenv.run(execute_approved_action, inp)
    second = await aenv.run(execute_approved_action, inp)
    assert first["deduplicated"] is False
    assert second["deduplicated"] is True
    assert first["downstream_reference"] == second["downstream_reference"]
    assert len(downstream.ledger_entries()) == 1
