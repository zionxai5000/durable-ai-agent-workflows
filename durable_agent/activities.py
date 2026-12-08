"""Activities: the side-effecting, possibly non-deterministic steps.

Anything that talks to the outside world (LLMs, APIs, databases, email) belongs
in an Activity. Temporal retries Activities automatically according to a Retry
Policy, so Activities that change external state must be safe to run more than
once (idempotent).
"""

import os
import signal
from dataclasses import dataclass

from temporalio import activity
from temporalio.exceptions import ApplicationError

from durable_agent import downstream
from durable_agent.llm import get_planner
from durable_agent.models import AgentPlan, AgentRequest


@dataclass
class PlanInput:
    request: AgentRequest
    context: str


@dataclass
class ExecuteInput:
    request_id: str
    action: str
    idempotency_key: str
    simulate_crash_after_side_effect: bool = False


@dataclass
class NotifyInput:
    request_id: str
    kind: str  # "escalation" | "approved" | "rejected" | "expired"
    message: str


def _record_attempt(name: str, attempt: int) -> None:
    """Append to a small on-disk attempt log so the demo and tests can show
    exactly how many times Temporal ran each Activity."""
    with open(downstream.state_dir() / f"attempts-{name}.log", "a") as f:
        f.write(f"{attempt}\n")


@activity.defn
async def gather_context(request: AgentRequest) -> str:
    """Look up context for the task (logs, config, tickets). Fails once on
    purpose when requested, to show Temporal retrying the Activity."""
    attempt = activity.info().attempt
    _record_attempt("gather_context", attempt)
    if request.simulate_transient_context_failure and attempt == 1:
        activity.logger.warning("Simulated transient failure in gather_context (attempt 1)")
        raise ApplicationError("context store temporarily unavailable", type="TransientError")
    return f"context for '{request.task}': 3 related alerts, last deploy 42 min ago"


@activity.defn
async def draft_plan(inp: PlanInput) -> AgentPlan:
    """Ask the (mock or real) LLM to draft a plan. Non-deterministic by nature,
    which is fine inside an Activity."""
    return get_planner().draft_plan(inp.request.task, inp.context)


@activity.defn
async def execute_approved_action(inp: ExecuteInput) -> dict:
    """Apply the approved change to the downstream system, exactly once.

    The idempotency key is generated once by the Workflow (deterministically)
    and passed in, so every retry of this Activity carries the same key.
    """
    attempt = activity.info().attempt
    _record_attempt("execute_approved_action", attempt)
    reference, deduplicated = downstream.apply_change(inp.idempotency_key, inp.action)
    if deduplicated:
        activity.logger.info(
            "Idempotency key %s already applied as %s; not repeating the side effect",
            inp.idempotency_key,
            reference,
        )
    else:
        activity.logger.info("Applied '%s' to downstream system as %s", inp.action, reference)

    if (
        inp.simulate_crash_after_side_effect
        and not deduplicated
        and downstream.should_simulate_crash_once(inp.idempotency_key)
    ):
        mode = os.environ.get("DEMO_CRASH_MODE", "kill")
        activity.logger.error(
            "SIMULATED CRASH (%s): worker dies after the side effect was recorded "
            "but before the Activity reported completion",
            mode,
        )
        if mode == "kill":
            # Real process death: no cleanup, no completion report to Temporal.
            os.kill(os.getpid(), signal.SIGKILL)
        else:
            # In-process stand-in used by unit tests: the attempt fails after the
            # side effect, so Temporal must retry it.
            raise ApplicationError("simulated crash after side effect", type="SimulatedCrash")

    return {"downstream_reference": reference, "deduplicated": deduplicated, "attempt": attempt}



@activity.defn
async def notify(inp: NotifyInput) -> str:
    """Stand-in for an email/Slack notification (escalation, outcome)."""
    activity.logger.info("NOTIFY [%s] %s: %s", inp.kind, inp.request_id, inp.message)
    return f"notified:{inp.kind}"
