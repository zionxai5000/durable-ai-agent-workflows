# durable-ai-agent-workflows

A personal reference prototype: a **human-in-the-loop AI agent** built on
[Temporal](https://temporal.io) with the **Python SDK** (`temporalio`).

It shows four things people usually have to build by hand for production agents:

1. **Automatic retries** of flaky steps (Activities), with a Retry Policy.
2. **Human approval** delivered to a running workflow by a **Signal**, plus a **Query** to read its status.
3. **Timer-based escalation** when nobody approves in time (a durable Temporal timer, not a cron job).
4. **Crash recovery without duplicate side effects**: kill the worker mid-execution, restart it, and the
   workflow resumes. An **idempotency key** stops the retried step from applying the change twice.

> This is a learning and demo prototype. I have not run Temporal in production. The "LLM" is a
> deterministic mock so the project runs with no API keys; it is pluggable (`durable_agent/llm.py`).
> The "downstream system" is a small JSON ledger on disk that behaves like an API that honors idempotency keys.

## Architecture

```mermaid
flowchart LR
    subgraph Client["Client / CLI"]
        C1["start workflow"]
        C2["Signal: submit_decision<br/>(approve / reject)"]
        C3["Query: status"]
    end

    subgraph Service["Temporal Service (dev server or Temporal Cloud)"]
        EH[("Event History<br/>per workflow")]
        TQ["Task Queue<br/>durable-agent-tq"]
    end

    subgraph Worker["Worker process (your code)"]
        W["DurableAgentWorkflow<br/>(deterministic orchestration)"]
        A1["Activity: gather_context<br/>(fails once -> retried)"]
        A2["Activity: draft_plan<br/>(LLM step, mocked/pluggable)"]
        A3["Activity: notify<br/>(escalation)"]
        A4["Activity: execute_approved_action<br/>(idempotency key)"]
    end

    LLM["LLM provider<br/>(mock by default)"]
    DS[("Downstream system<br/>idempotency ledger")]
    H["Human approver"]

    C1 --> Service
    C2 --> EH
    C3 -. reads state .-> W
    H --> C2
    Service <-->|poll tasks / report results| Worker
    W --> A1
    W --> A2 --> LLM
    W --> A3
    W --> A4 --> DS
```

### Workflow sequence

```mermaid
sequenceDiagram
    participant CLI as CLI / approver
    participant T as Temporal Service
    participant W as Worker (Workflow + Activities)
    participant D as Downstream system

    CLI->>T: start DurableAgentWorkflow(request)
    T->>W: workflow task
    W->>T: schedule gather_context
    Note over W: attempt 1 fails (simulated), Temporal retries -> attempt 2 OK
    W->>T: schedule draft_plan (LLM)
    W->>T: start approval timer, wait for Signal
    Note over W,T: worker can be killed here - state lives in Event History
    CLI->>T: Signal submit_decision(approved)
    T->>W: workflow task (replay + continue)
    W->>T: schedule execute_approved_action(idempotency_key)
    W->>D: apply change (recorded as CHG-0001)
    Note over W: worker killed AFTER side effect, BEFORE reporting completion
    T-->>T: start-to-close timeout -> retry Activity
    T->>W: execute_approved_action (attempt 2, same key)
    W->>D: key already applied -> return CHG-0001 (no duplicate)
    W->>T: workflow completed
```

## How it maps to Temporal concepts

| Concept | Where in this repo |
|---|---|
| Workflow (deterministic orchestration) | `durable_agent/workflows.py` → `DurableAgentWorkflow.run` |
| Activities (side effects, retries) | `durable_agent/activities.py` |
| Retry Policy | `DEFAULT_RETRY` in `workflows.py` |
| Signal (human decision) | `submit_decision` Signal handler |
| Query (read-only status) | `status` Query handler |
| Durable timer / escalation | `_wait_for_decision()` uses `workflow.wait_condition(..., timeout=...)` |
| Idempotency key | `f"{workflow.info().workflow_id}:apply_change"` passed to `execute_approved_action` |
| Event History | `python -m durable_agent.cli events --id <id>` |
| Testing with time skipping | `tests/test_workflow.py` |

## Quick start

Requirements: Python 3.10+ and the [Temporal CLI](https://docs.temporal.io/cli).

```bash
git clone https://github.com/zionxai5000/durable-ai-agent-workflows.git
cd durable-ai-agent-workflows
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
```

**Terminal 1: Temporal dev server** (Web UI at http://localhost:8233)

```bash
temporal server start-dev --ui-port 8233
```

**Terminal 2: worker**

```bash
python -m durable_agent.worker
```

**Terminal 3: drive the workflow**

```bash
python -m durable_agent.cli start   --id req-1 --task "checkout service 5xx spike"
python -m durable_agent.cli status  --id req-1          # Query: stage = awaiting_approval
python -m durable_agent.cli approve --id req-1 --approver alex   # Signal
python -m durable_agent.cli result  --id req-1
python -m durable_agent.cli events  --id req-1          # Event History (works with no worker)
python -m durable_agent.cli ledger                      # downstream idempotency ledger
```

Reject instead of approve: `python -m durable_agent.cli approve --id req-1 --reject --note "needs rollback plan"`.

## Scripted 5-minute demo

With the dev server running (Terminal 1), run:

```bash
./scripts/demo.sh          # pauses between scenes (press Enter)
AUTO=1 ./scripts/demo.sh   # runs straight through
```

| Time | Scene | What to say |
|---|---|---|
| 0:00–1:00 | **Start** the agent workflow | "The agent gathers context and asks the LLM for a plan. The context lookup fails once on purpose; Temporal retries it automatically. I didn't write retry code." |
| 1:00–2:00 | **Kill the worker** while it waits for approval | "The worker is gone, but the workflow isn't. The Event History is stored by the Temporal Service, including the approval timer. A workflow can wait minutes or months for a human." |
| 2:00–3:00 | **Restart the worker**, send the approval **Signal** | "The restarted worker replays the history and picks up exactly where it left off. The human decision arrives as a Signal." |
| 3:00–4:00 | Worker is **killed after the side effect** | "This is the nasty case: the downstream change was applied, but the worker died before it could report completion. Temporal doesn't know whether it happened." |
| 4:00–5:00 | Restart; **retry is deduplicated** | "Temporal retries the Activity. The idempotency key shows the change was already applied, so it returns the original reference. The ledger has exactly one entry. That's at-least-once execution made safe." |

Expected ending:

```
  outcome:             executed
  downstream ref:      CHG-0001
  idempotency key:     agent-HHMMSS:apply_change
  execute attempts:    2
  deduplicated retry:  True
```

## Tests

```bash
pytest -q
```

Seven tests, using Temporal's **time-skipping** test environment (`WorkflowEnvironment.start_time_skipping()`),
so hour-long approval timers complete in milliseconds:

| Test | Proves |
|---|---|
| `test_happy_path_approval_executes_once` | Plan → approval Signal → execute once |
| `test_activity_retry_after_transient_failure` | `gather_context` attempt 1 fails, attempt 2 succeeds |
| `test_rejection_skips_execution` | A rejection ends the workflow with no side effect |
| `test_timer_escalation_then_approval` | Approval timer fires → escalation → later approval still executes |
| `test_expires_when_no_decision_after_escalation` | Both timers fire → outcome `expired` |
| `test_crash_after_side_effect_does_not_duplicate` | Crash after side effect → retry → deduplicated, ledger has 1 entry |
| `test_execute_activity_is_idempotent_directly` | Same idempotency key twice → same downstream reference |

## Why durable execution for AI agents

- **Agents are long-running and bursty.** An agent loop can run for minutes, hours or days, call many
  tools, and pause for a person. Keeping that progress in process memory or in ad hoc status columns
  breaks when a pod restarts or a deploy rolls out.
- **LLM calls and tool calls fail.** Rate limits, timeouts and provider outages are normal. Temporal
  retries Activities by policy and records each successful result once, so the agent doesn't redo
  expensive model calls after a crash.
- **Humans are in the loop.** Approvals, reviews and escalations are Signals and durable timers, not
  polling jobs.
- **Side effects must not repeat.** Agents take actions (refunds, tickets, config changes). Activities run
  *at least once*, so actions that change external state need idempotency keys, exactly as this demo shows.
- **Auditability.** The Event History is a durable record of what the agent did and in what order, which
  matters for governance and debugging.
- **Honest caveat:** Temporal doesn't make the LLM deterministic. It makes the *orchestration around*
  the LLM reliable. The LLM call belongs in an Activity, whose result is stored in history and reused on replay.

## Project layout

```
durable_agent/
  workflows.py    DurableAgentWorkflow: stages, Signal, Query, timers, escalation
  activities.py   gather_context, draft_plan (LLM), execute_approved_action, notify
  llm.py          Pluggable planner (deterministic mock by default)
  downstream.py   Simulated downstream system + idempotency ledger (JSON on disk)
  worker.py       Worker entry point
  cli.py          start / status / approve / result / events / ledger
scripts/demo.sh   Scripted 5-minute crash-recovery demo
tests/            Time-skipping tests
```

## License

MIT
