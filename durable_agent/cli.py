"""Tiny CLI to start a workflow, send the approval Signal, and Query status.

  python -m durable_agent.cli start  --id req-1 --task "checkout 5xx spike" [--crash]
  python -m durable_agent.cli status --id req-1
  python -m durable_agent.cli approve --id req-1 --approver alex [--reject --note "..."]
  python -m durable_agent.cli result --id req-1
  python -m durable_agent.cli ledger          # show the downstream idempotency ledger
"""

import argparse
import asyncio
import dataclasses
import json
import os

from temporalio.client import Client

from durable_agent import TASK_QUEUE, downstream
from durable_agent.models import AgentRequest, AgentResult, ApprovalDecision
from durable_agent.workflows import DurableAgentWorkflow


async def _client() -> Client:
    return await Client.connect(os.environ.get("TEMPORAL_ADDRESS", "localhost:7233"))


async def main() -> None:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("start")
    s.add_argument("--id", required=True)
    s.add_argument("--task", default="checkout service 5xx spike")
    s.add_argument("--crash", action="store_true", help="kill the worker after the side effect")
    s.add_argument("--approval-timeout", type=int, default=3600)
    s.add_argument("--escalation-timeout", type=int, default=86400)

    e = sub.add_parser("events", help="print the Event History (no worker needed)")
    e.add_argument("--id", required=True)

    st = sub.add_parser("status")
    st.add_argument("--id", required=True)

    a = sub.add_parser("approve")
    a.add_argument("--id", required=True)
    a.add_argument("--approver", default="alex")
    a.add_argument("--reject", action="store_true")
    a.add_argument("--note", default="")

    r = sub.add_parser("result")
    r.add_argument("--id", required=True)

    sub.add_parser("ledger")

    args = ap.parse_args()

    if args.cmd == "ledger":
        print(json.dumps(downstream.ledger_entries(), indent=2))
        return

    client = await _client()
    if args.cmd == "events":
        h = client.get_workflow_handle(args.id)
        async for ev in h.fetch_history_events():
            name = ev.WhichOneof("attributes") or ""
            name = name.replace("_event_attributes", "").upper()
            ts = ev.event_time.ToDatetime().strftime("%H:%M:%S")
            extra = ""
            if ev.HasField("activity_task_started_event_attributes"):
                a = ev.activity_task_started_event_attributes
                extra = f"  attempt={a.attempt}"
                if a.HasField("last_failure"):
                    extra += f"  last_failure={a.last_failure.message!r}"
            if ev.HasField("activity_task_scheduled_event_attributes"):
                extra = f"  activity={ev.activity_task_scheduled_event_attributes.activity_type.name}"
            if ev.HasField("workflow_execution_signaled_event_attributes"):
                extra = f"  signal={ev.workflow_execution_signaled_event_attributes.signal_name}"
            print(f"{ev.event_id:>4}  {ts}Z  {name}{extra}")
    elif args.cmd == "start":
        req = AgentRequest(
            request_id=args.id,
            task=args.task,
            approval_timeout_seconds=args.approval_timeout,
            escalation_timeout_seconds=args.escalation_timeout,
            simulate_crash_during_execution=args.crash,
        )
        handle = await client.start_workflow(
            DurableAgentWorkflow.run, req, id=args.id, task_queue=TASK_QUEUE
        )
        print(f"started workflow id={handle.id} run_id={handle.result_run_id}")
    elif args.cmd == "status":
        h = client.get_workflow_handle(args.id)
        print(json.dumps(dataclasses.asdict(await h.query(DurableAgentWorkflow.status)), indent=2))
    elif args.cmd == "approve":
        h = client.get_workflow_handle(args.id)
        await h.signal(
            DurableAgentWorkflow.submit_decision,
            ApprovalDecision(approved=not args.reject, approver=args.approver, note=args.note),
        )
        print("decision signal sent")
    elif args.cmd == "result":
        # result_type tells the data converter to rebuild the AgentResult dataclass.
        h = client.get_workflow_handle(args.id, result_type=AgentResult)
        res = await h.result()
        print(json.dumps(dataclasses.asdict(res), indent=2))


if __name__ == "__main__":
    asyncio.run(main())
