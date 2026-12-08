"""Run a Worker that hosts the Workflow and Activities."""

import asyncio
import logging
import os

from temporalio.client import Client
from temporalio.worker import Worker

from durable_agent import TASK_QUEUE
from durable_agent.activities import (
    draft_plan,
    execute_approved_action,
    gather_context,
    notify,
)
from durable_agent.workflows import DurableAgentWorkflow


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    address = os.environ.get("TEMPORAL_ADDRESS", "localhost:7233")
    client = await Client.connect(address)
    worker = Worker(
        client,
        task_queue=TASK_QUEUE,
        workflows=[DurableAgentWorkflow],
        activities=[gather_context, draft_plan, execute_approved_action, notify],
    )
    logging.info("Worker pid=%s polling task queue %r at %s", os.getpid(), TASK_QUEUE, address)
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
