import asyncio
import uuid

from temporalio.client import Client

from workflows.concurrent_tasks import (
    ConcurrentTasksWorkflow,
    ConcurrentTasksInput,
)
from worker import TASK_QUEUE


async def main() -> None:
    client = await Client.connect("localhost:7233")

    # The end user's two inputs: 10 tasks, at most 3 running at once.
    result = await client.execute_workflow(
        ConcurrentTasksWorkflow.run,
        ConcurrentTasksInput(total_tasks=10, max_concurrency=3),
        id=f"concurrent-tasks-{uuid.uuid4()}",
        task_queue=TASK_QUEUE,
    )

    print(f"All {len(result)} tasks completed:")
    for r in result:
        print(f"  {r}")


if __name__ == "__main__":
    asyncio.run(main())
