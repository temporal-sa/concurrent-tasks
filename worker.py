import asyncio
import concurrent.futures

from temporalio.client import Client
from temporalio.worker import Worker

from activities.task_activities import execute_task
from workflows.concurrent_tasks import ConcurrentTasksWorkflow

TASK_QUEUE = "concurrent-tasks-queue"


async def main() -> None:
    client = await Client.connect("localhost:7233")

    # The thread pool sets the worker's *physical* parallelism for sync
    # activities. Keep it >= the largest max_concurrency you expect a single
    # workflow to request, or the worker becomes the bottleneck.
    with concurrent.futures.ThreadPoolExecutor(max_workers=100) as activity_executor:
        worker = Worker(
            client,
            task_queue=TASK_QUEUE,
            workflows=[ConcurrentTasksWorkflow],
            activities=[execute_task],
            activity_executor=activity_executor,
            # Optional global backstop across ALL workflows on this worker:
            # max_concurrent_activities=100,
        )
        print(f"Worker running on task queue '{TASK_QUEUE}'...")
        await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
