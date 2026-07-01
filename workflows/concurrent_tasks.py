import asyncio
from dataclasses import dataclass
from datetime import timedelta

from temporalio import workflow

# Import activities through the sandbox pass-through.
with workflow.unsafe.imports_passed_through():
    from activities.task_activities import execute_task


@dataclass
class ConcurrentTasksInput:
    """The two things the end user specifies."""
    total_tasks: int      # how many tasks to run
    max_concurrency: int  # how many may run at the same time


@workflow.defn
class ConcurrentTasksWorkflow:
    def __init__(self) -> None:
        self._completed = 0

    @workflow.query
    def progress(self) -> int:
        """Optional: lets a client poll how many tasks have finished."""
        return self._completed

    @workflow.run
    async def run(self, params: ConcurrentTasksInput) -> list[str]:
        if params.max_concurrency < 1:
            raise ValueError("max_concurrency must be >= 1")

        # The gate: only `max_concurrency` coroutines can hold it at once.
        # asyncio.Semaphore is deterministic under Temporal's workflow loop.
        semaphore = asyncio.Semaphore(params.max_concurrency)

        async def run_one(task_id: int) -> str:
            # A task blocks here until a slot is free. As soon as any
            # in-flight activity finishes and releases the semaphore, the
            # next waiting task acquires it — a true sliding window.
            async with semaphore:
                result = await workflow.execute_activity(
                    execute_task,
                    task_id,
                    start_to_close_timeout=timedelta(minutes=5),
                )
            self._completed += 1
            return result

        # Launch all tasks; the semaphore bounds how many actually run.
        # Results come back in task order regardless of completion order.
        return await asyncio.gather(
            *(run_one(i) for i in range(params.total_tasks))
        )
