import time

from temporalio import activity


@activity.defn
def execute_task(task_id: int) -> str:
    """A stand-in for whatever real work each task performs.

    This is a sync activity (safe default). The Worker runs it on a
    ThreadPoolExecutor, so multiple copies can run in parallel threads.
    Replace the body with your real work (an API call, a computation, etc.).
    """
    activity.logger.info(f"Task {task_id}: starting")
    time.sleep(2)  # simulate work
    activity.logger.info(f"Task {task_id}: done")
    return f"task-{task_id}-result"
