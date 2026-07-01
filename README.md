# concurrent

A Temporal workflow that runs `total_tasks` activities while allowing at most
`max_concurrency` of them to run at once — a true sliding window built on an
`asyncio.Semaphore` (deterministic under Temporal's workflow event loop).

## Layout

```
workflows/concurrent_tasks.py   # ConcurrentTasksWorkflow + input dataclass
activities/task_activities.py   # execute_task (sync activity, runs on a thread pool)
worker.py                       # runs the worker on the task queue
starter.py                      # kicks off one workflow (10 tasks, concurrency 3)
```

## Run

Requires a local Temporal server on `localhost:7233` (e.g. `temporal server start-dev`).

```bash
uv sync                  # create the venv and install deps

uv run worker.py         # terminal 1: start the worker
uv run starter.py        # terminal 2: start a workflow
```