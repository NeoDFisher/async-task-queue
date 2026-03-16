"""
task_queue/worker/worker.py
-----------------------------
Worker — polls the queue and executes tasks.

The worker runs in a loop:
  1. Claim the next pending task (atomic, safe for concurrent workers)
  2. Look up the handler in the registry
  3. Execute the handler with the task payload
  4. Mark the task completed or failed
  5. Sleep briefly if no tasks were available

On failure, the worker checks if retries remain and requeues
the task as pending if so — otherwise marks it permanently failed.
"""

from __future__ import annotations

import logging
import signal
import time
import traceback
from datetime import datetime

from task_queue.models.task import Task, TaskStatus
from task_queue.storage.database import TaskStore
from task_queue.worker.registry import TaskRegistry

logger = logging.getLogger("task_queue.worker")


class Worker:
    """
    Polls the task queue and executes tasks using registered handlers.

    Args:
        store:        The task store to poll.
        registry:     Registry of task name → handler mappings.
        poll_interval: Seconds to sleep when the queue is empty.
        worker_id:    Optional identifier for this worker instance.
    """

    def __init__(
        self,
        store:         TaskStore,
        registry:      TaskRegistry,
        poll_interval: float = 1.0,
        worker_id:     str   = "worker-1",
    ) -> None:
        self._store         = store
        self._registry      = registry
        self._poll_interval = poll_interval
        self._worker_id     = worker_id
        self._running       = False
        self._tasks_processed = 0

    def start(self) -> None:
        """Start the worker loop. Runs until stop() is called or Ctrl+C."""
        self._running = True

        signal.signal(signal.SIGINT,  self._handle_signal)
        signal.signal(signal.SIGTERM, self._handle_signal)

        logger.info(
            "Worker started",
            extra={
                "worker_id":    self._worker_id,
                "tasks":        self._registry.registered_tasks,
                "poll_interval": self._poll_interval,
            },
        )

        print(f"  Worker {self._worker_id} started — polling every {self._poll_interval}s")
        print(f"  Registered tasks: {', '.join(self._registry.registered_tasks) or 'none'}")
        print("  Press Ctrl+C to stop\n")

        while self._running:
            task = self._store.claim_next()

            if task is None:
                time.sleep(self._poll_interval)
                continue

            self._execute(task)

        logger.info(
            "Worker stopped",
            extra={
                "worker_id":        self._worker_id,
                "tasks_processed":  self._tasks_processed,
            },
        )
        print(f"\n  Worker stopped. Processed {self._tasks_processed} task(s).")

    def stop(self) -> None:
        """Signal the worker to stop after finishing the current task."""
        self._running = False

    def run_one(self) -> Task | None:
        """
        Claim and execute exactly one task.

        Useful for testing and for running workers in a cron job context.
        Returns the task that was processed, or None if the queue was empty.
        """
        task = self._store.claim_next()
        if task:
            self._execute(task)
        return task

    # ------------------------------------------------------------------
    # Private
    # ------------------------------------------------------------------

    def _execute(self, task: Task) -> None:
        """Execute a single task and update its status."""
        handler = self._registry.get(task.name)

        if handler is None:
            logger.error(
                "No handler registered for task",
                extra={"task_id": task.id, "task_name": task.name},
            )
            self._store.mark_failed(
                task.id,
                error=f"No handler registered for task type '{task.name}'",
                retry=False,
            )
            return

        logger.info(
            "Executing task",
            extra={
                "task_id":    task.id,
                "task_name":   task.name,
                "worker_id":  self._worker_id,
                "retry":      task.retry_count,
            },
        )

        start = time.monotonic()

        try:
            handler(**task.payload)
            duration = time.monotonic() - start
            self._store.mark_completed(task.id)
            self._tasks_processed += 1

            logger.info(
                "Task completed",
                extra={
                    "task_id":    task.id,
                    "task_name":   task.name,
                    "duration_s": round(duration, 3),
                },
            )
            print(f"  ✓  {task.name} [{task.id[:8]}] — {duration:.3f}s")

        except Exception as exc:
            duration = time.monotonic() - start
            error    = f"{type(exc).__name__}: {exc}"
            tb       = traceback.format_exc()

            should_retry = task.can_retry
            self._store.mark_failed(task.id, error=error, retry=should_retry)

            logger.error(
                "Task failed",
                extra={
                    "task_id":     task.id,
                    "task_name":    task.name,
                    "error":       error,
                    "retry":       should_retry,
                    "retry_count": task.retry_count + 1,
                },
            )

            status = "retrying" if should_retry else "failed"
            print(f"  ✗  {task.name} [{task.id[:8]}] — {error} ({status})")

    def _handle_signal(self, signum, frame) -> None:
        """Handle SIGINT / SIGTERM gracefully."""
        print("\n  Shutting down worker...")
        self._running = False
