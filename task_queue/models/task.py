"""
task_queue/models/task.py
--------------------------
Domain models for tasks and their lifecycle.

TaskStatus models the full lifecycle:
  pending → running → completed / failed / cancelled

Priority is an integer so tasks sort naturally — lower number = higher priority.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any


class TaskStatus(str, Enum):
    PENDING   = "pending"     # waiting to be picked up
    RUNNING   = "running"     # currently being processed
    COMPLETED = "completed"   # finished successfully
    FAILED    = "failed"      # exhausted all retries
    CANCELLED = "cancelled"   # manually cancelled


class TaskPriority(int, Enum):
    CRITICAL = 1   # processed first
    HIGH     = 2
    NORMAL   = 3   # default
    LOW      = 4   # processed last


@dataclass
class Task:
    """
    A single unit of work in the queue.

    Attributes:
        id:           UUID identifying this task.
        name:         Human-readable task type name (e.g. "send_email").
        payload:      Arbitrary JSON-serialisable data for the worker.
        priority:     Processing priority — lower number runs first.
        status:       Current lifecycle state.
        max_retries:  Maximum number of retry attempts on failure.
        retry_count:  Number of times this task has been retried.
        error:        Last error message if status is FAILED.
        created_at:   When the task was submitted.
        started_at:   When the worker picked it up (None if not started).
        completed_at: When the task finished (None if not finished).
        run_at:       Earliest time to run (None = run immediately).
    """
    id:           str
    name:         str
    payload:      dict[str, Any]
    priority:     TaskPriority
    status:       TaskStatus
    max_retries:  int
    retry_count:  int
    error:        str | None
    created_at:   datetime
    started_at:   datetime | None
    completed_at: datetime | None
    run_at:       datetime | None

    @classmethod
    def create(
        cls,
        name:        str,
        payload:     dict[str, Any] | None = None,
        priority:    TaskPriority = TaskPriority.NORMAL,
        max_retries: int = 3,
        run_at:      datetime | None = None,
    ) -> "Task":
        """Factory for creating a new pending task."""
        return cls(
            id=str(uuid.uuid4()),
            name=name,
            payload=payload or {},
            priority=priority,
            status=TaskStatus.PENDING,
            max_retries=max_retries,
            retry_count=0,
            error=None,
            created_at=datetime.now(timezone.utc),
            started_at=None,
            completed_at=None,
            run_at=run_at,
        )

    @property
    def can_retry(self) -> bool:
        """True if the task has retries remaining."""
        return self.retry_count < self.max_retries

    @property
    def duration_seconds(self) -> float | None:
        """Wall-clock seconds the task took, if completed."""
        if self.started_at and self.completed_at:
            return (self.completed_at - self.started_at).total_seconds()
        return None

    def to_dict(self) -> dict:
        return {
            "id":           self.id,
            "name":         self.name,
            "payload":      self.payload,
            "priority":     self.priority.value,
            "status":       self.status.value,
            "max_retries":  self.max_retries,
            "retry_count":  self.retry_count,
            "error":        self.error,
            "created_at":   self.created_at.isoformat(),
            "started_at":   self.started_at.isoformat() if self.started_at else None,
            "completed_at": self.completed_at.isoformat() if self.completed_at else None,
            "run_at":       self.run_at.isoformat() if self.run_at else None,
            "duration_seconds": self.duration_seconds,
        }
