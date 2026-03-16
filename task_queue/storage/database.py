"""
task_queue/storage/database.py
--------------------------------
PostgreSQL-backed task store.

Uses SELECT ... FOR UPDATE SKIP LOCKED for safe concurrent task
claiming — multiple workers can poll simultaneously without
claiming the same task.

Schema is created on first connection (idempotent).
"""

from __future__ import annotations

import json
import logging
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Generator

import psycopg2
import psycopg2.extras
from psycopg2.extensions import connection as PgConnection

from task_queue.models.task import Task, TaskPriority, TaskStatus

logger = logging.getLogger("task_queue.storage")

_SCHEMA = """
CREATE TABLE IF NOT EXISTS tasks (
    id           TEXT        PRIMARY KEY,
    name         TEXT        NOT NULL,
    payload      JSONB       NOT NULL DEFAULT '{}',
    priority     INTEGER     NOT NULL DEFAULT 3,
    status       TEXT        NOT NULL DEFAULT 'pending',
    max_retries  INTEGER     NOT NULL DEFAULT 3,
    retry_count  INTEGER     NOT NULL DEFAULT 0,
    error        TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at   TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    run_at       TIMESTAMPTZ,

    CONSTRAINT chk_status   CHECK (status IN ('pending','running','completed','failed','cancelled')),
    CONSTRAINT chk_priority CHECK (priority BETWEEN 1 AND 4),
    CONSTRAINT chk_retries  CHECK (retry_count <= max_retries)
);

CREATE INDEX IF NOT EXISTS idx_tasks_status_priority
    ON tasks(status, priority, created_at)
    WHERE status = 'pending';

CREATE INDEX IF NOT EXISTS idx_tasks_run_at
    ON tasks(run_at)
    WHERE run_at IS NOT NULL AND status = 'pending';
"""


class TaskStore:
    """PostgreSQL-backed task store."""

    def __init__(self, dsn: str) -> None:
        self._dsn = dsn
        self._ensure_schema()

    @contextmanager
    def _connect(self) -> Generator[PgConnection, None, None]:
        conn = psycopg2.connect(self._dsn)
        psycopg2.extras.register_uuid()
        conn.autocommit = False
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _ensure_schema(self) -> None:
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(_SCHEMA)
        logger.info("Schema verified")

    # ------------------------------------------------------------------
    # Write operations
    # ------------------------------------------------------------------

    def enqueue(self, task: Task) -> Task:
        """Insert a new task into the queue."""
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO tasks
                        (id, name, payload, priority, status,
                         max_retries, retry_count, error,
                         created_at, started_at, completed_at, run_at)
                    VALUES
                        (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        task.id, task.name,
                        json.dumps(task.payload),
                        task.priority.value,
                        task.status.value,
                        task.max_retries, task.retry_count,
                        task.error, task.created_at,
                        task.started_at, task.completed_at,
                        task.run_at,
                    ),
                )
        logger.info("Task enqueued", extra={"id": task.id, "name": task.name})
        return task

    def claim_next(self) -> Task | None:
        """
        Atomically claim the next pending task for processing.

        Uses SELECT FOR UPDATE SKIP LOCKED so multiple workers can
        safely poll simultaneously — each gets a different task.

        Returns None if no tasks are available.
        """
        with self._connect() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    UPDATE tasks
                    SET    status     = 'running',
                           started_at = NOW()
                    WHERE  id = (
                        SELECT id FROM tasks
                        WHERE  status = 'pending'
                        AND    (run_at IS NULL OR run_at <= NOW())
                        ORDER  BY priority ASC, created_at ASC
                        LIMIT  1
                        FOR UPDATE SKIP LOCKED
                    )
                    RETURNING *
                    """,
                )
                row = cur.fetchone()
        return self._hydrate(dict(row)) if row else None

    def mark_completed(self, task_id: str) -> None:
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE tasks
                    SET status = 'completed', completed_at = NOW()
                    WHERE id = %s
                    """,
                    (task_id,),
                )

    def mark_failed(self, task_id: str, error: str, retry: bool = False) -> None:
        """
        Mark a task as failed.

        If retry=True, resets status to pending and increments retry_count
        so the worker will try again. Otherwise marks as permanently failed.
        """
        with self._connect() as conn:
            with conn.cursor() as cur:
                if retry:
                    cur.execute(
                        """
                        UPDATE tasks
                        SET status      = 'pending',
                            retry_count = retry_count + 1,
                            error       = %s,
                            started_at  = NULL
                        WHERE id = %s
                        """,
                        (error, task_id),
                    )
                else:
                    cur.execute(
                        """
                        UPDATE tasks
                        SET status       = 'failed',
                            completed_at = NOW(),
                            error        = %s
                        WHERE id = %s
                        """,
                        (error, task_id),
                    )

    def cancel(self, task_id: str) -> bool:
        """Cancel a pending task. Returns True if cancelled."""
        with self._connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE tasks SET status = 'cancelled'
                    WHERE id = %s AND status = 'pending'
                    """,
                    (task_id,),
                )
                return cur.rowcount > 0

    # ------------------------------------------------------------------
    # Read operations
    # ------------------------------------------------------------------

    def get(self, task_id: str) -> Task | None:
        with self._connect() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute("SELECT * FROM tasks WHERE id = %s", (task_id,))
                row = cur.fetchone()
        return self._hydrate(dict(row)) if row else None

    def list_tasks(
        self,
        status:   TaskStatus | None = None,
        name:     str | None = None,
        limit:    int = 50,
        offset:   int = 0,
    ) -> list[Task]:
        conditions = []
        params: list = []

        if status:
            conditions.append("status = %s")
            params.append(status.value)
        if name:
            conditions.append("name = %s")
            params.append(name)

        where = "WHERE " + " AND ".join(conditions) if conditions else ""
        params += [limit, offset]

        with self._connect() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    f"SELECT * FROM tasks {where} ORDER BY priority, created_at DESC LIMIT %s OFFSET %s",
                    params,
                )
                rows = cur.fetchall()
        return [self._hydrate(dict(r)) for r in rows]

    def get_stats(self) -> dict:
        with self._connect() as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT
                        status,
                        COUNT(*) as count,
                        AVG(EXTRACT(EPOCH FROM (completed_at - started_at)))
                            FILTER (WHERE status = 'completed') as avg_duration_seconds
                    FROM tasks
                    GROUP BY status
                    """
                )
                rows = cur.fetchall()
        return {r["status"]: {"count": r["count"], "avg_duration": r["avg_duration_seconds"]}
                for r in rows}

    # ------------------------------------------------------------------
    # Hydration
    # ------------------------------------------------------------------

    @staticmethod
    def _hydrate(row: dict) -> Task:
        return Task(
            id=row["id"],
            name=row["name"],
            payload=row["payload"] if isinstance(row["payload"], dict) else json.loads(row["payload"]),
            priority=TaskPriority(row["priority"]),
            status=TaskStatus(row["status"]),
            max_retries=row["max_retries"],
            retry_count=row["retry_count"],
            error=row.get("error"),
            created_at=row["created_at"],
            started_at=row.get("started_at"),
            completed_at=row.get("completed_at"),
            run_at=row.get("run_at"),
        )
