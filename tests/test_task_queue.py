"""
tests/test_task_queue.py
--------------------------
Tests for domain models, registry, worker, and API.
Database calls are mocked — no PostgreSQL required.
"""

from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch, call

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from task_queue.models.task import Task, TaskPriority, TaskStatus
from task_queue.worker.registry import TaskRegistry
from task_queue.worker.worker import Worker


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

def make_task(**kwargs) -> Task:
    defaults = dict(
        id="test-id-1",
        name="test_task",
        payload={"key": "value"},
        priority=TaskPriority.NORMAL,
        status=TaskStatus.PENDING,
        max_retries=3,
        retry_count=0,
        error=None,
        created_at=datetime.now(timezone.utc),
        started_at=None,
        completed_at=None,
        run_at=None,
    )
    defaults.update(kwargs)
    return Task(**defaults)


def make_store() -> MagicMock:
    """Create a mock TaskStore."""
    store = MagicMock()
    store.claim_next.return_value = None
    return store


# ---------------------------------------------------------------------------
# Task model tests
# ---------------------------------------------------------------------------

class TestTask:
    def test_create_sets_pending_status(self):
        task = Task.create("send_email", {"to": "alice@example.com"})
        assert task.status  == TaskStatus.PENDING
        assert task.name    == "send_email"
        assert task.payload == {"to": "alice@example.com"}

    def test_create_generates_unique_ids(self):
        t1 = Task.create("task")
        t2 = Task.create("task")
        assert t1.id != t2.id

    def test_default_priority_is_normal(self):
        task = Task.create("task")
        assert task.priority == TaskPriority.NORMAL

    def test_can_retry_when_retries_remain(self):
        task = make_task(retry_count=1, max_retries=3)
        assert task.can_retry is True

    def test_cannot_retry_when_exhausted(self):
        task = make_task(retry_count=3, max_retries=3)
        assert task.can_retry is False

    def test_duration_seconds_when_completed(self):
        from datetime import timedelta
        started   = datetime(2024, 1, 1, 10, 0, 0)
        completed = datetime(2024, 1, 1, 10, 0, 5)
        task = make_task(started_at=started, completed_at=completed)
        assert task.duration_seconds == pytest.approx(5.0)

    def test_duration_none_when_not_completed(self):
        task = make_task(started_at=None, completed_at=None)
        assert task.duration_seconds is None

    def test_to_dict_contains_all_fields(self):
        task = Task.create("my_task", {"x": 1})
        d    = task.to_dict()
        assert "id"          in d
        assert "name"        in d
        assert "status"      in d
        assert "priority"    in d
        assert "payload"     in d
        assert "retry_count" in d

    def test_priority_ordering(self):
        assert TaskPriority.CRITICAL < TaskPriority.HIGH
        assert TaskPriority.HIGH     < TaskPriority.NORMAL
        assert TaskPriority.NORMAL   < TaskPriority.LOW


# ---------------------------------------------------------------------------
# TaskRegistry tests
# ---------------------------------------------------------------------------

class TestTaskRegistry:
    def test_register_and_retrieve_handler(self):
        registry = TaskRegistry()

        @registry.task("my_task")
        def handler(**kwargs):
            return "done"

        assert registry.has("my_task") is True
        assert registry.get("my_task") is handler

    def test_get_unregistered_returns_none(self):
        registry = TaskRegistry()
        assert registry.get("nonexistent") is None

    def test_has_unregistered_returns_false(self):
        registry = TaskRegistry()
        assert registry.has("nonexistent") is False

    def test_register_multiple_handlers(self):
        registry = TaskRegistry()
        registry.register("task_a", lambda: None)
        registry.register("task_b", lambda: None)
        assert set(registry.registered_tasks) == {"task_a", "task_b"}

    def test_decorator_preserves_function(self):
        registry = TaskRegistry()

        @registry.task("my_task")
        def handler(x: int) -> int:
            return x * 2

        assert handler(5) == 10


# ---------------------------------------------------------------------------
# Worker tests
# ---------------------------------------------------------------------------

class TestWorker:
    def test_run_one_returns_none_when_queue_empty(self):
        store    = make_store()
        registry = TaskRegistry()
        worker   = Worker(store, registry)
        result   = worker.run_one()
        assert result is None
        store.claim_next.assert_called_once()

    def test_run_one_executes_task(self):
        task     = make_task()
        store    = make_store()
        store.claim_next.return_value = task

        registry = TaskRegistry()
        results  = []
        registry.register("test_task", lambda **kw: results.append(kw))

        worker = Worker(store, registry)
        worker.run_one()

        assert results == [{"key": "value"}]
        store.mark_completed.assert_called_once_with(task.id)

    def test_run_one_marks_completed_on_success(self):
        task     = make_task()
        store    = make_store()
        store.claim_next.return_value = task

        registry = TaskRegistry()
        registry.register("test_task", lambda **kw: None)

        Worker(store, registry).run_one()
        store.mark_completed.assert_called_once_with(task.id)

    def test_run_one_marks_failed_on_exception(self):
        task  = make_task(retry_count=3, max_retries=3)
        store = make_store()
        store.claim_next.return_value = task

        def failing(**kw): raise ValueError("oops")
        registry = TaskRegistry()
        registry.register("test_task", failing)

        Worker(store, registry).run_one()
        store.mark_failed.assert_called_once()
        call_args = store.mark_failed.call_args
        assert call_args[0][0] == task.id
        assert call_args[1]["retry"] is False  # no retries left

    def test_run_one_retries_when_retries_remain(self):
        task  = make_task(retry_count=0, max_retries=3)
        store = make_store()
        store.claim_next.return_value = task

        def failing(**kw): raise RuntimeError("fail")
        registry = TaskRegistry()
        registry.register("test_task", failing)

        Worker(store, registry).run_one()
        call_args = store.mark_failed.call_args
        assert call_args[1]["retry"] is True  # retries remaining

    def test_no_handler_marks_failed(self):
        task  = make_task(name="unknown_task")
        store = make_store()
        store.claim_next.return_value = task

        registry = TaskRegistry()  # no handlers registered
        Worker(store, registry).run_one()

        store.mark_failed.assert_called_once()
        call_args = store.mark_failed.call_args
        error_msg = call_args[0][1] if len(call_args[0]) > 1 else call_args[1].get("error", "")
        assert "No handler" in error_msg

    def test_tasks_processed_counter_increments(self):
        store    = make_store()
        registry = TaskRegistry()
        registry.register("test_task", lambda **kw: None)
        worker   = Worker(store, registry)

        for _ in range(3):
            store.claim_next.return_value = make_task()
            worker.run_one()

        assert worker._tasks_processed == 3


# ---------------------------------------------------------------------------
# API server tests
# ---------------------------------------------------------------------------

class TestApiServer:
    def _make_handler(self, store):
        from task_queue.api.server import TaskHandler
        handler         = TaskHandler.__new__(TaskHandler)
        handler.store   = store
        handler.headers = {}
        responses = []
        written   = []
        handler.send_response = lambda code: responses.append(code)
        handler.send_header   = MagicMock()
        handler.end_headers   = MagicMock()
        handler.wfile         = MagicMock()
        handler.wfile.write   = lambda d: written.append(d)
        return handler, responses, written

    def test_health_returns_200(self):
        store           = make_store()
        handler, resp, written = self._make_handler(store)
        handler.path    = "/health"
        handler.do_GET()
        assert resp[0] == 200

    def test_get_unknown_task_returns_404(self):
        store           = make_store()
        store.get.return_value = None
        handler, resp, written = self._make_handler(store)
        handler.path    = "/tasks/nonexistent-id"
        handler.do_GET()
        assert resp[0] == 404

    def test_get_existing_task_returns_200(self):
        task            = make_task()
        store           = make_store()
        store.get.return_value = task
        handler, resp, written = self._make_handler(store)
        handler.path    = f"/tasks/{task.id}"
        handler.do_GET()
        assert resp[0] == 200

    def test_post_task_enqueues_and_returns_201(self):
        store           = make_store()
        handler, resp, written = self._make_handler(store)
        body            = json.dumps({"name": "my_task", "payload": {"x": 1}}).encode()
        handler.path    = "/tasks"
        handler.headers = {"Content-Length": str(len(body))}
        handler.rfile   = MagicMock()
        handler.rfile.read.return_value = body
        handler.do_POST()
        assert resp[0] == 201
        store.enqueue.assert_called_once()

    def test_post_task_without_name_returns_422(self):
        store           = make_store()
        handler, resp, written = self._make_handler(store)
        body            = json.dumps({"payload": {}}).encode()
        handler.path    = "/tasks"
        handler.headers = {"Content-Length": str(len(body))}
        handler.rfile   = MagicMock()
        handler.rfile.read.return_value = body
        handler.do_POST()
        assert resp[0] == 422

    def test_delete_pending_task_returns_200(self):
        store              = make_store()
        store.cancel.return_value = True
        handler, resp, written = self._make_handler(store)
        handler.path       = "/tasks/some-task-id"
        handler.do_DELETE()
        assert resp[0] == 200

    def test_delete_nonexistent_task_returns_404(self):
        store              = make_store()
        store.cancel.return_value = False
        handler, resp, written = self._make_handler(store)
        handler.path       = "/tasks/nonexistent"
        handler.do_DELETE()
        assert resp[0] == 404
