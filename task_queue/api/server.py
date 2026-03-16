"""
task_queue/api/server.py
--------------------------
REST API for submitting and inspecting tasks.

Endpoints:
  POST   /tasks              — enqueue a new task
  GET    /tasks              — list tasks (with optional filters)
  GET    /tasks/<id>         — get a single task
  DELETE /tasks/<id>         — cancel a pending task
  GET    /stats              — queue statistics
  GET    /health             — liveness check
"""

from __future__ import annotations

import json
import logging
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlparse

from task_queue.models.task import Task, TaskPriority, TaskStatus
from task_queue.storage.database import TaskStore

logger = logging.getLogger("task_queue.api")


def _json(handler: BaseHTTPRequestHandler, status: int, data) -> None:
    body = json.dumps(data, default=str).encode()
    handler.send_response(status)
    handler.send_header("Content-Type", "application/json")
    handler.send_header("Content-Length", str(len(body)))
    handler.end_headers()
    handler.wfile.write(body)


def _error(handler: BaseHTTPRequestHandler, status: int, message: str) -> None:
    _json(handler, status, {"error": message})


class TaskHandler(BaseHTTPRequestHandler):
    """HTTP request handler for the task queue API."""

    store: TaskStore = None  # type: ignore

    def log_message(self, format, *args) -> None:
        logger.debug(format % args)

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path   = parsed.path.rstrip("/")
        qs     = parse_qs(parsed.query)

        if path == "/health":
            _json(self, 200, {"status": "ok"})

        elif path == "/stats":
            _json(self, 200, self.store.get_stats())

        elif path == "/tasks":
            status_val = qs.get("status", [None])[0]
            name_val   = qs.get("name",   [None])[0]
            limit      = int(qs.get("limit",  [50])[0])
            offset     = int(qs.get("offset", [0])[0])

            status = TaskStatus(status_val) if status_val else None
            tasks  = self.store.list_tasks(
                status=status, name=name_val,
                limit=limit, offset=offset,
            )
            _json(self, 200, {"tasks": [t.to_dict() for t in tasks], "count": len(tasks)})

        elif path.startswith("/tasks/") and len(path.split("/")) == 3:
            task_id = path.split("/")[2]
            task    = self.store.get(task_id)
            if not task:
                _error(self, 404, f"Task '{task_id}' not found")
            else:
                _json(self, 200, task.to_dict())
        else:
            _error(self, 404, "Not found")

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        path   = parsed.path.rstrip("/")

        if path != "/tasks":
            _error(self, 404, "Not found")
            return

        length = int(self.headers.get("Content-Length", 0))
        body   = self.rfile.read(length)

        try:
            data = json.loads(body) if body else {}
        except json.JSONDecodeError:
            _error(self, 400, "Invalid JSON body")
            return

        name = (data.get("name") or "").strip()
        if not name:
            _error(self, 422, "Field 'name' is required")
            return

        # Parse priority
        priority_raw = data.get("priority", TaskPriority.NORMAL.value)
        try:
            priority = TaskPriority(int(priority_raw))
        except (ValueError, KeyError):
            _error(self, 422, f"Invalid priority '{priority_raw}'. Use 1=critical, 2=high, 3=normal, 4=low")
            return

        task = Task.create(
            name=name,
            payload=data.get("payload", {}),
            priority=priority,
            max_retries=int(data.get("max_retries", 3)),
        )
        self.store.enqueue(task)

        logger.info("Task enqueued via API", extra={"id": task.id, "name": name})
        _json(self, 201, task.to_dict())

    def do_DELETE(self) -> None:
        parsed = urlparse(self.path)
        path   = parsed.path.rstrip("/")

        if not path.startswith("/tasks/") or len(path.split("/")) != 3:
            _error(self, 404, "Not found")
            return

        task_id   = path.split("/")[2]
        cancelled = self.store.cancel(task_id)

        if cancelled:
            _json(self, 200, {"message": f"Task '{task_id}' cancelled"})
        else:
            _error(self, 404, f"Task '{task_id}' not found or not cancellable")


def create_server(host: str, port: int, store: TaskStore) -> HTTPServer:
    """Create and configure the API server."""
    handler       = type("Handler", (TaskHandler,), {"store": store})
    return HTTPServer((host, port), handler)
