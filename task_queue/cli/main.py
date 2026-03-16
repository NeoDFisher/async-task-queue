"""
task_queue/cli/main.py
-----------------------
CLI entry point — start the API server or worker.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys

_RESET = "\033[0m"
_BOLD  = "\033[1m"
_DIM   = "\033[2m"
_GREEN = "\033[32m"
_CYAN  = "\033[36m"


def _dsn_from_env() -> str:
    return (
        f"host={os.getenv('DB_HOST', 'localhost')} "
        f"port={os.getenv('DB_PORT', '5432')} "
        f"dbname={os.getenv('DB_NAME', 'task_queue')} "
        f"user={os.getenv('DB_USER', 'postgres')} "
        f"password={os.getenv('DB_PASSWORD', '')}"
    )


def cmd_api(args) -> int:
    from task_queue.api.server import create_server
    from task_queue.storage.database import TaskStore

    store  = TaskStore(_dsn_from_env())
    server = create_server(args.host, args.port, store)

    print(f"\n  {_BOLD}Task Queue API{_RESET}")
    print(f"  {_DIM}http://{args.host}:{args.port}{_RESET}\n")
    print(f"  {_CYAN}POST   /tasks{_RESET}         — enqueue a task")
    print(f"  {_CYAN}GET    /tasks{_RESET}         — list tasks")
    print(f"  {_CYAN}GET    /tasks/<id>{_RESET}    — get task status")
    print(f"  {_CYAN}DELETE /tasks/<id>{_RESET}    — cancel a task")
    print(f"  {_CYAN}GET    /stats{_RESET}         — queue statistics")
    print(f"\n  {_DIM}Press Ctrl+C to stop{_RESET}\n")

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n  API server stopped.")
    return 0


def cmd_worker(args) -> int:
    from task_queue.storage.database import TaskStore
    from task_queue.worker.registry import TaskRegistry
    from task_queue.worker.worker import Worker

    store    = TaskStore(_dsn_from_env())
    registry = TaskRegistry()

    # Register example handlers — in production, import your own handlers here
    @registry.task("echo")
    def echo_handler(**kwargs):
        import time
        print(f"    Echo: {kwargs}")
        time.sleep(0.1)

    @registry.task("slow_task")
    def slow_task(duration: float = 1.0, **kwargs):
        import time
        time.sleep(duration)

    worker = Worker(
        store=store,
        registry=registry,
        poll_interval=args.interval,
        worker_id=args.worker_id,
    )
    worker.start()
    return 0


def cmd_enqueue(args) -> int:
    import json
    from task_queue.models.task import Task, TaskPriority
    from task_queue.storage.database import TaskStore

    store = TaskStore(_dsn_from_env())

    try:
        payload = json.loads(args.payload) if args.payload else {}
    except json.JSONDecodeError:
        print(f"\033[31mError:\033[0m Invalid JSON payload")
        return 1

    task = Task.create(
        name=args.name,
        payload=payload,
        priority=TaskPriority(args.priority),
        max_retries=args.max_retries,
    )
    store.enqueue(task)
    print(f"\n  {_GREEN}✓{_RESET} Task enqueued")
    print(f"  ID:       {task.id}")
    print(f"  Name:     {task.name}")
    print(f"  Priority: {task.priority.name}\n")
    return 0


def cmd_status(args) -> int:
    from task_queue.storage.database import TaskStore

    store = TaskStore(_dsn_from_env())
    task  = store.get(args.id)

    if not task:
        print(f"\033[31mError:\033[0m Task '{args.id}' not found")
        return 1

    print(f"\n  {_BOLD}{task.name}{_RESET}  {_DIM}({task.id}){_RESET}")
    print(f"  Status:   {task.status.value}")
    print(f"  Priority: {task.priority.name}")
    print(f"  Retries:  {task.retry_count}/{task.max_retries}")
    if task.error:
        print(f"  Error:    {task.error}")
    if task.duration_seconds:
        print(f"  Duration: {task.duration_seconds:.3f}s")
    print()
    return 0


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="task-queue",
        description="PostgreSQL-backed async task queue.",
    )
    sub = parser.add_subparsers(dest="command", metavar="command")
    sub.required = True

    # api
    p = sub.add_parser("api", help="Start the REST API server")
    p.add_argument("--host", default="0.0.0.0")
    p.add_argument("--port", "-p", type=int, default=8080)

    # worker
    p = sub.add_parser("worker", help="Start a task worker")
    p.add_argument("--interval", type=float, default=1.0, help="Poll interval in seconds")
    p.add_argument("--worker-id", default="worker-1")

    # enqueue
    p = sub.add_parser("enqueue", help="Enqueue a task from the CLI")
    p.add_argument("name",           help="Task name")
    p.add_argument("--payload", "-d", default=None, help='JSON payload e.g. \'{"key": "val"}\'')
    p.add_argument("--priority",      type=int, default=3, choices=[1,2,3,4])
    p.add_argument("--max-retries",   type=int, default=3)

    # status
    p = sub.add_parser("status", help="Check task status")
    p.add_argument("id", help="Task ID")

    return parser


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s: %(message)s",
    )
    parser = _build_parser()
    args   = parser.parse_args()
    handlers = {
        "api":     cmd_api,
        "worker":  cmd_worker,
        "enqueue": cmd_enqueue,
        "status":  cmd_status,
    }
    sys.exit(handlers[args.command](args))


if __name__ == "__main__":
    main()
