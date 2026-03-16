"""
task_queue/worker/registry.py
-------------------------------
Task handler registry.

Maps task name strings to Python callables. Workers look up the
handler for each task they claim, then call it with the task payload.

Usage:
    registry = TaskRegistry()

    @registry.task("send_email")
    def send_email(to: str, subject: str, body: str) -> None:
        ...

    @registry.task("resize_image")
    def resize_image(image_id: str, width: int, height: int) -> None:
        ...
"""

from __future__ import annotations

import logging
from typing import Any, Callable

logger = logging.getLogger("task_queue.registry")


class TaskRegistry:
    """
    Maps task name strings to handler callables.

    Handlers are regular Python functions that accept keyword arguments
    matching the keys in the task's payload dict.
    """

    def __init__(self) -> None:
        self._handlers: dict[str, Callable] = {}

    def task(self, name: str) -> Callable:
        """
        Decorator that registers a function as a task handler.

        Args:
            name: The task name string used when submitting tasks.

        Example:
            @registry.task("send_email")
            def send_email(to: str, subject: str) -> None:
                ...
        """
        def decorator(func: Callable) -> Callable:
            self._handlers[name] = func
            logger.debug("Registered task handler", extra={"name": name})
            return func
        return decorator

    def register(self, name: str, handler: Callable) -> None:
        """Register a handler function directly (without decorator)."""
        self._handlers[name] = handler

    def get(self, name: str) -> Callable | None:
        """Return the handler for a task name, or None if not registered."""
        return self._handlers.get(name)

    def has(self, name: str) -> bool:
        """Return True if a handler is registered for this task name."""
        return name in self._handlers

    @property
    def registered_tasks(self) -> list[str]:
        """List of all registered task names."""
        return sorted(self._handlers.keys())
