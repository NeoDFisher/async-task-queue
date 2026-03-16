Task Queue::

A PostgreSQL-backed async task queue with a REST API for submitting tasks, a worker that processes them asynchronously, task priorities, status tracking, and retry logic. 
Built using psycopg2 and Python's standard library HTTP server.



Installing::

Requires: Python 3.11+, PostgreSQL

```bash
pip install -e .

# Set up environment variables
export DB_HOST=localhost
export DB_NAME=task_queue
export DB_USER=postgres
export DB_PASSWORD=secret
```

---

Using:

**Start the API server:**
```bash
task-queue api --port 8080
```

**Start a worker:**
```bash
task-queue worker --interval 1.0
```

**Enqueue a task from the CLI:**
```bash
task-queue enqueue send_email --payload '{"to": "alice@example.com"}' --priority 2
```

**Check task status:**
```bash
task-queue status <task-id>
```

---

API Endpoints::

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/tasks` | Enqueue a new task |
| `GET` | `/tasks` | List tasks (`?status=pending&limit=20`) |
| `GET` | `/tasks/<id>` | Get single task status |
| `DELETE` | `/tasks/<id>` | Cancel a pending task |
| `GET` | `/stats` | Queue statistics by status |
| `GET` | `/health` | Liveness check |


Submitting Task:
```bash
curl -X POST http://localhost:8080/tasks \
  -H "Content-Type: application/json" \
  -d '{"name": "send_email", "payload": {"to": "alice@example.com"}, "priority": 2}'
```

Task Progression:

```
PENDING → RUNNING → COMPLETED
                 ↘ FAILED (retries exhausted)
                 ↗ PENDING (retry queued)
PENDING → CANCELLED
```

---

Register Task Handler

```python
from task_queue.worker.registry import TaskRegistry
from task_queue.worker.worker import Worker
from task_queue.storage.database import TaskStore

registry = TaskRegistry()

@registry.task("send_email")
def send_email(to: str, subject: str, body: str) -> None:
    # your implementation here
    ...

@registry.task("resize_image")
def resize_image(image_id: str, width: int, height: int) -> None:
    ...

store  = TaskStore(dsn)
worker = Worker(store, registry)
worker.start()
```

---

Testing::
```bash
pytest
```
