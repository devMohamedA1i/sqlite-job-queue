# py-sqlite-job-queue

Zero-broker persistent background job queue using SQLite WAL mode, atomic claims, priorities, delayed scheduling, retries, and dead letters.

Built in Python for FastAPI and modern backend engineering—production-ready, async-friendly, and tested offline without external services.

## Problem

Small services should not need Redis or a separate worker broker for durable background work. SQLite WAL gives a single-file queue with transactional claims when used carefully.

## Quickstart

1. Install:

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
```

2. Enqueue work:

```bash
py-sqlite-job-queue enqueue echo --data '{"x":1}' --db jobs.db --priority 10
```

3. Process and inspect:

```bash
py-sqlite-job-queue work --db jobs.db
py-sqlite-job-queue stats --db jobs.db
```

## Architecture

Jobs are claimed inside `BEGIN IMMEDIATE` transactions ordered by priority, run time, and ID. Failures return jobs to `pending` with exponential backoff until `max_attempts`, then `dead_letter`. `Worker` accepts sync or async handlers keyed by job kind.

## Usage

```python
from py_sqlite_job_queue import JobQueue

queue = JobQueue("jobs.db")
queue.enqueue("email.send", {"to": "ada@example.com"}, priority=10)
print(queue.stats())
```

CLI commands: `enqueue KIND [--data JSON] [--priority N] [--max-attempts N] [--delay-seconds N] [--db PATH]`, `work [--db PATH] [--limit N]`, and `stats [--db PATH]`.

## License

Apache-2.0. See [LICENSE](LICENSE).
