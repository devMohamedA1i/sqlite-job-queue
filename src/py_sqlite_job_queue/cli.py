"""CLI for py-sqlite-job-queue."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path

from . import __version__
from .core import Worker
from .store import JobQueue


def build_parser():
    p = argparse.ArgumentParser(
        prog="py-sqlite-job-queue",
        description="Persistent background jobs in SQLite WAL mode.",
    )
    sub = p.add_subparsers(dest="command", required=True)
    e = sub.add_parser("enqueue", help="enqueue a job")
    e.add_argument("kind")
    e.add_argument("--data", default="{}", help="JSON payload")
    e.add_argument("--priority", type=int, default=100)
    e.add_argument("--max-attempts", type=int, default=3)
    e.add_argument("--delay-seconds", type=float, default=0)
    e.add_argument("--db", type=Path, default=Path("jobs.db"))
    w = sub.add_parser("work", help="process due jobs with the built-in echo handler")
    w.add_argument("--db", type=Path, default=Path("jobs.db"))
    w.add_argument("--limit", type=int, default=100)
    lst = sub.add_parser("stats", help="print job counts by status")
    lst.add_argument("--db", type=Path, default=Path("jobs.db"))
    p.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    return p


def _echo(payload):
    return {"echo": payload}


def main(argv=None):
    args = build_parser().parse_args(argv)
    try:
        queue = JobQueue(args.db)
        if args.command == "enqueue":
            print(
                queue.enqueue(
                    args.kind,
                    json.loads(args.data),
                    args.priority,
                    args.max_attempts,
                    args.delay_seconds,
                )
            )
            return 0
        if args.command == "stats":
            print(json.dumps(queue.stats(), sort_keys=True))
            return 0
        worker = Worker(queue, {"echo": _echo})
        results = asyncio.run(worker.run_until_idle(max_jobs=args.limit))
        print(json.dumps(results, indent=2))
        return 0
    except Exception as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
