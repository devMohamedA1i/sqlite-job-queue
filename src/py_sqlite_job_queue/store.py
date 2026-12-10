"""Persistent SQLite job queue using WAL mode."""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL,
    payload TEXT NOT NULL DEFAULT '{}',
    priority INTEGER NOT NULL DEFAULT 100,
    status TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    run_at REAL NOT NULL,
    last_error TEXT NOT NULL DEFAULT '',
    result TEXT,
    locked_at REAL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_jobs_due ON jobs(status, run_at, priority, id);
"""


class JobQueue:
    def __init__(self, path=":memory:"):
        self.path = str(path)
        self._lock = threading.Lock()
        self._memory = None
        if self.path == ":memory:":
            self._memory = self._connect()
        else:
            Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        conn = self._conn()
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript(SCHEMA)
        conn.commit()
        if self._memory is None:
            conn.close()

    def _connect(self):
        conn = sqlite3.connect(self.path, check_same_thread=False, timeout=30)
        conn.row_factory = sqlite3.Row
        return conn

    def _conn(self):
        return self._memory if self._memory is not None else self._connect()

    def _close(self, conn):
        if self._memory is None:
            conn.close()

    def enqueue(self, kind, payload=None, priority=100, max_attempts=3, delay_seconds=0, now=None):
        now = time.time() if now is None else float(now)
        conn = self._conn()
        try:
            with self._lock:
                cur = conn.execute(
                    "INSERT INTO jobs("
                    "kind,payload,priority,max_attempts,run_at,created_at,updated_at"
                    ") "
                    "VALUES(?,?,?,?,?,?,?)",
                    (
                        kind,
                        json.dumps(payload or {}),
                        int(priority),
                        int(max_attempts),
                        now + float(delay_seconds),
                        now,
                        now,
                    ),
                )
                conn.commit()
                return cur.lastrowid
        finally:
            self._close(conn)

    def claim(self, now=None):
        now = time.time() if now is None else float(now)
        conn = self._conn()
        try:
            with self._lock:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT * FROM jobs WHERE status='pending' "
                    "AND run_at<=? ORDER BY priority ASC, run_at ASC, id ASC LIMIT 1",
                    (now,),
                ).fetchone()
                if row is None:
                    conn.commit()
                    return None
                conn.execute(
                    "UPDATE jobs SET status='running', attempts=attempts+1, "
                    "locked_at=?, updated_at=? WHERE id=?",
                    (now, now, row["id"]),
                )
                conn.commit()
            claimed = self.get(row["id"], conn=conn)
            return claimed
        finally:
            self._close(conn)

    def get(self, job_id, conn=None):
        own = conn is None
        conn = conn or self._conn()
        try:
            row = conn.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
            if row is None:
                return None
            item = dict(row)
            item["payload"] = json.loads(item["payload"])
            item["result"] = json.loads(item["result"]) if item["result"] else None
            return item
        finally:
            if own:
                self._close(conn)

    def complete(self, job_id, result=None, now=None):
        now = time.time() if now is None else float(now)
        conn = self._conn()
        try:
            with self._lock:
                conn.execute(
                    "UPDATE jobs SET status='completed', result=?, "
                    "locked_at=NULL, updated_at=? WHERE id=?",
                    (json.dumps(result, default=str) if result is not None else None, now, job_id),
                )
                conn.commit()
        finally:
            self._close(conn)

    def fail(self, job_id, error, now=None, base_backoff=1.0, max_backoff=60.0):
        now = time.time() if now is None else float(now)
        job = self.get(job_id)
        if job is None:
            raise KeyError(job_id)
        conn = self._conn()
        try:
            with self._lock:
                if job["attempts"] >= job["max_attempts"]:
                    conn.execute(
                        "UPDATE jobs SET status='dead_letter', last_error=?, "
                        "locked_at=NULL, updated_at=? WHERE id=?",
                        (str(error), now, job_id),
                    )
                    status = "dead_letter"
                else:
                    delay = min(max_backoff, base_backoff * (2 ** max(0, job["attempts"] - 1)))
                    conn.execute(
                        "UPDATE jobs SET status='pending', last_error=?, run_at=?, "
                        "locked_at=NULL, updated_at=? WHERE id=?",
                        (str(error), now + delay, now, job_id),
                    )
                    status = "pending"
                conn.commit()
                return status
        finally:
            self._close(conn)

    def stats(self):
        conn = self._conn()
        try:
            rows = conn.execute("SELECT status, COUNT(*) n FROM jobs GROUP BY status").fetchall()
            return {r["status"]: r["n"] for r in rows}
        finally:
            self._close(conn)
