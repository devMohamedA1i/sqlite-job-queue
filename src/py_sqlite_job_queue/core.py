"""Worker loop for the SQLite job queue."""

from __future__ import annotations

import inspect


class Worker:
    def __init__(self, queue, handlers):
        self.queue = queue
        self.handlers = dict(handlers)

    async def run_once(self, now=None):
        job = self.queue.claim(now=now)
        if job is None:
            return None
        handler = self.handlers.get(job["kind"])
        if handler is None:
            status = self.queue.fail(job["id"], f"no handler for {job['kind']}", now=now)
            return {"job_id": job["id"], "status": status}
        try:
            result = handler(job["payload"])
            if inspect.isawaitable(result):
                result = await result
        except Exception as exc:
            status = self.queue.fail(job["id"], exc, now=now)
            return {"job_id": job["id"], "status": status, "error": str(exc)}
        self.queue.complete(job["id"], result, now=now)
        return {"job_id": job["id"], "status": "completed", "result": result}

    async def run_until_idle(self, max_jobs=1000, now=None):
        results = []
        for _ in range(int(max_jobs)):
            result = await self.run_once(now=now)
            if result is None:
                break
            results.append(result)
        return results
