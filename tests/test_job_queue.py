import asyncio

import pytest

from py_sqlite_job_queue import JobQueue, Worker
from py_sqlite_job_queue.cli import main


@pytest.fixture
def queue():
    return JobQueue()


def test_priority_and_delay(queue):
    queue.enqueue("low", priority=200, now=100)
    queue.enqueue("high", priority=1, now=100)
    queue.enqueue("future", priority=0, delay_seconds=100, now=100)
    assert queue.claim(now=100)["kind"] == "high"
    assert queue.claim(now=100)["kind"] == "low"
    assert queue.claim(now=100) is None
    assert queue.claim(now=201)["kind"] == "future"


def test_retry_and_dead_letter(queue):
    job_id = queue.enqueue("flaky", max_attempts=2, now=0)
    claimed = queue.claim(now=0)
    assert queue.fail(job_id, "boom", now=0, base_backoff=10) == "pending"
    assert queue.get(job_id)["run_at"] == 10
    claimed = queue.claim(now=10)
    assert claimed["attempts"] == 2
    assert queue.fail(job_id, "boom again", now=10) == "dead_letter"
    assert queue.stats()["dead_letter"] == 1


def test_worker_success_and_failure(queue):
    async def scenario():
        queue.enqueue("ok", {"x": 1}, now=0)
        queue.enqueue("bad", {}, now=0)

        async def ok(payload):
            return {"seen": payload}

        def bad(payload):
            raise RuntimeError("nope")

        worker = Worker(queue, {"ok": ok, "bad": bad})
        results = await worker.run_until_idle(now=0)
        assert [r["status"] for r in results] == ["completed", "pending"]
        assert queue.stats()["completed"] == 1

    asyncio.run(scenario())


def test_cli_enqueue_stats_work(tmp_path, capsys):
    db = tmp_path / "jobs.db"
    assert main(["enqueue", "echo", "--data", '{"x":1}', "--db", str(db)]) == 0
    assert main(["stats", "--db", str(db)]) == 0
    assert '"pending": 1' in capsys.readouterr().out
    assert main(["work", "--db", str(db)]) == 0
    assert "completed" in capsys.readouterr().out
