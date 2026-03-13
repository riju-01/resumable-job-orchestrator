"""
Tests for job lifecycle:
  1. Cancel while running
  2. Pause/Resume
  3. Lease prevents double-run
  4. Priority + aging ordering
"""
from __future__ import annotations
import asyncio
import pytest

from app.models import JobStatus, DesiredState
from app import db_models, queue
from app.worker import WorkerPool
from app.config import get_settings


async def test_cancel_while_running():
    """Start a job, cancel mid-run, verify CANCELLED status."""
    settings = get_settings()
    settings.default_simulation_steps = 100
    settings.simulation_step_min_delay = 0.05
    settings.simulation_step_max_delay = 0.05

    job = await db_models.create_job(job_type="simulation", priority=5)
    job_id = job["id"]
    await queue.enqueue_ready(job_id, 5)

    pool = WorkerPool(num_workers=1)
    await pool.start()

    for _ in range(50):
        j = await db_models.get_job(job_id)
        if j["status"] == JobStatus.RUNNING.value:
            break
        await asyncio.sleep(0.1)
    assert j["status"] == JobStatus.RUNNING.value

    j = await db_models.get_job(job_id)
    await db_models.update_job_status(
        job_id, j["version"],
        desired_state=DesiredState.CANCEL.value,
    )
    await queue.publish_control(job_id, "CANCEL")

    for _ in range(50):
        j = await db_models.get_job(job_id)
        if j["status"] == JobStatus.CANCELLED.value:
            break
        await asyncio.sleep(0.1)

    await pool.stop()
    assert j["status"] == JobStatus.CANCELLED.value
    assert j["progress"] < 1.0


async def test_pause_and_resume():
    """Pause a running job, verify checkpoint saved, resume, verify completion."""
    settings = get_settings()
    settings.default_simulation_steps = 200
    settings.simulation_step_min_delay = 0.05
    settings.simulation_step_max_delay = 0.05
    settings.checkpoint_interval = 5

    job = await db_models.create_job(job_type="simulation", priority=5)
    job_id = job["id"]
    await queue.enqueue_ready(job_id, 5)

    pool = WorkerPool(num_workers=1)
    await pool.start()

    # Wait for some progress (at least 15% so we have a checkpoint)
    for _ in range(100):
        j = await db_models.get_job(job_id)
        if j["status"] == JobStatus.RUNNING.value and j["progress"] > 0.15:
            break
        await asyncio.sleep(0.1)

    assert j["status"] == JobStatus.RUNNING.value

    # Pause
    j = await db_models.get_job(job_id)
    await db_models.update_job_status(
        job_id, j["version"],
        desired_state=DesiredState.PAUSE.value,
    )
    await queue.publish_control(job_id, "PAUSE")

    for _ in range(50):
        j = await db_models.get_job(job_id)
        if j["status"] == JobStatus.PAUSED.value:
            break
        await asyncio.sleep(0.1)

    assert j["status"] == JobStatus.PAUSED.value
    assert j["checkpoint"] is not None
    pause_step = j["checkpoint"]["step"]
    assert pause_step > 0

    # Resume
    j = await db_models.get_job(job_id)
    await db_models.update_job_status(
        job_id, j["version"],
        status=JobStatus.PENDING.value,
        desired_state=DesiredState.RUN.value,
    )
    await queue.enqueue_ready(job_id, 5)

    # Wait for completion
    for _ in range(200):
        j = await db_models.get_job(job_id)
        if j["status"] == JobStatus.COMPLETED.value:
            break
        await asyncio.sleep(0.1)

    await pool.stop()
    assert j["status"] == JobStatus.COMPLETED.value
    assert j["progress"] == 1.0


async def test_lease_prevents_double_run():
    """Two workers race for the same job; only one should acquire the lease."""
    job = await db_models.create_job(job_type="simulation", priority=5)
    job_id = job["id"]
    await queue.enqueue_ready(job_id, 5)
    await queue.enqueue_ready(job_id, 5)

    settings = get_settings()
    results = []

    async def try_claim(worker_id: str):
        got = await queue.acquire_lease(job_id, worker_id, settings.lease_ttl_seconds)
        results.append((worker_id, got))

    await asyncio.gather(
        try_claim("worker-A"),
        try_claim("worker-B"),
    )

    wins = [r for r in results if r[1] is True]
    losses = [r for r in results if r[1] is False]
    assert len(wins) == 1, f"Exactly one worker should win lease, got: {results}"
    assert len(losses) == 1

    await queue.release_lease(job_id)


async def test_priority_ordering():
    """High priority job dequeues before low priority."""
    high = await db_models.create_job(job_type="simulation", priority=0)
    low = await db_models.create_job(job_type="simulation", priority=10)

    await queue.enqueue_ready(low["id"], 10)
    await queue.enqueue_ready(high["id"], 0)

    first = await queue.dequeue_ready()
    second = await queue.dequeue_ready()

    assert first == high["id"], "High priority should dequeue first"
    assert second == low["id"], "Low priority should dequeue second"


async def test_aging_bumps_priority():
    """A low-priority job waiting long enough gets its score bumped."""
    from app.scheduler import Scheduler
    import time

    low = await db_models.create_job(job_type="simulation", priority=10)
    r = await queue.get_redis()
    old_score = 10 * (10**13) + int((time.time() - 120) * 1000)
    await r.zadd(queue.READY_KEY, {low["id"]: old_score})

    sched = Scheduler()
    await sched._apply_aging()

    jobs_with_scores = await queue.get_ready_jobs_with_scores()
    for jid, score in jobs_with_scores:
        if jid == low["id"]:
            new_priority = int(score // (10**13))
            assert new_priority < 10, f"Priority should have been bumped, got {new_priority}"
            break
