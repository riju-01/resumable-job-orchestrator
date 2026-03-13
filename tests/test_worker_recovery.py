"""
Test: Crash recovery.
  - Start a job, let it checkpoint.
  - Kill the worker task (simulating crash -- no cleanup, lease NOT released).
  - Wait for lease TTL to expire + staleness threshold.
  - Run recovery sweep.
  - Verify job returns to PENDING and resumes from checkpoint.
"""
from __future__ import annotations
import asyncio
import pytest

from app.models import JobStatus
from app import db_models, queue
from app.worker import WorkerPool
from app.recovery import RecoverySweep
from app.config import get_settings


async def test_crash_recovery():
    settings = get_settings()
    settings.default_simulation_steps = 200
    settings.simulation_step_min_delay = 0.05
    settings.simulation_step_max_delay = 0.05
    settings.checkpoint_interval = 5
    # Reduce staleness factor so we don't have to wait as long
    settings.heartbeat_staleness_factor = 1.0

    job = await db_models.create_job(job_type="simulation", priority=5)
    job_id = job["id"]
    await queue.enqueue_ready(job_id, 5)

    pool = WorkerPool(num_workers=1)
    await pool.start()

    # Wait for job to start running and produce a checkpoint
    for _ in range(100):
        j = await db_models.get_job(job_id)
        if j and j["status"] == JobStatus.RUNNING.value and j["checkpoint"] is not None:
            break
        await asyncio.sleep(0.1)

    assert j["status"] == JobStatus.RUNNING.value
    assert j["checkpoint"] is not None
    checkpoint_step = j["checkpoint"]["step"]
    assert checkpoint_step > 0

    # Kill the worker task without cleanup (simulates crash)
    for task in pool.worker_tasks:
        task.cancel()
    await asyncio.gather(*pool.worker_tasks, return_exceptions=True)
    pool.worker_tasks.clear()

    # Verify job is still RUNNING (no cleanup happened due to crashed=True)
    j = await db_models.get_job(job_id)
    assert j["status"] == JobStatus.RUNNING.value, "Job should still be RUNNING after crash"

    # Wait for lease TTL to expire + staleness threshold to pass.
    # lease_ttl=3s, staleness_factor=1.0 => staleness=3s.
    # Lease expires 3s after last renewal. updated_at must be >3s old.
    # Worst case: renewal happened 0s before cancel, checkpoint 0s before cancel.
    # Need: 3s (lease expiry) + 3s (staleness) + buffer = 8s
    await asyncio.sleep(settings.lease_ttl_seconds * 2 + settings.lease_ttl_seconds * settings.heartbeat_staleness_factor + 1)

    # Verify lease has expired
    lease_exists = await queue.check_lease_exists(job_id)
    assert not lease_exists, "Lease should have expired by now"

    # Run recovery sweep
    recovery = RecoverySweep()
    recovered = await recovery.run_once()
    assert recovered > 0, "Recovery should have found and re-enqueued the stale job"

    j = await db_models.get_job(job_id)
    assert j["status"] == JobStatus.PENDING.value
    assert j["checkpoint"] is not None
    assert j["checkpoint"]["step"] == checkpoint_step

    # Start new worker pool -- job should resume from checkpoint
    pool2 = WorkerPool(num_workers=1)
    await pool2.start()

    for _ in range(200):
        j = await db_models.get_job(job_id)
        if j["status"] == JobStatus.COMPLETED.value:
            break
        await asyncio.sleep(0.1)

    await pool2.stop()
    assert j["status"] == JobStatus.COMPLETED.value
    assert j["progress"] == 1.0
