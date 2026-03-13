"""
Tests for DAG validation and execution logic (no LLM calls).
"""
from __future__ import annotations
import asyncio
import pytest

from app.models import DAGSubJob, JobStatus
from app import db_models, queue
from app.llm.decomposer import _validate_dag, DecompositionError
from app.llm.dag_executor import DAGExecutor
from app.worker import WorkerPool


def _make_jobs(specs: list[tuple[str, str, list[str]]]) -> list[DAGSubJob]:
    return [
        DAGSubJob(id=sid, type=stype, description=f"Test {sid}", params={}, depends_on=deps)
        for sid, stype, deps in specs
    ]


def test_validate_dag_valid():
    jobs = _make_jobs([
        ("a", "simulation", []),
        ("b", "processing", ["a"]),
        ("c", "reporting", ["b"]),
    ])
    _validate_dag(jobs)  # should not raise


def test_validate_dag_cycle():
    jobs = _make_jobs([
        ("a", "simulation", ["c"]),
        ("b", "processing", ["a"]),
        ("c", "reporting", ["b"]),
    ])
    with pytest.raises(DecompositionError, match="cycle"):
        _validate_dag(jobs)


def test_validate_dag_dangling_ref():
    jobs = _make_jobs([
        ("a", "simulation", []),
        ("b", "processing", ["nonexistent"]),
    ])
    with pytest.raises(DecompositionError, match="does not exist"):
        _validate_dag(jobs)


def test_validate_dag_no_root():
    jobs = _make_jobs([
        ("a", "simulation", ["b"]),
        ("b", "processing", ["a"]),
    ])
    with pytest.raises(DecompositionError, match="cycle"):
        _validate_dag(jobs)


@pytest.mark.asyncio
async def test_dag_execution_flow():
    """Create a mini DAG manually and verify execution order via DAG executor."""
    pipeline = await db_models.create_job(job_type="pipeline", payload={"instruction": "test"})
    pid = pipeline["id"]

    # Set pipeline to RUNNING
    p = await db_models.get_job(pid)
    await db_models.update_job_status(pid, p["version"], status=JobStatus.RUNNING.value)

    # Create sub-jobs: A -> B -> C
    a = await db_models.create_job(job_type="simulation", parent_job_id=pid, priority=5)
    b = await db_models.create_job(job_type="processing", parent_job_id=pid, priority=5)
    c = await db_models.create_job(job_type="reporting", parent_job_id=pid, priority=5)

    await db_models.add_job_dep(b["id"], a["id"])
    await db_models.add_job_dep(c["id"], b["id"])

    # Only A should be ready initially
    ready = await db_models.get_ready_subjobs(pid)
    assert a["id"] in ready
    assert b["id"] not in ready
    assert c["id"] not in ready

    # Start worker pool and DAG executor
    pool = WorkerPool(num_workers=2)
    dag_exec = DAGExecutor()
    await pool.start()
    await dag_exec.start()

    # Enqueue root job
    await queue.enqueue_ready(a["id"], 5)

    # Wait for full pipeline completion
    for _ in range(300):
        p = await db_models.get_job(pid)
        if p["status"] in (JobStatus.COMPLETED.value, JobStatus.FAILED.value):
            break
        await asyncio.sleep(0.1)

    await dag_exec.stop()
    await pool.stop()

    # Verify all sub-jobs completed
    for job_id in [a["id"], b["id"], c["id"]]:
        j = await db_models.get_job(job_id)
        assert j["status"] == JobStatus.COMPLETED.value, f"Job {job_id} status: {j['status']}"

    # Pipeline should be completed
    p = await db_models.get_job(pid)
    assert p["status"] == JobStatus.COMPLETED.value


@pytest.mark.asyncio
async def test_dag_fail_fast():
    """When a sub-job fails, transitive dependents should be cancelled."""
    pipeline = await db_models.create_job(job_type="pipeline", payload={"instruction": "test"})
    pid = pipeline["id"]
    p = await db_models.get_job(pid)
    await db_models.update_job_status(pid, p["version"], status=JobStatus.RUNNING.value)

    a = await db_models.create_job(job_type="simulation", parent_job_id=pid, priority=5)
    b = await db_models.create_job(job_type="processing", parent_job_id=pid, priority=5)
    c = await db_models.create_job(job_type="reporting", parent_job_id=pid, priority=5)

    await db_models.add_job_dep(b["id"], a["id"])
    await db_models.add_job_dep(c["id"], b["id"])

    # Manually mark A as FAILED
    a_job = await db_models.get_job(a["id"])
    await db_models.update_job_status(
        a["id"], a_job["version"],
        status=JobStatus.FAILED.value,
        error="Simulated failure",
    )

    # Run DAG executor once
    dag_exec = DAGExecutor()
    p = await db_models.get_job(pid)
    await dag_exec._advance_pipeline(p)

    # B and C should be cancelled
    b_job = await db_models.get_job(b["id"])
    c_job = await db_models.get_job(c["id"])
    assert b_job["status"] == JobStatus.CANCELLED.value
    assert c_job["status"] == JobStatus.CANCELLED.value
