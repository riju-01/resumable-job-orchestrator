"""Level 1+2 REST endpoints for job management."""
from __future__ import annotations
from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import JSONResponse

from app.models import (
    JobCreate, JobResponse, JobListResponse,
    JobStatus, DesiredState,
)
from app import db_models, queue
from app.scheduler import check_backpressure

router = APIRouter(prefix="/jobs", tags=["jobs"])


def _job_response(job: dict) -> JobResponse:
    return JobResponse(**job)


@router.post("", response_model=JobResponse, status_code=201)
async def submit_job(req: JobCreate):
    overloaded, reason = await check_backpressure()
    if overloaded:
        return JSONResponse(
            status_code=429,
            content={"detail": reason},
            headers={"Retry-After": "5"},
        )

    job = await db_models.create_job(
        job_type=req.type,
        payload=req.payload,
        priority=req.priority,
        max_retries=req.max_retries,
    )
    await queue.enqueue_ready(job["id"], req.priority)
    return _job_response(job)


@router.get("", response_model=JobListResponse)
async def list_jobs(
    status: str | None = Query(None),
    type: str | None = Query(None),
    parent_job_id: str | None = Query(None),
):
    jobs = await db_models.list_jobs(
        status=status, job_type=type, parent_job_id=parent_job_id
    )
    return JobListResponse(jobs=[_job_response(j) for j in jobs], total=len(jobs))


@router.get("/{job_id}", response_model=JobResponse)
async def get_job(job_id: str):
    job = await db_models.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    return _job_response(job)


@router.post("/{job_id}/pause", response_model=JobResponse)
async def pause_job(job_id: str):
    job = await db_models.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")

    if job["status"] != JobStatus.RUNNING.value:
        raise HTTPException(
            status_code=409,
            detail=f"Cannot pause job in {job['status']} state",
        )

    ok = await db_models.update_job_status(
        job_id, job["version"],
        desired_state=DesiredState.PAUSE.value,
    )
    if not ok:
        raise HTTPException(status_code=409, detail="Concurrent modification, retry")

    # Pub/sub accelerator
    await queue.publish_control(job_id, "PAUSE")

    return _job_response(await db_models.get_job(job_id))


@router.post("/{job_id}/resume", response_model=JobResponse)
async def resume_job(job_id: str):
    job = await db_models.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")

    if job["status"] != JobStatus.PAUSED.value:
        raise HTTPException(
            status_code=409,
            detail=f"Cannot resume job in {job['status']} state",
        )

    ok = await db_models.update_job_status(
        job_id, job["version"],
        status=JobStatus.PENDING.value,
        desired_state=DesiredState.RUN.value,
    )
    if not ok:
        raise HTTPException(status_code=409, detail="Concurrent modification, retry")

    await queue.enqueue_ready(job_id, job["priority"])

    return _job_response(await db_models.get_job(job_id))


@router.post("/{job_id}/cancel", response_model=JobResponse)
async def cancel_job(job_id: str):
    job = await db_models.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")

    terminal = {JobStatus.COMPLETED.value, JobStatus.CANCELLED.value}
    if job["status"] in terminal:
        raise HTTPException(
            status_code=409,
            detail=f"Cannot cancel job in {job['status']} state",
        )

    if job["status"] in (JobStatus.PENDING.value, JobStatus.PAUSED.value, JobStatus.FAILED.value):
        # Not actively running — cancel directly and remove from queues
        await queue.remove_from_all_queues(job_id)
        ok = await db_models.update_job_status(
            job_id, job["version"],
            status=JobStatus.CANCELLED.value,
            desired_state=DesiredState.CANCEL.value,
        )
    else:
        # RUNNING — set desired_state, worker will pick it up
        ok = await db_models.update_job_status(
            job_id, job["version"],
            desired_state=DesiredState.CANCEL.value,
        )
        await queue.publish_control(job_id, "CANCEL")

    if not ok:
        raise HTTPException(status_code=409, detail="Concurrent modification, retry")

    return _job_response(await db_models.get_job(job_id))
