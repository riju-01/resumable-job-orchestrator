"""Level 3 endpoint: LLM-powered natural language -> DAG decomposition."""
from __future__ import annotations
import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, HTTPException

from app.models import (
    DAGRequest, DAGResponse, DAGSubJob,
    JobStatus, DesiredState, JobResponse,
    PipelineStatusResponse, ValidationResult,
)
from app import db_models, queue
from app.llm.decomposer import decompose_instruction, DecompositionError

router = APIRouter(prefix="/jobs", tags=["decompose"])


@router.post("/decompose", response_model=DAGResponse, status_code=201)
async def decompose(req: DAGRequest):
    try:
        sub_jobs = await decompose_instruction(req.instruction)
    except DecompositionError as e:
        raise HTTPException(status_code=422, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"LLM call failed: {e}")

    pipeline_id = str(uuid.uuid4())
    now = datetime.now(timezone.utc).isoformat()

    # Create parent pipeline job
    await db_models.create_job(
        job_id=pipeline_id,
        job_type="pipeline",
        payload={"instruction": req.instruction},
        priority=5,
    )
    # Set pipeline to RUNNING so DAG executor monitors it
    pipeline = await db_models.get_job(pipeline_id)
    await db_models.update_job_status(
        pipeline_id, pipeline["version"],
        status=JobStatus.RUNNING.value,
        started_at=now,
    )

    # Create sub-jobs and dependency edges
    id_map: dict[str, str] = {}  # LLM id -> real UUID
    response_jobs: list[DAGSubJob] = []

    for sj in sub_jobs:
        real_id = str(uuid.uuid4())
        id_map[sj.id] = real_id

        sim_type = sj.params.get("simulation_type", sj.type)
        payload = {**sj.params, "simulation_type": sim_type, "description": sj.description}

        await db_models.create_job(
            job_id=real_id,
            job_type=sj.type,
            payload=payload,
            priority=5,
            parent_job_id=pipeline_id,
        )
        response_jobs.append(DAGSubJob(
            id=real_id,
            type=sj.type,
            description=sj.description,
            params=sj.params,
            depends_on=[],  # will fill with real IDs below
        ))

    # Insert dependency edges with real UUIDs
    for i, sj in enumerate(sub_jobs):
        real_deps = []
        for dep_llm_id in sj.depends_on:
            real_dep_id = id_map[dep_llm_id]
            await db_models.add_job_dep(id_map[sj.id], real_dep_id)
            real_deps.append(real_dep_id)
        response_jobs[i].depends_on = real_deps

    # Enqueue root jobs (no dependencies)
    for sj in sub_jobs:
        if not sj.depends_on:
            await queue.enqueue_ready(id_map[sj.id], 5)

    return DAGResponse(
        pipeline_id=pipeline_id,
        instruction=req.instruction,
        jobs=response_jobs,
        total_jobs=len(sub_jobs),
    )


@router.get("/pipeline/{pipeline_id}", response_model=PipelineStatusResponse)
async def get_pipeline_status(pipeline_id: str):
    pipeline = await db_models.get_job(pipeline_id)
    if not pipeline or pipeline["type"] != "pipeline":
        raise HTTPException(status_code=404, detail="Pipeline not found")

    sub_jobs = await db_models.get_subjobs(pipeline_id)

    completed = sum(1 for sj in sub_jobs if sj["status"] == JobStatus.COMPLETED.value)
    total = len(sub_jobs) or 1
    progress = completed / total

    validation = None
    if pipeline.get("result") and isinstance(pipeline["result"], dict):
        v = pipeline["result"].get("validation")
        if v:
            validation = ValidationResult(**v)

    return PipelineStatusResponse(
        pipeline_id=pipeline_id,
        status=JobStatus(pipeline["status"]),
        progress=progress,
        sub_jobs=[JobResponse(**sj) for sj in sub_jobs],
        validation=validation,
    )
