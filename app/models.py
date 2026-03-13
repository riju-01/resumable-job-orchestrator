from __future__ import annotations
from pydantic import BaseModel, Field
from enum import Enum
from datetime import datetime
from typing import Any


class JobStatus(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    PAUSED = "PAUSED"
    CANCELLED = "CANCELLED"


class DesiredState(str, Enum):
    RUN = "RUN"
    PAUSE = "PAUSE"
    CANCEL = "CANCEL"


# ---------- Request schemas ----------

class JobCreate(BaseModel):
    type: str = "simulation"
    payload: dict[str, Any] = Field(default_factory=dict)
    priority: int = Field(default=5, ge=0, le=10)
    max_retries: int = Field(default=3, ge=0)


class DAGRequest(BaseModel):
    instruction: str


# ---------- Response schemas ----------

class JobResponse(BaseModel):
    id: str
    type: str
    status: JobStatus
    desired_state: DesiredState
    priority: int
    payload: dict[str, Any] | None = None
    result: dict[str, Any] | None = None
    checkpoint: dict[str, Any] | None = None
    progress: float
    attempt: int
    max_retries: int
    error: str | None = None
    parent_job_id: str | None = None
    lease_owner: str | None = None
    version: int
    created_at: datetime | None = None
    updated_at: datetime | None = None
    started_at: datetime | None = None
    completed_at: datetime | None = None


class JobListResponse(BaseModel):
    jobs: list[JobResponse]
    total: int


class DAGSubJob(BaseModel):
    id: str
    type: str
    description: str
    params: dict[str, Any] = Field(default_factory=dict)
    depends_on: list[str] = Field(default_factory=list)


class DAGResponse(BaseModel):
    pipeline_id: str
    instruction: str
    jobs: list[DAGSubJob]
    total_jobs: int


class ValidationResult(BaseModel):
    structural_pass: bool
    completed_count: int
    failed_count: int
    cancelled_count: int
    total_count: int
    llm_quality_score: float | None = None
    llm_explanation: str | None = None


class PipelineStatusResponse(BaseModel):
    pipeline_id: str
    status: JobStatus
    progress: float
    sub_jobs: list[JobResponse]
    validation: ValidationResult | None = None
