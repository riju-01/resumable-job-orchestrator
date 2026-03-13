from __future__ import annotations
import json
import uuid
from datetime import datetime, timezone
from typing import Any
from app.database import get_db
from app.models import JobStatus, DesiredState


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _parse_json(val: str | None) -> dict | None:
    if val is None:
        return None
    if isinstance(val, dict):
        return val
    try:
        return json.loads(val)
    except (json.JSONDecodeError, TypeError):
        return None


def _row_to_dict(row) -> dict[str, Any]:
    d = dict(row)
    for key in ("payload", "result", "checkpoint"):
        d[key] = _parse_json(d.get(key))
    return d


async def create_job(
    job_type: str,
    payload: dict | None = None,
    priority: int = 5,
    max_retries: int = 3,
    parent_job_id: str | None = None,
    job_id: str | None = None,
) -> dict[str, Any]:
    jid = job_id or str(uuid.uuid4())
    now = _now()
    async with get_db() as db:
        await db.execute(
            """INSERT INTO jobs
               (id, type, status, desired_state, priority, payload,
                max_retries, parent_job_id, version, created_at, updated_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?)""",
            (
                jid, job_type, JobStatus.PENDING.value, DesiredState.RUN.value,
                priority, json.dumps(payload) if payload else None,
                max_retries, parent_job_id, now, now,
            ),
        )
        await db.commit()
    return await get_job(jid)


async def get_job(job_id: str) -> dict[str, Any] | None:
    async with get_db() as db:
        cursor = await db.execute("SELECT * FROM jobs WHERE id = ?", (job_id,))
        row = await cursor.fetchone()
        return _row_to_dict(row) if row else None


async def list_jobs(
    status: str | None = None,
    job_type: str | None = None,
    parent_job_id: str | None = None,
) -> list[dict[str, Any]]:
    clauses: list[str] = []
    params: list[Any] = []
    if status:
        clauses.append("status = ?")
        params.append(status)
    if job_type:
        clauses.append("type = ?")
        params.append(job_type)
    if parent_job_id:
        clauses.append("parent_job_id = ?")
        params.append(parent_job_id)

    where = " WHERE " + " AND ".join(clauses) if clauses else ""
    async with get_db() as db:
        cursor = await db.execute(
            f"SELECT * FROM jobs{where} ORDER BY created_at DESC", params
        )
        rows = await cursor.fetchall()
        return [_row_to_dict(r) for r in rows]


async def update_job_status(
    job_id: str,
    version: int,
    status: str | None = None,
    desired_state: str | None = None,
    progress: float | None = None,
    checkpoint: dict | None = None,
    result: dict | None = None,
    error: str | None = None,
    lease_owner: str | None = None,
    lease_expires_at: str | None = None,
    attempt: int | None = None,
    started_at: str | None = None,
    completed_at: str | None = None,
) -> bool:
    """Update a job with optimistic concurrency. Returns True if update succeeded."""
    sets: list[str] = ["version = version + 1", "updated_at = ?"]
    params: list[Any] = [_now()]

    if status is not None:
        sets.append("status = ?")
        params.append(status)
    if desired_state is not None:
        sets.append("desired_state = ?")
        params.append(desired_state)
    if progress is not None:
        sets.append("progress = ?")
        params.append(progress)
    if checkpoint is not None:
        sets.append("checkpoint = ?")
        params.append(json.dumps(checkpoint))
    if result is not None:
        sets.append("result = ?")
        params.append(json.dumps(result))
    if error is not None:
        sets.append("error = ?")
        params.append(error)
    if lease_owner is not None:
        sets.append("lease_owner = ?")
        params.append(lease_owner)
    if lease_expires_at is not None:
        sets.append("lease_expires_at = ?")
        params.append(lease_expires_at)
    if attempt is not None:
        sets.append("attempt = ?")
        params.append(attempt)
    if started_at is not None:
        sets.append("started_at = ?")
        params.append(started_at)
    if completed_at is not None:
        sets.append("completed_at = ?")
        params.append(completed_at)

    params.extend([job_id, version])
    sql = f"UPDATE jobs SET {', '.join(sets)} WHERE id = ? AND version = ?"

    async with get_db() as db:
        cursor = await db.execute(sql, params)
        await db.commit()
        return cursor.rowcount > 0


async def clear_job_error(job_id: str, version: int) -> bool:
    async with get_db() as db:
        cursor = await db.execute(
            """UPDATE jobs SET error = NULL, version = version + 1, updated_at = ?
               WHERE id = ? AND version = ?""",
            (_now(), job_id, version),
        )
        await db.commit()
        return cursor.rowcount > 0


async def count_jobs_by_status(status: str) -> int:
    async with get_db() as db:
        cursor = await db.execute(
            "SELECT COUNT(*) FROM jobs WHERE status = ?", (status,)
        )
        row = await cursor.fetchone()
        return row[0] if row else 0


# ---------- DAG dependency helpers ----------

async def add_job_dep(job_id: str, depends_on: str) -> None:
    async with get_db() as db:
        await db.execute(
            "INSERT OR IGNORE INTO job_deps (job_id, depends_on) VALUES (?, ?)",
            (job_id, depends_on),
        )
        await db.commit()


async def get_ready_subjobs(parent_job_id: str) -> list[str]:
    async with get_db() as db:
        cursor = await db.execute(
            """SELECT j.id FROM jobs j
               WHERE j.parent_job_id = ?
                 AND j.status = 'PENDING'
                 AND j.desired_state = 'RUN'
                 AND NOT EXISTS (
                     SELECT 1 FROM job_deps d
                     JOIN jobs dep ON dep.id = d.depends_on
                     WHERE d.job_id = j.id AND dep.status != 'COMPLETED'
                 )""",
            (parent_job_id,),
        )
        rows = await cursor.fetchall()
        return [row[0] for row in rows]


async def get_dependents(job_id: str) -> list[str]:
    """Get direct dependents of a job (reverse edges)."""
    async with get_db() as db:
        cursor = await db.execute(
            "SELECT job_id FROM job_deps WHERE depends_on = ?", (job_id,)
        )
        rows = await cursor.fetchall()
        return [row[0] for row in rows]


async def get_subjobs(parent_job_id: str) -> list[dict[str, Any]]:
    return await list_jobs(parent_job_id=parent_job_id)


async def get_stale_running_jobs(staleness_threshold_iso: str) -> list[dict[str, Any]]:
    async with get_db() as db:
        cursor = await db.execute(
            """SELECT * FROM jobs
               WHERE status = 'RUNNING'
                 AND desired_state != 'CANCEL'
                 AND updated_at < ?""",
            (staleness_threshold_iso,),
        )
        rows = await cursor.fetchall()
        return [_row_to_dict(r) for r in rows]
