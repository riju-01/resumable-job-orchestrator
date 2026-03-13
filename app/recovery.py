"""
Recovery sweep for:
  1. Expired inflight jobs (ZPOPMIN-to-lease gap protection)
  2. Stale RUNNING jobs (worker died, lease expired)

Runs periodically as a background task.
"""
from __future__ import annotations
import asyncio
import logging
from datetime import datetime, timezone, timedelta

from app.config import get_settings
from app.models import JobStatus
from app import db_models, queue

logger = logging.getLogger(__name__)


class RecoverySweep:
    def __init__(self):
        self._task: asyncio.Task | None = None

    async def start(self) -> None:
        self._task = asyncio.create_task(self._loop())
        logger.info("Recovery sweep started")

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    async def _loop(self) -> None:
        settings = get_settings()
        try:
            while True:
                await asyncio.sleep(settings.recovery_sweep_interval)
                await self.run_once()
        except asyncio.CancelledError:
            pass

    async def run_once(self) -> int:
        """Run one sweep. Returns number of jobs recovered."""
        recovered = 0
        recovered += await self._recover_expired_inflight()
        recovered += await self._recover_stale_running()
        if recovered:
            logger.info("Recovery sweep recovered %d jobs", recovered)
        return recovered

    async def _recover_expired_inflight(self) -> int:
        expired = await queue.get_expired_inflight()
        count = 0
        for job_id in expired:
            job = await db_models.get_job(job_id)
            if not job:
                continue
            if job["status"] in (
                JobStatus.COMPLETED.value,
                JobStatus.CANCELLED.value,
                JobStatus.FAILED.value,
            ):
                continue
            # Re-enqueue
            await queue.enqueue_ready(job_id, job["priority"])
            count += 1
            logger.info("Recovered inflight job %s", job_id)
        return count

    async def _recover_stale_running(self) -> int:
        settings = get_settings()
        staleness = timedelta(
            seconds=settings.lease_ttl_seconds * settings.heartbeat_staleness_factor
        )
        threshold = (datetime.now(timezone.utc) - staleness).isoformat()

        # Query filters: status=RUNNING, desired_state!=CANCEL, updated_at < threshold
        stale_jobs = await db_models.get_stale_running_jobs(threshold)
        count = 0
        for job in stale_jobs:
            lease_exists = await queue.check_lease_exists(job["id"])
            if lease_exists:
                continue

            ok = await db_models.update_job_status(
                job["id"], job["version"],
                status=JobStatus.PENDING.value,
            )
            if ok:
                await queue.enqueue_ready(job["id"], job["priority"])
                count += 1
                logger.info(
                    "Recovered stale RUNNING job %s (will resume from checkpoint)",
                    job["id"],
                )
        return count
