"""
Background scheduler tasks:
  1. Delayed -> Ready promotion (every 1s)
  2. Priority aging for starvation prevention (every 30s)
  3. Backpressure monitoring
"""
from __future__ import annotations
import asyncio
import logging
import time

from app.config import get_settings
from app import queue, db_models
from app.models import JobStatus

logger = logging.getLogger(__name__)


class Scheduler:
    def __init__(self):
        self._delayed_task: asyncio.Task | None = None
        self._aging_task: asyncio.Task | None = None

    async def start(self) -> None:
        self._delayed_task = asyncio.create_task(self._delayed_loop())
        self._aging_task = asyncio.create_task(self._aging_loop())
        logger.info("Scheduler started")

    async def stop(self) -> None:
        for task in (self._delayed_task, self._aging_task):
            if task:
                task.cancel()
        await asyncio.gather(
            self._delayed_task or asyncio.sleep(0),
            self._aging_task or asyncio.sleep(0),
            return_exceptions=True,
        )

    async def _delayed_loop(self) -> None:
        settings = get_settings()
        try:
            while True:
                await asyncio.sleep(settings.delayed_poll_interval)
                count = await queue.promote_delayed_jobs()
                if count:
                    logger.debug("Promoted %d delayed jobs to ready", count)
        except asyncio.CancelledError:
            pass

    async def _aging_loop(self) -> None:
        settings = get_settings()
        try:
            while True:
                await asyncio.sleep(settings.aging_interval)
                await self._apply_aging()
        except asyncio.CancelledError:
            pass

    async def _apply_aging(self) -> None:
        """Bump priority of jobs waiting longer than threshold."""
        settings = get_settings()
        jobs_with_scores = await queue.get_ready_jobs_with_scores()
        now_ms = int(time.time() * 1000)
        bumped = 0

        for job_id, score in jobs_with_scores:
            # score = priority * 10^13 + enqueue_time_ms
            priority = int(score // (10**13))
            enqueue_ms = int(score % (10**13))

            wait_seconds = (now_ms - enqueue_ms) / 1000.0
            if wait_seconds > settings.aging_threshold_seconds and priority > 0:
                new_priority = priority - 1
                new_score = new_priority * (10**13) + enqueue_ms
                await queue.update_ready_score(job_id, new_score)
                bumped += 1

        if bumped:
            logger.info("Aging: bumped priority of %d jobs", bumped)


async def check_backpressure() -> tuple[bool, str]:
    """Returns (is_overloaded, reason)."""
    settings = get_settings()

    running_count = await db_models.count_jobs_by_status(JobStatus.RUNNING.value)
    if running_count >= settings.max_concurrent_jobs:
        return True, f"Max concurrent jobs reached ({running_count}/{settings.max_concurrent_jobs})"

    depth = await queue.ready_queue_depth()
    if depth >= settings.max_queue_depth:
        return True, f"Queue depth limit reached ({depth}/{settings.max_queue_depth})"

    return False, ""
