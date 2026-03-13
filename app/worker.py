"""
Async worker pool with:
  - Inflight visibility timeout + atomic lease claim (SET NX)
  - Lease renewal heartbeat
  - desired_state polling (source of truth) + pub/sub acceleration
  - Optimistic concurrency (version) on all status transitions
  - Checkpoint-aware simulation execution
"""
from __future__ import annotations
import asyncio
import logging
import uuid
from datetime import datetime, timezone

from app.config import get_settings
from app.models import JobStatus, DesiredState
from app import db_models, queue
from app.simulator import run_simulation

logger = logging.getLogger(__name__)


class WorkerPool:
    def __init__(self, num_workers: int | None = None):
        settings = get_settings()
        self.num_workers = num_workers or settings.num_workers
        self.worker_tasks: list[asyncio.Task] = []
        self._shutdown = asyncio.Event()
        self._active_jobs: dict[str, asyncio.Event] = {}  # job_id -> stop event

    async def start(self) -> None:
        self._shutdown.clear()
        for i in range(self.num_workers):
            worker_id = f"worker-{uuid.uuid4().hex[:8]}"
            task = asyncio.create_task(self._worker_loop(worker_id))
            self.worker_tasks.append(task)
        logger.info("Started %d workers", self.num_workers)

    async def stop(self) -> None:
        self._shutdown.set()
        for task in self.worker_tasks:
            task.cancel()
        await asyncio.gather(*self.worker_tasks, return_exceptions=True)
        self.worker_tasks.clear()
        logger.info("All workers stopped")

    async def _worker_loop(self, worker_id: str) -> None:
        settings = get_settings()
        logger.info("Worker %s starting", worker_id)

        while not self._shutdown.is_set():
            try:
                job_id = await queue.dequeue_ready()
                if job_id is None:
                    await asyncio.sleep(0.5)
                    continue

                # Step 2: add to inflight with visibility timeout
                visibility_ms = settings.lease_ttl_seconds * 1000
                await queue.add_to_inflight(job_id, visibility_ms)

                # Step 3: atomic lease claim
                got_lease = await queue.acquire_lease(
                    job_id, worker_id, settings.lease_ttl_seconds
                )
                if not got_lease:
                    await queue.remove_from_inflight(job_id)
                    logger.debug("Worker %s lost lease race for %s", worker_id, job_id)
                    continue

                # Lease acquired — remove from inflight, we own it
                await queue.remove_from_inflight(job_id)

                # Load job from DB
                job = await db_models.get_job(job_id)
                if not job:
                    await queue.release_lease(job_id)
                    continue

                # Check if job was cancelled while queued
                if job["desired_state"] == DesiredState.CANCEL.value:
                    await db_models.update_job_status(
                        job_id, job["version"],
                        status=JobStatus.CANCELLED.value,
                    )
                    await queue.release_lease(job_id)
                    continue

                # Transition to RUNNING with optimistic concurrency
                now = datetime.now(timezone.utc).isoformat()
                ok = await db_models.update_job_status(
                    job_id, job["version"],
                    status=JobStatus.RUNNING.value,
                    lease_owner=worker_id,
                    lease_expires_at=now,
                    started_at=now if job["started_at"] is None else None,
                )
                if not ok:
                    # State changed underneath us — release and move on
                    await queue.release_lease(job_id)
                    continue

                logger.info("Worker %s running job %s", worker_id, job_id)
                await self._execute_job(worker_id, job_id)

            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Worker %s error", worker_id)
                await asyncio.sleep(1)

    async def _execute_job(self, worker_id: str, job_id: str) -> None:
        settings = get_settings()
        stop_event = asyncio.Event()
        self._active_jobs[job_id] = stop_event

        pubsub = await queue.subscribe_control(job_id)
        pubsub_task = asyncio.create_task(
            self._listen_pubsub(pubsub, stop_event)
        )

        renew_task = asyncio.create_task(
            self._renew_lease_loop(job_id, settings.lease_ttl_seconds, settings.lease_renew_interval)
        )

        stopped_reason: str | None = None
        crashed = False

        try:
            job = await db_models.get_job(job_id)

            async def on_checkpoint(step: int, progress: float, cp: dict) -> None:
                nonlocal job
                job = await db_models.get_job(job_id)
                if job:
                    await db_models.update_job_status(
                        job_id, job["version"],
                        progress=progress,
                        checkpoint=cp,
                    )

            async def should_stop() -> bool:
                nonlocal stopped_reason
                if stop_event.is_set():
                    j = await db_models.get_job(job_id)
                    if j and j["desired_state"] == DesiredState.CANCEL.value:
                        stopped_reason = "cancel"
                    elif j and j["desired_state"] == DesiredState.PAUSE.value:
                        stopped_reason = "pause"
                    return True

                j = await db_models.get_job(job_id)
                if j and j["desired_state"] != DesiredState.RUN.value:
                    if j["desired_state"] == DesiredState.CANCEL.value:
                        stopped_reason = "cancel"
                    elif j["desired_state"] == DesiredState.PAUSE.value:
                        stopped_reason = "pause"
                    stop_event.set()
                    return True
                return False

            result = await run_simulation(
                job_id=job_id,
                payload=job["payload"] if job else None,
                checkpoint=job["checkpoint"] if job else None,
                on_checkpoint=on_checkpoint,
                should_stop=should_stop,
            )

            job = await db_models.get_job(job_id)
            if not job:
                return

            if stopped_reason == "cancel":
                await db_models.update_job_status(
                    job_id, job["version"],
                    status=JobStatus.CANCELLED.value,
                )
            elif stopped_reason == "pause":
                await db_models.update_job_status(
                    job_id, job["version"],
                    status=JobStatus.PAUSED.value,
                )
            else:
                await db_models.update_job_status(
                    job_id, job["version"],
                    status=JobStatus.COMPLETED.value,
                    progress=1.0,
                    result=result,
                    completed_at=datetime.now(timezone.utc).isoformat(),
                )
                logger.info("Job %s completed", job_id)

        except asyncio.CancelledError:
            # Worker task killed (crash simulation). Stop child tasks but do NOT
            # release the lease — let it expire via TTL so recovery sweep detects it.
            crashed = True
            raise
        except Exception as exc:
            logger.exception("Job %s failed: %s", job_id, exc)
            await self._handle_failure(job_id, str(exc))
        finally:
            renew_task.cancel()
            pubsub_task.cancel()
            await asyncio.gather(renew_task, pubsub_task, return_exceptions=True)
            if not crashed:
                try:
                    await pubsub.unsubscribe()
                    await pubsub.aclose()
                except Exception:
                    pass
                await queue.release_lease(job_id)
            self._active_jobs.pop(job_id, None)

    async def _handle_failure(self, job_id: str, error_msg: str) -> None:
        settings = get_settings()
        job = await db_models.get_job(job_id)
        if not job:
            return

        attempt = job["attempt"] + 1
        if attempt < job["max_retries"]:
            delay = min(
                settings.retry_base_delay * (2 ** attempt),
                settings.retry_max_delay,
            )
            import time
            run_at_ms = int(time.time() * 1000) + int(delay * 1000)

            await db_models.update_job_status(
                job_id, job["version"],
                status=JobStatus.PENDING.value,
                attempt=attempt,
                error=error_msg,
            )
            await queue.enqueue_delayed(job_id, run_at_ms)
            logger.info("Job %s retry %d/%d in %.1fs", job_id, attempt, job["max_retries"], delay)
        else:
            await db_models.update_job_status(
                job_id, job["version"],
                status=JobStatus.FAILED.value,
                attempt=attempt,
                error=error_msg,
                completed_at=datetime.now(timezone.utc).isoformat(),
            )
            logger.warning("Job %s permanently failed after %d attempts", job_id, attempt)

    async def _renew_lease_loop(self, job_id: str, ttl: int, interval: int) -> None:
        try:
            while True:
                await asyncio.sleep(interval)
                renewed = await queue.renew_lease(job_id, ttl)
                if not renewed:
                    logger.warning("Lease renewal failed for %s", job_id)
                    break
        except asyncio.CancelledError:
            pass

    async def _listen_pubsub(self, pubsub, stop_event: asyncio.Event) -> None:
        """Listen for control signals (PAUSE/CANCEL) and set stop_event."""
        try:
            async for msg in pubsub.listen():
                if msg["type"] == "message":
                    signal = msg["data"]
                    if signal in ("PAUSE", "CANCEL"):
                        stop_event.set()
                        break
        except asyncio.CancelledError:
            pass
        except Exception:
            pass
