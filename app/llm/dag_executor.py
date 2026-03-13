"""
DAG execution engine:
  - Monitors pipeline jobs for sub-job readiness
  - Enqueues ready sub-jobs (all deps completed)
  - BFS fail-fast: cancels transitive dependents on failure
  - Triggers output validation when pipeline completes
"""
from __future__ import annotations
import asyncio
import json
import logging
from collections import deque

from app.config import get_settings
from app.models import JobStatus, DesiredState
from app import db_models, queue

logger = logging.getLogger(__name__)


class DAGExecutor:
    def __init__(self):
        self._task: asyncio.Task | None = None

    async def start(self) -> None:
        self._task = asyncio.create_task(self._loop())
        logger.info("DAG executor started")

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    async def _loop(self) -> None:
        try:
            while True:
                await asyncio.sleep(2)
                await self.check_pipelines()
        except asyncio.CancelledError:
            pass

    async def check_pipelines(self) -> None:
        """Check all active pipeline jobs and advance their DAGs."""
        pipelines = await db_models.list_jobs(job_type="pipeline", status=JobStatus.RUNNING.value)
        for pipeline in pipelines:
            try:
                await self._advance_pipeline(pipeline)
            except Exception:
                logger.exception("Error advancing pipeline %s", pipeline["id"])

    async def _advance_pipeline(self, pipeline: dict) -> None:
        pipeline_id = pipeline["id"]
        sub_jobs = await db_models.get_subjobs(pipeline_id)
        if not sub_jobs:
            return

        # Check for failed sub-jobs -> BFS cancel dependents
        for sj in sub_jobs:
            if sj["status"] == JobStatus.FAILED.value:
                await self._cancel_transitive_dependents(sj["id"])

        # Enqueue ready sub-jobs
        ready_ids = await db_models.get_ready_subjobs(pipeline_id)
        for job_id in ready_ids:
            job = await db_models.get_job(job_id)
            if job:
                await queue.enqueue_ready(job_id, job["priority"])
                logger.info("DAG: enqueued ready sub-job %s", job_id)

        # Check if pipeline is complete
        terminal = {
            JobStatus.COMPLETED.value,
            JobStatus.CANCELLED.value,
            JobStatus.FAILED.value,
        }
        all_terminal = all(sj["status"] in terminal for sj in sub_jobs)
        if all_terminal:
            await self._finalize_pipeline(pipeline, sub_jobs)

    async def _cancel_transitive_dependents(self, failed_job_id: str) -> None:
        """BFS over reverse edges in job_deps to cancel all transitive dependents."""
        visited: set[str] = set()
        bfs_queue: deque[str] = deque([failed_job_id])

        while bfs_queue:
            current = bfs_queue.popleft()
            dependents = await db_models.get_dependents(current)
            for dep_id in dependents:
                if dep_id in visited:
                    continue
                visited.add(dep_id)

                dep_job = await db_models.get_job(dep_id)
                if not dep_job:
                    continue

                if dep_job["status"] in (
                    JobStatus.COMPLETED.value,
                    JobStatus.CANCELLED.value,
                    JobStatus.FAILED.value,
                ):
                    continue

                await db_models.update_job_status(
                    dep_id, dep_job["version"],
                    status=JobStatus.CANCELLED.value,
                    desired_state=DesiredState.CANCEL.value,
                    error=f"Cancelled: upstream job {failed_job_id} failed",
                )
                await queue.remove_from_all_queues(dep_id)
                bfs_queue.append(dep_id)
                logger.info("DAG: cancelled dependent %s due to failure of %s", dep_id, failed_job_id)

    async def _finalize_pipeline(self, pipeline: dict, sub_jobs: list[dict]) -> None:
        completed = [sj for sj in sub_jobs if sj["status"] == JobStatus.COMPLETED.value]
        failed = [sj for sj in sub_jobs if sj["status"] == JobStatus.FAILED.value]
        cancelled = [sj for sj in sub_jobs if sj["status"] == JobStatus.CANCELLED.value]

        all_completed = len(completed) == len(sub_jobs)
        final_status = JobStatus.COMPLETED.value if all_completed else JobStatus.FAILED.value

        # Structural validation
        validation = {
            "structural_pass": all_completed,
            "completed_count": len(completed),
            "failed_count": len(failed),
            "cancelled_count": len(cancelled),
            "total_count": len(sub_jobs),
        }

        # Try LLM validation if all completed
        if all_completed:
            try:
                llm_result = await self._llm_validate(pipeline, sub_jobs)
                validation["llm_quality_score"] = llm_result.get("score")
                validation["llm_explanation"] = llm_result.get("explanation")
            except Exception:
                logger.exception("LLM validation failed for pipeline %s", pipeline["id"])
                validation["llm_quality_score"] = None
                validation["llm_explanation"] = "LLM validation unavailable"

        result = {
            "validation": validation,
            "sub_job_results": {
                sj["id"]: sj.get("result") for sj in completed
            },
        }

        from datetime import datetime, timezone
        await db_models.update_job_status(
            pipeline["id"], pipeline["version"],
            status=final_status,
            progress=1.0,
            result=result,
            completed_at=datetime.now(timezone.utc).isoformat(),
        )
        logger.info("Pipeline %s finalized as %s", pipeline["id"], final_status)

    async def _llm_validate(self, pipeline: dict, sub_jobs: list[dict]) -> dict:
        settings = get_settings()
        if not settings.gemini_api_key:
            return {"score": None, "explanation": "No API key configured"}

        from google import genai
        from app.llm.prompts import VALIDATE_SYSTEM, VALIDATE_USER

        client = genai.Client(api_key=settings.gemini_api_key)
        instruction = (pipeline.get("payload") or {}).get("instruction", "Unknown")

        results_text = ""
        for sj in sub_jobs:
            results_text += f"\n- {sj['id']} ({sj['type']}): {json.dumps(sj.get('result', {}), default=str)[:500]}"

        prompt = f"{VALIDATE_SYSTEM}\n\n{VALIDATE_USER.format(instruction=instruction, results=results_text)}"

        response = await client.aio.models.generate_content(
            model=settings.gemini_model,
            contents=prompt,
            config={
                "response_mime_type": "application/json",
                "temperature": 0.3,
            },
        )

        return json.loads(response.text)
