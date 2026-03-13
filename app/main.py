"""
FastAPI application assembly with lifespan management.
Starts/stops: worker pool, scheduler, recovery sweep, DAG executor.
"""
from __future__ import annotations
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.database import init_db
from app.queue import close_redis
from app.worker import WorkerPool
from app.scheduler import Scheduler
from app.recovery import RecoverySweep
from app.llm.dag_executor import DAGExecutor
from app.routes import jobs, decompose

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)

worker_pool = WorkerPool()
scheduler = Scheduler()
recovery = RecoverySweep()
dag_executor = DAGExecutor()


@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    await worker_pool.start()
    await scheduler.start()
    await recovery.start()
    await dag_executor.start()
    logging.getLogger(__name__).info("All subsystems started")
    yield
    await dag_executor.stop()
    await recovery.stop()
    await scheduler.stop()
    await worker_pool.stop()
    await close_redis()
    logging.getLogger(__name__).info("All subsystems stopped")


app = FastAPI(
    title="Resumable Simulation Pipeline",
    description="Distributed job execution engine with pause/resume/cancel, "
                "priority scheduling, and LLM-powered DAG decomposition.",
    version="1.0.0",
    lifespan=lifespan,
)

# Note: decompose router must be registered before jobs router
# because /jobs/decompose must match before /jobs/{job_id}
app.include_router(decompose.router)
app.include_router(jobs.router)


@app.get("/health")
async def health():
    return {"status": "ok"}
