# Resumable Agentic Simulation Pipeline

A distributed job execution engine for long-running scientific simulations. Jobs can be submitted, monitored, paused, resumed, and cancelled with correctness guarantees. An LLM endpoint decomposes natural-language instructions into executable DAGs of sub-jobs.

**Implemented**: Level 1 (Core) + Level 2 (Reliability) + Level 3 (Intelligence)

---

## Quick Start

### Prerequisites

- Python 3.11+
- Redis server (any version; tested with Redis 3.2+ on Windows and 5.0+ on Linux)

### Setup

```bash
# Clone and enter the project
cd resumable-job-orchestrator

# Create and activate virtual environment
python -m venv venv
# Windows:
.\venv\Scripts\activate
# Linux/macOS:
source venv/bin/activate

# Install dependencies
pip install -r requirements.txt

# Configure environment variables
cp .env.example .env
# Edit .env — at minimum set GEMINI_API_KEY for Level 3 features
```

### Environment Variables


| Variable              | Default                    | Description                                                    |
| --------------------- | -------------------------- | -------------------------------------------------------------- |
| `REDIS_URL`           | `redis://localhost:6379/0` | Redis connection URL                                           |
| `DATABASE_PATH`       | `jobs.db`                  | SQLite database file path                                      |
| `NUM_WORKERS`         | `4`                        | Number of async worker coroutines                              |
| `MAX_CONCURRENT_JOBS` | `10`                       | Backpressure: max simultaneous RUNNING jobs                    |
| `MAX_QUEUE_DEPTH`     | `100`                      | Backpressure: max jobs in ready queue                          |
| `LEASE_TTL_SECONDS`   | `30`                       | Worker lease duration (heartbeat renewal)                      |
| `GEMINI_API_KEY`      | —                          | Required for Level 3 (LLM decomposition). Free tier available. |
| `GEMINI_MODEL`        | `gemini-2.0-flash`         | Google Gemini model for decomposition/validation               |


### Run the Server

```bash
# Start Redis (if not running as a service)
redis-server

# Start the application
uvicorn app.main:app --reload --host 0.0.0.0 --port 8000
```

The API docs are available at `http://localhost:8000/docs` (Swagger UI).

### Run Tests

```bash
# Ensure Redis is running on localhost:6379
pytest tests/ -v
```

Tests use Redis DB 15 (isolated from production) and temporary SQLite files.

---

## Features Implemented

### Level 1 — Core

- **Job queue with async workers**: Custom asyncio-based worker pool that dequeues from a Redis priority sorted set.
- **Persistent job state**: SQLite (WAL mode) stores all job metadata, checkpoints, and results.
- **Status API**: Full CRUD — submit, list (with filters), get status/progress/checkpoint.
- **Pause/Resume/Cancel**: Clean state machine with `desired_state` as the source of truth (pub/sub as accelerator only).
- **Checkpoint-aware simulation**: Long-running simulations write periodic checkpoints. On resume, execution continues from the last committed checkpoint — no work is repeated.

### Level 2 — Reliability

- **Atomic lease claim**: Redis `SET NX + TTL` ensures at-most-one worker executes a job. Inflight visibility queue protects against the dequeue-to-lease race (dequeue uses an atomic Lua script for Redis < 5.0 compatibility).
- **Recovery sweep**: Periodic background task detects expired leases and stale RUNNING jobs (with a staleness threshold to prevent flapping), re-enqueues them to resume from checkpoint.
- **Priority scheduling with aging**: Priority 0 (highest) to 10 (lowest). A periodic aging task bumps the effective priority of long-waiting jobs to prevent starvation.
- **Backpressure**: HTTP 429 with `Retry-After` when active jobs or queue depth exceed limits.
- **Retry with exponential backoff**: Failed jobs are placed in a delayed queue (`jobs:delayed`) and promoted back to the ready queue after `base_delay * 2^attempt` seconds.
- **Optimistic concurrency**: Every status transition uses `WHERE version = ?` to prevent races (two recovery sweeps, pause vs. completion, etc.).

### Level 3 — Intelligence

- **LLM decomposition endpoint**: `POST /jobs/decompose` accepts a natural-language instruction and calls Google Gemini 2.0 Flash to produce a validated DAG of sub-jobs.
- **DAG validation**: Kahn's algorithm checks for cycles; all dependency references are verified.
- **DAG execution engine**: Background task monitors pipelines, queries `job_deps` for readiness, enqueues ready sub-jobs, and automatically parallelizes independent branches.
- **Fail-fast**: When a sub-job fails, BFS traversal of reverse edges in `job_deps` cancels all transitive dependents.
- **Output validation**: Two layers — (1) structural checks (all sub-jobs completed, outputs present) and (2) optional LLM critique as a heuristic quality signal (not ground truth).

---

## API Endpoints


| Method | Path                  | Description                                             |
| ------ | --------------------- | ------------------------------------------------------- |
| `POST` | `/jobs`               | Submit a new job                                        |
| `GET`  | `/jobs`               | List jobs (filter by `status`, `type`, `parent_job_id`) |
| `GET`  | `/jobs/{id}`          | Get job details, progress, checkpoint, result           |
| `POST` | `/jobs/{id}/pause`    | Pause a running job                                     |
| `POST` | `/jobs/{id}/resume`   | Resume a paused job                                     |
| `POST` | `/jobs/{id}/cancel`   | Cancel a job (pending, running, or paused)              |
| `POST` | `/jobs/decompose`     | Decompose NL instruction into a DAG (Level 3)           |
| `GET`  | `/jobs/pipeline/{id}` | Get pipeline status with sub-job details                |
| `GET`  | `/health`             | Health check                                            |


---

## Architectural Decisions

### Why FastAPI + Custom Async Workers (not Celery/ARQ)

The problem demands precise control over pause/resume/cancel semantics, checkpoint logic, lease-based correctness, and priority scheduling. Celery is synchronous-first and its task model doesn't natively support pause/resume or lease-based idempotency. ARQ is in maintenance-only mode. A thin custom worker layer built on `asyncio` gives us full control over the correctness properties the problem requires, while keeping the code debuggable and explainable.

### Why Redis for Queues + Leases + Pub/Sub

Redis handles five concerns with a single dependency: (1) priority queue via sorted sets, (2) delayed retry queue via a second sorted set, (3) inflight visibility timeout via a third sorted set, (4) atomic lease claim via `SET NX EX`, and (5) control signal acceleration via pub/sub channels. This avoids introducing separate systems for queuing and coordination.

### Why SQLite (WAL Mode)

SQLite provides persistent job state with zero configuration — no separate database server to manage. WAL mode enables concurrent readers with a single writer, and `busy_timeout` handles short contention windows. Checkpoints are written every 5 steps (not every step) to minimize write pressure. For a production deployment, this would swap to PostgreSQL — the async interface via `aiosqlite` makes this a straightforward migration.

### Why `desired_state` as Source of Truth (not Pub/Sub alone)

Redis pub/sub is fire-and-forget — if a subscriber is down when a message is published, the message is lost. For pause and cancel operations, we store `desired_state` (`RUN`/`PAUSE`/`CANCEL`) in SQLite. Workers poll this between simulation steps. Pub/sub is used only as a latency optimization to wake the worker faster. This guarantees eventual correctness even if a pub/sub message is missed.

### Why the Inflight Queue

There's a subtle race: a worker atomically pops from `jobs:ready` (via a Lua script using `ZRANGE`+`ZREM` for Redis < 5.0 compatibility), then crashes before `SET NX` (acquiring the lease). The job is now in neither queue. The `jobs:inflight` sorted set with visibility-timeout scores closes this gap. The recovery sweep re-enqueues expired inflight entries, ensuring no job is silently lost.

### Why Optimistic Concurrency (`version`)

Multiple processes may try to update the same job simultaneously (recovery sweep, worker completion, API pause request). Every status-changing `UPDATE` uses `WHERE id = ? AND version = ?` and increments the version. If the update affects 0 rows, the caller knows another process changed the state and stops gracefully. This prevents double-recovery, pause-vs-completion races, and post-cancel completion writes.

### Why `job_deps` Table (not JSON)

Storing DAG dependencies in a normalized `job_deps(job_id, depends_on)` table makes readiness queries trivial: "find PENDING sub-jobs where all deps are COMPLETED" is a single SQL query with `NOT EXISTS`. It also makes fail-fast BFS traversal simple: "find all jobs that depend on the failed job" is `SELECT job_id FROM job_deps WHERE depends_on = ?`. No JSON scanning needed.

### Output Validation: Structural + Heuristic

After a pipeline completes, we run deterministic structural checks (all sub-jobs completed, all expected outputs present). Optionally, we call the LLM for a completeness/quality critique. The LLM assessment is explicitly framed as a "heuristic quality signal" in both the API response and this documentation — it is not ground truth. This avoids the "LLM judged itself" concern while still providing a useful quality signal.

---

## Correctness Model

The system makes three defensible correctness claims:

1. **At most one worker holds the lease at a time.** Redis `SET NX` is atomic. If two workers race for the same job, exactly one succeeds. The inflight visibility queue ensures no job is lost between dequeue and lease claim.
2. **If a job is re-run after a crash, it resumes from the last committed checkpoint.** The recovery sweep detects stale RUNNING jobs (lease expired + `updated_at` older than the staleness threshold + `desired_state != CANCEL`) and re-enqueues them. The worker reads the existing checkpoint and continues from the saved step.
3. **Simulation steps are idempotent relative to checkpoint state.** The checkpoint captures the step number and accumulated state. Resuming from step N means re-executing from step N onward. Steps before N are not re-executed. The simulation function is deterministic given the same starting state.

---

## Known Limitations

- **SQLite write concurrency**: WAL mode supports one writer at a time. Under high worker counts, checkpoint writes may experience brief contention. Acceptable for assessment scope; PostgreSQL would solve this.
- **Redis 3.x compatibility**: The Windows Redis build is version 3.2 (circa 2016). The dequeue operation uses a Lua script (`ZRANGE`+`ZREM` atomically) instead of `ZPOPMIN` for compatibility. On Linux with Redis 5.0+, `ZPOPMIN` could be used directly for a minor simplification.
- **LLM decomposition requires API key**: Level 3 features require a valid `GEMINI_API_KEY` (free tier: 15 RPM on Gemini 2.0 Flash). Without it, the decompose endpoint returns a 502 error.
- **Single-node architecture**: All workers run in-process via `asyncio`. For true distributed execution, workers would need to be separate processes with shared Redis + PostgreSQL.
- **No persistent Redis**: If Redis restarts, queue state is lost. Jobs in SQLite with `status=RUNNING` will be recovered by the sweep, but queue ordering information is rebuilt with default priority.

---

## Interesting LLM Conversation

The trickiest part of the LLM integration was getting Gemini to return a reliably parseable DAG. Early prompts produced inconsistent output — missing `id` fields, dependencies referenced in free text instead of exact IDs, and occasional cycles (e.g., `A -> B -> A`) that would deadlock execution.

The fix was a three-layer defense: (1) enforce JSON output by setting Gemini’s `response_mime_type="application/json"` rather than relying on prompt instructions alone, (2) validate the response using Pydantic (`DAGSubJob`) so malformed nodes fail fast with actionable errors, and (3) run Kahn’s algorithm to detect cycles and dangling dependency references before writing any jobs to SQLite. Invalid DAGs are rejected up-front (HTTP 422) with validation details, so the executor only ever sees a well-formed, runnable graph. The same philosophy is used for output validation: deterministic structural checks are the source of truth, while the LLM critique is explicitly labeled as a heuristic quality signal, not ground truth.

---

## One Thing I'd Do Differently With More Time

I would replace SQLite with PostgreSQL and use `SELECT ... FOR UPDATE SKIP LOCKED` for the dequeue operation, eliminating the need for a separate Redis queue entirely. PostgreSQL can serve as both the persistent store and the job queue, reducing operational complexity to a single external dependency. The current Redis + SQLite split is the right call for a time-boxed assessment (zero config, fast iteration), but in production the queue-in-the-database pattern with PostgreSQL advisory locks is more operationally sound.

---

## Project Structure

```
app/
  main.py              # FastAPI app, lifespan, routers
  config.py            # Settings via pydantic-settings
  models.py            # Pydantic request/response schemas
  database.py          # SQLite setup (WAL mode) with aiosqlite
  db_models.py         # SQL tables (jobs + job_deps) + CRUD with optimistic concurrency
  queue.py             # Redis triple-queue (ready + delayed + inflight) + lease ops
  worker.py            # Async worker pool with lease claim + desired_state polling
  scheduler.py         # Scheduler loop (delayed→ready), aging, backpressure
  recovery.py          # Recovery sweep for expired leases + stale RUNNING jobs
  simulator.py         # Simulated tasks with periodic checkpoints
  llm/
    decomposer.py      # NL → validated DAG (Kahn's cycle check)
    dag_executor.py    # DAG execution (job_deps queries + BFS fail-fast)
    prompts.py         # LLM prompt templates
  routes/
    jobs.py            # Level 1+2 REST endpoints
    decompose.py       # Level 3 endpoint
tests/
  test_job_lifecycle.py    # Cancel, pause/resume, lease, priority, aging
  test_worker_recovery.py  # Crash recovery with lease expiry
  test_dag.py              # DAG validation + execution + fail-fast
```

