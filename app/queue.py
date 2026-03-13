"""
Redis triple-queue system:
  - jobs:ready    (sorted set, score = priority * 10^13 + enqueue_time_ms)
  - jobs:delayed  (sorted set, score = run_at_timestamp_ms)
  - jobs:inflight (sorted set, score = visibility_expiry_ms)

Plus lease operations (SET NX + TTL) and pub/sub control signals.
"""
from __future__ import annotations
import time
import redis.asyncio as redis
from app.config import get_settings

READY_KEY = "jobs:ready"
DELAYED_KEY = "jobs:delayed"
INFLIGHT_KEY = "jobs:inflight"

_redis_pool: redis.Redis | None = None


async def get_redis() -> redis.Redis:
    global _redis_pool
    if _redis_pool is None:
        settings = get_settings()
        _redis_pool = redis.from_url(settings.redis_url, decode_responses=True)
    return _redis_pool


def set_redis(r: redis.Redis) -> None:
    global _redis_pool
    _redis_pool = r


async def close_redis() -> None:
    global _redis_pool
    if _redis_pool:
        await _redis_pool.aclose()
        _redis_pool = None


def _priority_score(priority: int) -> float:
    """Score = priority * 10^13 + enqueue_time_ms. Lower score = higher priority."""
    return priority * (10**13) + int(time.time() * 1000)


# ---------- Enqueue / Dequeue ----------

async def enqueue_ready(job_id: str, priority: int) -> None:
    r = await get_redis()
    score = _priority_score(priority)
    await r.zadd(READY_KEY, {job_id: score})


async def enqueue_delayed(job_id: str, run_at_ms: float) -> None:
    r = await get_redis()
    await r.zadd(DELAYED_KEY, {job_id: run_at_ms})


async def dequeue_ready() -> str | None:
    """Atomically pop highest-priority job from ready queue. Returns job_id or None.

    Uses ZRANGE+ZREM instead of ZPOPMIN for compatibility with Redis < 5.0.
    A Lua script makes the read-then-remove atomic.
    """
    r = await get_redis()
    lua = """
    local result = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
    if #result == 0 then
        return nil
    end
    redis.call('ZREM', KEYS[1], result[1])
    return result[1]
    """
    job_id = await r.eval(lua, 1, READY_KEY)
    return job_id


async def add_to_inflight(job_id: str, visibility_timeout_ms: int) -> None:
    r = await get_redis()
    expiry = int(time.time() * 1000) + visibility_timeout_ms
    await r.zadd(INFLIGHT_KEY, {job_id: expiry})


async def remove_from_inflight(job_id: str) -> None:
    r = await get_redis()
    await r.zrem(INFLIGHT_KEY, job_id)


async def get_expired_inflight() -> list[str]:
    r = await get_redis()
    now_ms = int(time.time() * 1000)
    results = await r.zrangebyscore(INFLIGHT_KEY, "-inf", now_ms)
    if results:
        await r.zremrangebyscore(INFLIGHT_KEY, "-inf", now_ms)
    return results or []


# ---------- Delayed -> Ready promotion ----------

async def promote_delayed_jobs() -> int:
    """Move due delayed jobs to the ready queue, preserving original priority."""
    from app import db_models

    r = await get_redis()
    now_ms = int(time.time() * 1000)
    due_jobs = await r.zrangebyscore(DELAYED_KEY, "-inf", now_ms)
    if not due_jobs:
        return 0
    pipe = r.pipeline()
    for job_id in due_jobs:
        pipe.zrem(DELAYED_KEY, job_id)
    await pipe.execute()

    count = 0
    for job_id in due_jobs:
        job = await db_models.get_job(job_id)
        priority = job["priority"] if job else 5
        await enqueue_ready(job_id, priority=priority)
        count += 1
    return count


# ---------- Lease operations ----------

def _lease_key(job_id: str) -> str:
    return f"job:{job_id}:lease"


async def acquire_lease(job_id: str, worker_id: str, ttl_seconds: int) -> bool:
    r = await get_redis()
    result = await r.set(_lease_key(job_id), worker_id, nx=True, ex=ttl_seconds)
    return result is not None


async def renew_lease(job_id: str, ttl_seconds: int) -> bool:
    r = await get_redis()
    return bool(await r.expire(_lease_key(job_id), ttl_seconds))


async def release_lease(job_id: str) -> None:
    r = await get_redis()
    await r.delete(_lease_key(job_id))


async def check_lease_exists(job_id: str) -> bool:
    r = await get_redis()
    return bool(await r.exists(_lease_key(job_id)))


# ---------- Queue removal (for cancel) ----------

async def remove_from_all_queues(job_id: str) -> None:
    r = await get_redis()
    pipe = r.pipeline()
    pipe.zrem(READY_KEY, job_id)
    pipe.zrem(DELAYED_KEY, job_id)
    pipe.zrem(INFLIGHT_KEY, job_id)
    await pipe.execute()


# ---------- Pub/Sub control signals ----------

def _control_channel(job_id: str) -> str:
    return f"job:{job_id}:control"


async def publish_control(job_id: str, signal: str) -> None:
    r = await get_redis()
    await r.publish(_control_channel(job_id), signal)


async def subscribe_control(job_id: str):
    """Returns an async pubsub subscription for a job's control channel."""
    r = await get_redis()
    pubsub = r.pubsub()
    await pubsub.subscribe(_control_channel(job_id))
    return pubsub


# ---------- Backpressure queries ----------

async def ready_queue_depth() -> int:
    r = await get_redis()
    return await r.zcard(READY_KEY)


# ---------- Aging ----------

async def get_ready_jobs_with_scores() -> list[tuple[str, float]]:
    r = await get_redis()
    results = await r.zrangebyscore(READY_KEY, "-inf", "+inf", withscores=True)
    return results or []


async def update_ready_score(job_id: str, new_score: float) -> None:
    r = await get_redis()
    await r.zadd(READY_KEY, {job_id: new_score}, xx=True)


# ---------- Flush (for tests) ----------

async def flush_all_queues() -> None:
    r = await get_redis()
    pipe = r.pipeline()
    pipe.delete(READY_KEY)
    pipe.delete(DELAYED_KEY)
    pipe.delete(INFLIGHT_KEY)
    await pipe.execute()
