"""
Shared test fixtures.
Uses test-scoped Redis DB (db 15) and temp SQLite for isolation.
Reduces lease TTL to 3s for fast recovery tests.
"""
from __future__ import annotations
import pytest
import redis.asyncio as aioredis

from app.config import get_settings
from app.database import init_db, set_db_path
from app import queue


@pytest.fixture(autouse=True)
async def setup_test_env(tmp_path):
    """Set up isolated test DB and Redis for each test."""
    db_path = str(tmp_path / "test_jobs.db")
    set_db_path(db_path)

    # Override settings for tests
    settings = get_settings()
    settings.lease_ttl_seconds = 3
    settings.lease_renew_interval = 1
    settings.recovery_sweep_interval = 2
    settings.checkpoint_interval = 2
    settings.default_simulation_steps = 20
    settings.simulation_step_min_delay = 0.01
    settings.simulation_step_max_delay = 0.02
    settings.aging_interval = 5
    settings.aging_threshold_seconds = 3
    settings.delayed_poll_interval = 0.5
    settings.retry_base_delay = 0.5
    settings.retry_max_delay = 2.0

    await init_db()

    # Use Redis DB 15 for tests and flush it
    r = aioredis.from_url("redis://localhost:6379/15", decode_responses=True)
    await r.flushdb()
    queue.set_redis(r)

    yield

    await r.flushdb()
    await r.aclose()
    queue.set_redis(None)
    set_db_path(None)

    # Reset cached settings
    get_settings.cache_clear()
