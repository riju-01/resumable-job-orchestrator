from pydantic_settings import BaseSettings
from functools import lru_cache


class Settings(BaseSettings):
    # Redis
    redis_url: str = "redis://localhost:6379/0"

    # SQLite
    database_path: str = "jobs.db"

    # Worker pool
    num_workers: int = 4
    max_concurrent_jobs: int = 10
    max_queue_depth: int = 100

    # Lease / heartbeat
    lease_ttl_seconds: int = 30
    lease_renew_interval: int = 10
    recovery_sweep_interval: int = 15
    heartbeat_staleness_factor: float = 2.0

    # Scheduler
    delayed_poll_interval: float = 1.0
    aging_interval: float = 30.0
    aging_threshold_seconds: float = 60.0

    # Retry
    retry_base_delay: float = 2.0
    retry_max_delay: float = 60.0

    # Checkpoint
    checkpoint_interval: int = 5

    # Simulation
    default_simulation_steps: int = 100
    simulation_step_min_delay: float = 0.1
    simulation_step_max_delay: float = 0.5

    # Google Gemini
    gemini_api_key: str = ""
    gemini_model: str = "gemini-2.0-flash"

    model_config = {"env_file": ".env", "env_file_encoding": "utf-8"}


@lru_cache
def get_settings() -> Settings:
    return Settings()
