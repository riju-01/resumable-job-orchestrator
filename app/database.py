import aiosqlite
from contextlib import asynccontextmanager
from app.config import get_settings

_DB_PATH: str | None = None


def set_db_path(path: str) -> None:
    global _DB_PATH
    _DB_PATH = path


def get_db_path() -> str:
    return _DB_PATH or get_settings().database_path


SCHEMA_SQL = """
PRAGMA journal_mode=WAL;
PRAGMA busy_timeout=5000;
PRAGMA foreign_keys=ON;

CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    type TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING',
    desired_state TEXT NOT NULL DEFAULT 'RUN',
    priority INTEGER NOT NULL DEFAULT 5,
    payload JSON,
    result JSON,
    checkpoint JSON,
    progress REAL DEFAULT 0.0,
    attempt INTEGER DEFAULT 0,
    max_retries INTEGER DEFAULT 3,
    error TEXT,
    parent_job_id TEXT,
    lease_owner TEXT,
    lease_expires_at TIMESTAMP,
    version INTEGER DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    started_at TIMESTAMP,
    completed_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS job_deps (
    job_id TEXT NOT NULL,
    depends_on TEXT NOT NULL,
    PRIMARY KEY (job_id, depends_on),
    FOREIGN KEY (job_id) REFERENCES jobs(id),
    FOREIGN KEY (depends_on) REFERENCES jobs(id)
);

CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs(status);
CREATE INDEX IF NOT EXISTS idx_jobs_parent ON jobs(parent_job_id);
CREATE INDEX IF NOT EXISTS idx_job_deps_depends ON job_deps(depends_on);
"""


async def init_db() -> None:
    async with aiosqlite.connect(get_db_path()) as db:
        await db.executescript(SCHEMA_SQL)
        await db.commit()


@asynccontextmanager
async def get_db():
    db = await aiosqlite.connect(get_db_path())
    db.row_factory = aiosqlite.Row
    try:
        await db.execute("PRAGMA journal_mode=WAL")
        await db.execute("PRAGMA busy_timeout=5000")
        await db.execute("PRAGMA foreign_keys=ON")
        yield db
    finally:
        await db.close()
