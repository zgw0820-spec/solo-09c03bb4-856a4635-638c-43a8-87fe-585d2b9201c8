"""SQLite persistence for range-lock state.

All state survives service restarts because it lives in a single SQLite
database file (mounted on a Docker volume in compose).  Access is
serialized with a process-wide write lock; SQLite itself is opened in
WAL journal mode with a busy timeout so short readers never block.
"""
from __future__ import annotations

import os
import sqlite3
import threading
import time
from contextlib import contextmanager
from typing import Iterator

DB_PATH = os.environ.get("LOCK_DB_PATH", "/data/locks.db")

# Process-wide mutex: SQLite serializes writers anyway, but holding the
# lock around the read-check + write transactions makes overlap decisions
# atomic even under concurrent FastAPI requests.
_write_lock = threading.RLock()


def _connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=10, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("PRAGMA busy_timeout=10000")
    return conn


@contextmanager
def get_conn() -> Iterator[sqlite3.Connection]:
    """Read connection: each request gets its own connection."""
    conn = _connect()
    try:
        yield conn
    finally:
        conn.close()


@contextmanager
def transaction() -> Iterator[sqlite3.Connection]:
    """Serialized immediate-write transaction (BEGIN IMMEDIATE)."""
    with _write_lock:
        conn = _connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()


SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS locks (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    station_id TEXT NOT NULL,
    start      INTEGER NOT NULL CHECK (start >= 0),
    length     INTEGER NOT NULL CHECK (length > 0),
    status     TEXT NOT NULL CHECK (status IN ('held', 'reclaimable', 'expired', 'released')),
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_locks_status ON locks(status);

CREATE TABLE IF NOT EXISTS write_attempts (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    lock_id    INTEGER REFERENCES locks(id),
    station_id TEXT NOT NULL,
    start      INTEGER NOT NULL,
    length     INTEGER NOT NULL,
    success    INTEGER NOT NULL,
    reason     TEXT,
    batch_id   TEXT,
    created_at REAL NOT NULL
);
"""

# Lightweight migrations for databases created by older revisions.
MIGRATIONS = (
    (
        "batch_id",
        "ALTER TABLE write_attempts ADD COLUMN batch_id TEXT",
    ),
)


def _column_names(conn: sqlite3.Connection, table: str) -> set[str]:
    return {row["name"] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}


def init_db() -> None:
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    with get_conn() as conn:
        conn.executescript(SCHEMA)
        existing = _column_names(conn, "write_attempts")
        for column, ddl in MIGRATIONS:
            if column not in existing:
                conn.execute(ddl)


# ---------------------------------------------------------------------------
# Grace period helpers
# ---------------------------------------------------------------------------

def get_meta(conn: sqlite3.Connection, key: str) -> str | None:
    row = conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
    return row["value"] if row else None


def set_meta(conn: sqlite3.Connection, key: str, value: str) -> None:
    conn.execute(
        "INSERT INTO meta(key, value) VALUES(?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        (key, value),
    )


def grace_deadline(conn: sqlite3.Connection) -> float | None:
    raw = get_meta(conn, "grace_deadline")
    return float(raw) if raw is not None else None


def reclaimable_count(conn: sqlite3.Connection) -> int:
    row = conn.execute(
        "SELECT COUNT(*) AS n FROM locks WHERE status = 'reclaimable'"
    ).fetchone()
    return row["n"]


def grace_active(conn: sqlite3.Connection, now: float | None = None) -> bool:
    """True while a restart grace period is in force.

    The period is defined by ``grace_deadline`` and remains active only
    while there is at least one ``reclaimable`` lock waiting.  When the
    original station reclaims/releases the last waiting lock, the period
    ends early and fresh applications reopen.
    """
    deadline = grace_deadline(conn)
    if deadline is None:
        return False
    if now is None:
        now = time.time()
    if now >= deadline:
        return False
    return reclaimable_count(conn) > 0


def sweep_expired(conn: sqlite3.Connection, now: float | None = None) -> int:
    """Mark reclaimable locks expired once the grace deadline passed.

    Expired ranges become allocatable again; a late reclaim is rejected.
    Returns the number of locks swept.
    """
    if now is None:
        now = time.time()
    deadline = grace_deadline(conn)
    if deadline is None or now < deadline:
        return 0
    cur = conn.execute(
        "UPDATE locks SET status = 'expired', updated_at = ? "
        "WHERE status = 'reclaimable'",
        (now,),
    )
    return cur.rowcount


# ---------------------------------------------------------------------------
# Durable coalescing counters (stored in meta so they survive restarts)
# ---------------------------------------------------------------------------

COUNTER_KEYS = (
    "trial_requests",       # all trial writes accepted for validation
    "file_writes",          # physical fh.write() calls on the sample file
    "coalesced_requests",   # trial writes merged into a group with another one
    "write_failures",       # trial writes whose physical write failed
    "stale_refusals",       # refused at flush time because the lock had gone
)


def bump_counter(conn: sqlite3.Connection, key: str, delta: int = 1) -> None:
    conn.execute(
        "INSERT INTO meta(key, value) VALUES(?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value = CAST(value AS INTEGER) + ?",
        (key, str(delta), delta),
    )


def read_counters(conn: sqlite3.Connection) -> dict[str, int]:
    raw = {
        row["key"]: row["value"]
        for row in conn.execute(
            f"SELECT key, value FROM meta WHERE key IN "
            f"({','.join('?' * len(COUNTER_KEYS))})",
            COUNTER_KEYS,
        ).fetchall()
    }
    return {key: int(raw.get(key, 0)) for key in COUNTER_KEYS}
