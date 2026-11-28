"""FastAPI drill page: byte-range locks on a shared NFS-style job index.

Scenario (printing-shop imposition stations):
  * stations acquire / release / reclaim byte-range locks on one sample file;
  * a trial write is allowed only when a *valid* lock held by that station
    fully covers the requested byte range; each trial write is <= 4 KiB;
  * accepted trial writes wait up to 30 ms in an in-memory batch while no
    database lock is held, so stations keep acquiring/releasing locks;
  * within a batch, head-to-tail non-overlapping writes under the same lock
    are coalesced into one physical file write; overlapping writes stay
    separate and are emitted in acceptance order;
  * before flush, every request is re-checked against the exact lock row it
    was accepted under: if that lock was released (even when the station
    re-locked the same range), the old request is refused with 409;
  * a physical write failure fails every request sharing that coalesced
    write and leaves no success audit row for any of them;
  * after a service restart, previously held locks enter a grace period and
    can only be reclaimed by their original station; fresh applications are
    refused while the period is active;
  * a second restart inside the grace period preserves reclaimable locks and
    does not bring released ones back;
  * when every old lock is reclaimed or released, the period ends early;
  * when the deadline passes, un-reclaimed ranges are reallocatable and late
    reclaims are refused.
"""
from __future__ import annotations

import os
import time
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from . import database as db
from . import batcher as batch_mod
from .batcher import BatchWriter, TrialItem, build_payload, plan_groups

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

GRACE_PERIOD_SECONDS = float(os.environ.get("GRACE_PERIOD_SECONDS", "60"))
DATA_DIR = os.environ.get("DATA_DIR", "/data")
SAMPLE_FILE = os.environ.get("SAMPLE_FILE", os.path.join(DATA_DIR, "sample.bin"))
SAMPLE_FILE_SIZE = int(os.environ.get("SAMPLE_FILE_SIZE", "1048576"))  # 1 MiB
MAX_LOCK_LENGTH = int(os.environ.get("MAX_LOCK_LENGTH", str(SAMPLE_FILE_SIZE)))

# Trial writes larger than this are refused (requirement: <= 4 KiB each).
MAX_TRIAL_WRITE_LENGTH = int(
    os.environ.get("MAX_TRIAL_WRITE_LENGTH", str(batch_mod.MAX_TRIAL_WRITE_LENGTH))
)
# How long the batcher waits to gather a batch before flushing (<= 30 ms).
BATCH_WAIT_SECONDS = float(
    os.environ.get("WRITE_BATCH_WAIT_MS", str(int(batch_mod.BATCH_WAIT_SECONDS * 1000)))
) / 1000.0
# A request should never wait materially longer than the batching window.
FLUSH_TIMEOUT_SECONDS = float(os.environ.get("WRITE_FLUSH_TIMEOUT_SECONDS", "5"))

STATIC_DIR = os.path.join(os.path.dirname(__file__), "static")


# ---------------------------------------------------------------------------
# Request / response models
# ---------------------------------------------------------------------------

class LockRequest(BaseModel):
    station_id: str = Field(min_length=1, max_length=64)
    start: int = Field(ge=0)
    length: int = Field(ge=1)


class ReclaimRequest(BaseModel):
    station_id: str = Field(min_length=1, max_length=64)


class WriteRequest(BaseModel):
    station_id: str = Field(min_length=1, max_length=64)
    start: int = Field(ge=0)
    length: int = Field(ge=1)
    pattern: str | None = Field(default=None, max_length=32)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _row_to_lock(row) -> dict:
    return {
        "id": row["id"],
        "station_id": row["station_id"],
        "start": row["start"],
        "length": row["length"],
        "end": row["start"] + row["length"],
        "status": row["status"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


def _validate_range(start: int, length: int) -> None:
    if start + length > SAMPLE_FILE_SIZE:
        raise HTTPException(
            status_code=422,
            detail=(
                f"range [{start}, {start + length}) exceeds sample file "
                f"size {SAMPLE_FILE_SIZE}"
            ),
        )
    if length > MAX_LOCK_LENGTH:
        raise HTTPException(
            status_code=422,
            detail=f"lock length {length} exceeds maximum {MAX_LOCK_LENGTH}",
        )


def _overlapping_active_lock(conn, start: int, length: int, exclude_id: int | None = None):
    """Return an active (held/reclaimable) lock overlapping [start, start+length)."""
    end = start + length
    sql = (
        "SELECT * FROM locks WHERE status IN ('held', 'reclaimable') "
        "AND start < ? AND (start + length) > ? "
        "ORDER BY id"
    )
    params: list = [end, start]
    if exclude_id is not None:
        sql = sql.replace("ORDER BY id", "AND id != ? ORDER BY id")
        params.append(exclude_id)
    return conn.execute(sql, params).fetchone()


def _state_payload(conn) -> dict:
    now = time.time()
    db.sweep_expired(conn, now)
    deadline = db.grace_deadline(conn)
    active = db.grace_active(conn, now)
    locks = [
        _row_to_lock(r)
        for r in conn.execute("SELECT * FROM locks ORDER BY id").fetchall()
    ]
    attempts = [
        dict(r)
        for r in conn.execute(
            "SELECT * FROM write_attempts ORDER BY id DESC LIMIT 20"
        ).fetchall()
    ]
    counters = db.read_counters(conn)
    requests_total = counters["trial_requests"]
    file_writes_total = counters["file_writes"]
    return {
        "now": now,
        "grace": {
            "active": active,
            "deadline": deadline,
            "remaining_seconds": max(0.0, deadline - now) if deadline and active else 0,
            "grace_period_seconds": GRACE_PERIOD_SECONDS,
            "reclaimable": db.reclaimable_count(conn),
        },
        "sample_file": {"path": SAMPLE_FILE, "size": SAMPLE_FILE_SIZE},
        "batching": {
            "enabled": True,
            "wait_ms": int(BATCH_WAIT_SECONDS * 1000),
            "max_trial_write_length": MAX_TRIAL_WRITE_LENGTH,
            "queued": writer.queue_depth,
            "last_batch_id": writer.last_batch_id,
            "counters": {
                **counters,
                "saved_file_writes": max(0, requests_total - file_writes_total),
            },
        },
        "locks": locks,
        "recent_write_attempts": attempts,
    }


def _ensure_sample_file() -> None:
    Path(DATA_DIR).mkdir(parents=True, exist_ok=True)
    p = Path(SAMPLE_FILE)
    if not p.exists():
        with open(p, "wb") as fh:
            fh.truncate(SAMPLE_FILE_SIZE)


# ---------------------------------------------------------------------------
# Application
# ---------------------------------------------------------------------------

app = FastAPI(title="Imposition Range-Lock Drill", version="1.1.0")
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


def _record_attempt(
    conn,
    *,
    lock_id: int | None,
    station_id: str,
    start: int,
    length: int,
    success: bool,
    reason: str,
    now: float,
    batch_id: str | None = None,
) -> None:
    conn.execute(
        "INSERT INTO write_attempts(lock_id, station_id, start, length, success, "
        "reason, batch_id, created_at) VALUES(?, ?, ?, ?, ?, ?, ?, ?)",
        (lock_id, station_id, start, length, 1 if success else 0, reason, batch_id, now),
    )


def _persist_refusal(
    *,
    station_id: str,
    start: int,
    length: int,
    reason: str,
) -> None:
    """Audit + count a refused trial write in its own committed transaction.

    Raising HTTPException inside a transaction would roll the audit row back,
    so refusals must be persisted independently before the exception leaves.
    """
    now = time.time()
    with db.transaction() as conn:
        _record_attempt(
            conn,
            lock_id=None,
            station_id=station_id,
            start=start,
            length=length,
            success=False,
            reason=reason,
            now=now,
        )
        db.bump_counter(conn, "trial_requests")


def _flush_batch(items: list[TrialItem], batch_id: str) -> None:
    """Re-validate locks, coalesce contiguous writes, persist audit rows.

    Runs on the batcher thread.  No lock is held while items wait; here we
    take the serialized write transaction only for the short validation +
    audit work, and open the sample file for the physical writes.
    """
    now = time.time()
    # Phase 1: re-validate every request against the *same* lock row that
    # covered it at acceptance time.  If that lock was released (even if the
    # station meanwhile acquired a new lock over the same range), the old
    # request is refused.
    valid: list[TrialItem] = []
    with db.transaction() as conn:
        db.sweep_expired(conn, now)
        for it in items:
            row = conn.execute(
                "SELECT * FROM locks WHERE id = ?", (it.lock_id,)
            ).fetchone()
            if (
                row is None
                or row["status"] != "held"
                or row["station_id"] != it.station_id
                or row["start"] > it.start
                or row["start"] + row["length"] < it.start + it.length
            ):
                reason = (
                    f"lock #{it.lock_id} was released before the batch flush; "
                    "the trial write is refused even if the station re-locked "
                    "the same range"
                )
                _record_attempt(
                    conn,
                    lock_id=None,
                    station_id=it.station_id,
                    start=it.start,
                    length=it.length,
                    success=False,
                    reason=reason,
                    now=now,
                    batch_id=batch_id,
                )
                db.bump_counter(conn, "stale_refusals")
                it.outcome = {"status": 409, "body": {"success": False, "detail": reason}}
                continue
            valid.append(it)

        groups = plan_groups(valid)

        # Phase 2: physical writes.  A failure fails every member request of
        # that group and leaves no success record for them.
        results: dict[int, tuple[bool, str]] = {}
        coalesced_members = 0
        failed_groups = 0
        try:
            with open(SAMPLE_FILE, "r+b") as fh:
                for g in groups:
                    try:
                        batch_mod.emit_group(fh, g, batch_id)
                    except OSError as exc:
                        failed_groups += 1
                        for m in g.members:
                            results[m.seq] = (
                                False,
                                f"coalesced file write failed: {exc}; "
                                f"all {len(g.members)} request(s) in this "
                                "write were rolled back",
                            )
                        continue
                    merged = len(g.members) > 1
                    if merged:
                        coalesced_members += len(g.members)
                    for m in g.members:
                        results[m.seq] = (
                            True,
                            (
                                f"merged into 1 file write of {g.length} B over "
                                f"[{g.start}, {g.end}) under lock #{g.lock_id} "
                                f"with {len(g.members) - 1} neighbour write(s)"
                                if merged
                                else f"written under lock #{g.lock_id}"
                            ),
                        )
        except OSError as exc:
            # The file itself could not be opened: every valid request fails.
            failed_groups += len(groups)
            for g in groups:
                for m in g.members:
                    results[m.seq] = (
                        False,
                        f"sample file unavailable ({exc}); no write performed",
                    )

        # Phase 3: one audit row per request + durable counters, in one txn.
        for it in valid:
            ok, reason = results[it.seq]
            _record_attempt(
                conn,
                lock_id=it.lock_id if ok else None,
                station_id=it.station_id,
                start=it.start,
                length=it.length,
                success=ok,
                reason=reason,
                now=now,
                batch_id=batch_id,
            )
            if not ok:
                db.bump_counter(conn, "write_failures")
        physical_writes = len(groups) - failed_groups
        if physical_writes:
            db.bump_counter(conn, "file_writes", physical_writes)
        if coalesced_members:
            db.bump_counter(conn, "coalesced_requests", coalesced_members)

    for it in items:
        if it.outcome is None:
            ok, reason = results[it.seq]
            it.outcome = {
                "status": 200 if ok else 500,
                "body": {
                    "success": ok,
                    "lock_id": it.lock_id,
                    "station_id": it.station_id,
                    "start": it.start,
                    "length": it.length,
                    "bytes_written": it.length if ok else 0,
                    "batch_id": batch_id,
                    "reason": reason,
                },
            }
        it.event.set()


writer = BatchWriter(_flush_batch, wait_seconds=BATCH_WAIT_SECONDS)


@app.on_event("startup")
def on_startup() -> None:
    """(Re)start handling: enter a fresh grace period over old held locks."""
    db.init_db()
    _ensure_sample_file()
    now = time.time()
    with db.transaction() as conn:
        # Held locks from the previous process life become reclaimable.
        # Reclaimable locks survive a second restart; released/expired stay
        # terminal and never come back.
        conn.execute(
            "UPDATE locks SET status = 'reclaimable', updated_at = ? "
            "WHERE status = 'held'",
            (now,),
        )
        waiting = db.reclaimable_count(conn)
        if waiting > 0:
            db.set_meta(
                conn, "grace_deadline", str(now + GRACE_PERIOD_SECONDS)
            )
        else:
            # Nothing to wait for: applications stay open.
            conn.execute("DELETE FROM meta WHERE key = 'grace_deadline'")
    writer.start()


@app.on_event("shutdown")
def on_shutdown() -> None:
    writer.close()


@app.get("/")
def index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))


@app.get("/api/state")
def get_state():
    with db.get_conn() as conn:
        return _state_payload(conn)


@app.post("/api/locks", status_code=201)
def acquire_lock(req: LockRequest):
    _validate_range(req.start, req.length)
    now = time.time()
    with db.transaction() as conn:
        db.sweep_expired(conn, now)
        if db.grace_active(conn, now):
            deadline = db.grace_deadline(conn)
            raise HTTPException(
                status_code=409,
                detail=(
                    "grace period active after restart: existing stations must "
                    f"reclaim their locks first ({max(0.0, deadline - now):.1f}s "
                    "remaining); new lock applications are refused"
                ),
            )
        clash = _overlapping_active_lock(conn, req.start, req.length)
        if clash is not None:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"overlaps active lock #{clash['id']} "
                    f"[{clash['start']}, {clash['start'] + clash['length']}) "
                    f"held/reclaimable by station '{clash['station_id']}'"
                ),
            )
        cur = conn.execute(
            "INSERT INTO locks(station_id, start, length, status, created_at, updated_at) "
            "VALUES(?, ?, ?, 'held', ?, ?)",
            (req.station_id, req.start, req.length, now, now),
        )
        row = conn.execute("SELECT * FROM locks WHERE id = ?", (cur.lastrowid,)).fetchone()
        return _row_to_lock(row)


@app.post("/api/locks/{lock_id}/reclaim")
def reclaim_lock(lock_id: int, req: ReclaimRequest):
    now = time.time()
    with db.transaction() as conn:
        db.sweep_expired(conn, now)
        row = conn.execute("SELECT * FROM locks WHERE id = ?", (lock_id,)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail=f"lock #{lock_id} not found")
        if row["status"] == "held":
            if row["station_id"] == req.station_id:
                raise HTTPException(
                    status_code=409, detail=f"lock #{lock_id} is already held by you"
                )
            raise HTTPException(
                status_code=409, detail=f"lock #{lock_id} is currently held"
            )
        if row["status"] == "released":
            raise HTTPException(
                status_code=409,
                detail=f"lock #{lock_id} was released and cannot be reclaimed",
            )
        if row["status"] == "expired":
            raise HTTPException(
                status_code=410,
                detail=(
                    f"grace period ended before reclaim: lock #{lock_id} expired "
                    "and its range may have been reallocated; late reclaim refused"
                ),
            )
        # status == reclaimable
        if not db.grace_active(conn, now):
            # Defensive: sweep should normally have marked it expired already.
            raise HTTPException(
                status_code=410,
                detail=f"grace period not active; lock #{lock_id} cannot be reclaimed",
            )
        if row["station_id"] != req.station_id:
            raise HTTPException(
                status_code=403,
                detail=(
                    f"lock #{lock_id} belongs to station '{row['station_id']}'; "
                    f"station '{req.station_id}' may not reclaim it"
                ),
            )
        conn.execute(
            "UPDATE locks SET status = 'held', updated_at = ? WHERE id = ?",
            (now, lock_id),
        )
        # Early reopening: no more waiting locks -> grace period ends now.
        if db.reclaimable_count(conn) == 0:
            conn.execute("DELETE FROM meta WHERE key = 'grace_deadline'")
        new_row = conn.execute("SELECT * FROM locks WHERE id = ?", (lock_id,)).fetchone()
        return _row_to_lock(new_row)


@app.post("/api/locks/{lock_id}/release")
def release_lock(lock_id: int, req: ReclaimRequest):
    now = time.time()
    with db.transaction() as conn:
        db.sweep_expired(conn, now)
        row = conn.execute("SELECT * FROM locks WHERE id = ?", (lock_id,)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail=f"lock #{lock_id} not found")
        if row["station_id"] != req.station_id:
            raise HTTPException(
                status_code=403,
                detail=(
                    f"lock #{lock_id} belongs to station '{row['station_id']}'; "
                    f"station '{req.station_id}' may not release it"
                ),
            )
        if row["status"] == "released":
            raise HTTPException(
                status_code=409, detail=f"lock #{lock_id} is already released"
            )
        if row["status"] == "expired":
            raise HTTPException(
                status_code=410, detail=f"lock #{lock_id} already expired"
            )
        was_reclaimable = row["status"] == "reclaimable"
        conn.execute(
            "UPDATE locks SET status = 'released', updated_at = ? WHERE id = ?",
            (now, lock_id),
        )
        # Releasing the last waiting old lock also ends the grace period early.
        if was_reclaimable and db.reclaimable_count(conn) == 0:
            conn.execute("DELETE FROM meta WHERE key = 'grace_deadline'")
        new_row = conn.execute("SELECT * FROM locks WHERE id = ?", (lock_id,)).fetchone()
        return _row_to_lock(new_row)


@app.post("/api/write")
def trial_write(req: WriteRequest):
    """Accept a trial write into a short coalescing batch.

    Validation at acceptance time mirrors the flush-time check: the station
    must hold a valid lock fully covering the range.  The request then waits
    at most ``WRITE_BATCH_WAIT_MS`` (30 ms) for neighbouring writes to join;
    contiguous same-lock non-overlapping writes become one physical file
    write.  Each request still gets its own per-request response and audit
    row.
    """
    _validate_range(req.start, req.length)
    if req.length > MAX_TRIAL_WRITE_LENGTH:
        raise HTTPException(
            status_code=422,
            detail=(
                f"trial write length {req.length} exceeds the "
                f"{MAX_TRIAL_WRITE_LENGTH}-byte (4 KiB) batching limit"
            ),
        )
    now = time.time()
    with db.transaction() as conn:
        db.sweep_expired(conn, now)
        row = conn.execute(
            "SELECT * FROM locks WHERE status = 'held' AND station_id = ? "
            "AND start <= ? AND (start + length) >= ? ORDER BY id LIMIT 1",
            (req.station_id, req.start, req.start + req.length),
        ).fetchone()
        if row is None:
            reason = (
                f"station '{req.station_id}' holds no valid lock covering "
                f"[{req.start}, {req.start + req.length}); write refused"
            )
        else:
            payload = build_payload(req.length, req.pattern, req.station_id)
            item = writer.submit(
                {
                    "station_id": req.station_id,
                    "start": req.start,
                    "length": req.length,
                    "pattern": req.pattern,
                    "lock_id": row["id"],
                    "payload": payload,
                }
            )
            db.bump_counter(conn, "trial_requests")
            lock_id = row["id"]
    if row is None:
        # Separate committed transaction: the HTTPException below must not
        # roll the audit row and its counter back.
        _persist_refusal(
            station_id=req.station_id,
            start=req.start,
            length=req.length,
            reason=reason,
        )
        raise HTTPException(status_code=403, detail=reason)

    # Wait for the batcher (<= one batching window away).  Locks remain
    # releasable while we wait: nothing is held here.
    if not item.event.wait(timeout=FLUSH_TIMEOUT_SECONDS):
        raise HTTPException(
            status_code=504,
            detail="batch flush timed out; the request may still be flushed",
        )
    outcome = item.outcome or {
        "status": 500,
        "body": {"success": False, "detail": "batch flush produced no result"},
    }
    if outcome["status"] != 200:
        raise HTTPException(
            status_code=outcome["status"], detail=outcome["body"].get("detail", "flush failed")
        )
    body = dict(outcome["body"])
    body.setdefault("lock_id", lock_id)
    return JSONResponse(status_code=200, content=body)
