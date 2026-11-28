"""Trial-write batching and contiguous-write coalescing.

Imposition stations update neighbouring small byte spans of the shared job
index all the time.  Writing the sample file once per trial write is wasteful,
so accepted trial writes are *coalesced*:

  * each trial write is at most ``MAX_TRIAL_WRITE_LENGTH`` bytes (4 KiB) and
    is accepted only while a valid held lock of the same station covers it;
  * the writer thread waits up to ``WRITE_BATCH_WAIT_MS`` (30 ms) to collect a
    batch — during that wait no database lock is held, so stations keep
    acquiring/releasing range locks normally;
  * inside one batch, trial writes protected by the *same* lock that are
    head-to-tail adjacent (and never overlap) are merged into a single
    physical file write;
  * overlapping trial writes are never merged and hit the file one after
    another in acceptance order;
  * every trial write still gets its own result and its own audit row.

The module only owns timing/queueing, the pure grouping algorithm and the
physical file writes.  Lock re-validation and audit persistence stay in
``app.main`` via the flush callback.
"""
from __future__ import annotations

import itertools
import os
import queue
import threading
import time
from dataclasses import dataclass, field
from typing import Callable

# ---------------------------------------------------------------------------
# Configuration (read once at import time; tests point the module at temp dirs)
# ---------------------------------------------------------------------------

BATCH_WAIT_SECONDS = float(os.environ.get("WRITE_BATCH_WAIT_MS", "30")) / 1000.0
MAX_TRIAL_WRITE_LENGTH = int(os.environ.get("MAX_TRIAL_WRITE_LENGTH", "4096"))

# Optional independent audit trail of *physical* file writes, one JSON line
# per fh.write() call.  Used by the local drill to cross-check write counts
# without trusting the service's own counters.
AUDIT_LOG_PATH = os.environ.get("WRITE_AUDIT_LOG") or None

# Test injection: comma-separated "start:end" ranges.  A merged physical write
# intersecting any of them fails with OSError, simulating disk/NFS failure.
_FAIL_SPEC = os.environ.get("FAIL_WRITE_RANGES", "")
FAIL_WRITE_RANGES: list[tuple[int, int]] = []
for _part in _FAIL_SPEC.split(","):
    _part = _part.strip()
    if _part:
        _s, _e = _part.split(":")
        FAIL_WRITE_RANGES.append((int(_s), int(_e)))


def build_payload(length: int, pattern: str | None, station_id: str) -> bytes:
    """Deterministic filler bytes for a trial write."""
    filler = (pattern or station_id).encode("utf-8", errors="replace")[:32] or b"X"
    return (filler * ((length // len(filler)) + 1))[:length]


@dataclass
class TrialItem:
    """One accepted trial write waiting for its batch flush."""

    seq: int
    station_id: str
    start: int
    length: int
    pattern: str | None
    lock_id: int
    payload: bytes
    enqueued_at: float
    event: threading.Event = field(default_factory=threading.Event)
    outcome: dict | None = None

    @property
    def end(self) -> int:
        return self.start + self.length


@dataclass
class WriteGroup:
    """A contiguous span that will be emitted as one physical file write."""

    lock_id: int
    start: int
    end: int
    members: list[TrialItem]

    @property
    def length(self) -> int:
        return self.end - self.start


def group_for_lock(items: list[TrialItem]) -> list[WriteGroup]:
    """Group one lock's trial writes (acceptance order) into physical writes.

    Two writes are mergeable when they are head-to-tail adjacent
    (``a.end == b.start`` or ``b.end == a.start``) and non-overlapping.
    Mergeability is transitive, so groups are the connected components of the
    adjacency graph: a chain [32,48),[48,64),[64,80) arriving in any order
    still becomes one group spanning [32,80).  Overlapping writes never get
    an edge and therefore always stay in separate groups, emitted in
    acceptance order.
    """
    n = len(items)
    parent = list(range(n))

    def find(x: int) -> int:
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union(a: int, b: int) -> None:
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[rb] = ra

    for i in range(n):
        a = items[i]
        for j in range(i + 1, n):
            b = items[j]
            adjacent = (a.end == b.start) or (b.end == a.start)
            disjoint = (a.end <= b.start) or (b.end <= a.start)
            if adjacent and disjoint:
                union(i, j)

    components: dict[int, list[int]] = {}
    for i in range(n):
        components.setdefault(find(i), []).append(i)

    groups: list[WriteGroup] = []
    # Order groups by the earliest acceptance sequence inside each, so
    # overlapping writes are emitted in acceptance order.
    for indices in sorted(components.values(), key=lambda idx: min(items[i].seq for i in idx)):
        members = [items[i] for i in indices]
        groups.append(
            WriteGroup(
                lock_id=items[0].lock_id,
                start=min(m.start for m in members),
                end=max(m.end for m in members),
                members=members,
            )
        )
    return groups


def plan_groups(items: list[TrialItem]) -> list[WriteGroup]:
    """Partition a whole batch into per-lock ordered physical-write groups."""
    by_lock: dict[int, list[TrialItem]] = {}
    for it in sorted(items, key=lambda x: x.seq):
        by_lock.setdefault(it.lock_id, []).append(it)
    groups: list[WriteGroup] = []
    for lock_id in sorted(by_lock):
        groups.extend(group_for_lock(by_lock[lock_id]))
    return groups


def _intersects_injected_failure(start: int, end: int) -> bool:
    return any(start < fail_end and fail_start < end for fail_start, fail_end in FAIL_WRITE_RANGES)


def emit_group(fh, group: WriteGroup, batch_id: str) -> int:
    """Perform the single physical write for one coalesced group.

    Raises OSError on failure (including injected failures); the caller is
    responsible for failing every member request without a success record.
    """
    if _intersects_injected_failure(group.start, group.end):
        raise OSError(
            f"injected write failure on [{group.start}, {group.end}) "
            f"(FAIL_WRITE_RANGES={_FAIL_SPEC!r})"
        )
    buf = bytearray(group.length)
    for it in group.members:
        off = it.start - group.start
        buf[off : off + it.length] = it.payload
    fh.seek(group.start)
    n = fh.write(buf)
    if AUDIT_LOG_PATH:
        _append_audit(batch_id, group, len(buf))
    return n or 0


def _append_audit(batch_id: str, group: WriteGroup, bytes_written: int) -> None:
    import json

    line = json.dumps(
        {
            "ts": time.time(),
            "batch_id": batch_id,
            "lock_id": group.lock_id,
            "start": group.start,
            "end": group.end,
            "bytes": bytes_written,
            "members": [it.seq for it in group.members],
            "file_writes": 1,
        }
    )
    with open(AUDIT_LOG_PATH, "a", encoding="utf-8") as af:
        af.write(line + "\n")


# A flush callback receives the batch items and the assigned batch id and
# must set ``outcome`` + ``event`` on every item.
FlushCallback = Callable[[list[TrialItem], str], None]


class BatchWriter:
    """Background thread that collects trial writes into short batches."""

    def __init__(self, flush_cb: FlushCallback, wait_seconds: float = BATCH_WAIT_SECONDS):
        self._flush_cb = flush_cb
        self._wait = max(0.0, wait_seconds)
        self._queue: queue.Queue[TrialItem | object] = queue.Queue()
        self._stop = object()
        self._counter = itertools.count(1)
        self._thread: threading.Thread | None = None
        self._depth = 0
        self._depth_lock = threading.Lock()
        self.last_batch_id: str | None = None

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(
            target=self._run, name="trial-write-batcher", daemon=True
        )
        self._thread.start()

    def submit(self, item_kwargs: dict) -> TrialItem:
        item = TrialItem(seq=next(self._counter), enqueued_at=time.time(), **item_kwargs)
        with self._depth_lock:
            self._depth += 1
        self._queue.put(item)
        return item

    @property
    def queue_depth(self) -> int:
        with self._depth_lock:
            return self._depth

    def close(self, timeout: float = 5.0) -> None:
        """Stop after flushing everything already queued."""
        if self._thread is None:
            return
        thread = self._thread
        self._queue.put(self._stop)
        thread.join(timeout)
        if self._thread is thread:
            self._thread = None

    # -- internals -----------------------------------------------------------

    def _run(self) -> None:
        while True:
            first = self._queue.get()
            if first is self._stop:
                return
            batch = [first]
            deadline = first.enqueued_at + self._wait
            while True:
                remaining = deadline - time.time()
                if remaining <= 0:
                    break
                try:
                    nxt = self._queue.get(timeout=remaining)
                except queue.Empty:
                    break
                if nxt is self._stop:
                    self._flush_safely(batch)
                    return
                batch.append(nxt)  # type: ignore[arg-type]
            self._flush_safely(batch)

    def _flush_safely(self, batch: list[TrialItem]) -> None:
        batch_id = f"batch-{batch[0].seq}"
        self.last_batch_id = batch_id
        try:
            self._flush_cb(batch, batch_id)
        except Exception as exc:  # pragma: no cover - defensive guard
            for it in batch:
                if it.outcome is None:
                    it.outcome = {
                        "status": 500,
                        "body": {
                            "success": False,
                            "detail": f"batch flush crashed: {exc!r}",
                        },
                    }
                    it.event.set()
        finally:
            with self._depth_lock:
                self._depth -= len(batch)
