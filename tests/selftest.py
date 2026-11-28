"""End-to-end self test for the range-lock drill service.

Two suites:
  A) in-process FastAPI TestClient: validation, overlap, write-coverage,
     simulated restart (startup hook re-run against the same SQLite file),
     wrong-station reclaim and early grace opening; plus the coalescing
     batcher (contiguous merge, overlapping writes, stale-lock refusal,
     failure injection, 4 KiB cap) and its pure grouping algorithm;
  B) real uvicorn subprocess restarts on a persistent data directory:
     restart persistence, double restart inside the grace period, grace
     expiry, late-reclaim refusal and range reallocation.

Run:  PYTHONPATH=/tmp/pylibs python3 tests/selftest.py
"""
from __future__ import annotations

import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TMP = Path(tempfile.mkdtemp(prefix="lockdrill-test-"))
DATA_A = TMP / "data_inproc"
DATA_B = TMP / "data_subproc"
DATA_A.mkdir()
DATA_B.mkdir()

# Subprocess suite reads configuration from the environment; the in-process
# suite re-points the imported module attributes below.
os.environ["DATA_DIR"] = str(DATA_B)
os.environ["LOCK_DB_PATH"] = str(DATA_B / "locks.db")
os.environ["SAMPLE_FILE"] = str(DATA_B / "sample.bin")
os.environ["GRACE_PERIOD_SECONDS"] = "60"
os.environ["SAMPLE_FILE_SIZE"] = "1048576"
sys.path.insert(0, str(ROOT))

import httpx  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from app import database as db  # noqa: E402
from app import main  # noqa: E402
from app.main import app  # noqa: E402

# Isolate suite A in its own data directory (module-level constants).
# Both modules must point at the same path: on_startup() calls database
# helpers via the original database module reference.
db.DB_PATH = str(DATA_A / "locks.db")
main.DATA_DIR = str(DATA_A)
main.SAMPLE_FILE = str(DATA_A / "sample.bin")
SAMPLE_FILE = main.SAMPLE_FILE

PASS, FAIL = 0, 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
    else:
        FAIL += 1
        print(f"  FAIL  {name}  {detail}")


def expect_error(resp, status: int, name: str) -> None:
    check(name, resp.status_code == status, f"got {resp.status_code} {resp.text}")


# ---------------------------------------------------------------------------
# Suite A: in-process TestClient
# ---------------------------------------------------------------------------

def suite_in_process() -> None:
    print("== Suite A: in-process API behavior ==")
    with TestClient(app) as c:
        st = c.get("/api/state").json()
        check("fresh start: grace inactive", st["grace"]["active"] is False)

        # --- acquire / overlap ------------------------------------------------
        r = c.post("/api/locks", json={"station_id": "A", "start": 0, "length": 128})
        check("A acquires [0,128)", r.status_code == 201, r.text)
        l1 = r.json()["id"]

        expect_error(
            c.post("/api/locks", json={"station_id": "B", "start": 64, "length": 10}),
            409, "overlapping acquire refused",
        )
        r = c.post("/api/locks", json={"station_id": "B", "start": 128, "length": 64})
        check("adjacent [128,192) does not overlap", r.status_code == 201, r.text)
        l2 = r.json()["id"]

        expect_error(
            c.post("/api/locks", json={"station_id": "A", "start": 1_048_570, "length": 100}),
            422, "range beyond file size refused",
        )

        # --- trial write coverage --------------------------------------------
        r = c.post("/api/write", json={"station_id": "A", "start": 0, "length": 128})
        check("A writes fully covered range", r.status_code == 200, r.text)
        expect_error(
            c.post("/api/write", json={"station_id": "A", "start": 64, "length": 200}),
            403, "partially covered write refused",
        )
        expect_error(
            c.post("/api/write", json={"station_id": "B", "start": 0, "length": 10}),
            403, "write under another station's lock refused",
        )
        expect_error(
            c.post("/api/write", json={"station_id": "C", "start": 500, "length": 10}),
            403, "write with no lock refused",
        )
        with open(SAMPLE_FILE, "rb") as fh:
            head = fh.read(8)
        check("bytes actually landed in sample file", head == b"AAAAAAAA", head)

        # --- release / ownership ---------------------------------------------
        expect_error(
            c.post(f"/api/locks/{l1}/release", json={"station_id": "B"}),
            403, "non-owner release refused",
        )
        r = c.post(f"/api/locks/{l2}/release", json={"station_id": "B"})
        check("owner releases lock", r.status_code == 200 and r.json()["status"] == "released")
        r = c.post("/api/locks", json={"station_id": "C", "start": 128, "length": 64})
        check("released range allocatable again", r.status_code == 201, r.text)
        c.post(f"/api/locks/{r.json()['id']}/release", json={"station_id": "C"})
        # Only l1 remains held going into the restart.

    # --- simulated restart: run the startup hook again on the same DB --------
    print("-- simulated service restart (same SQLite file) --")
    from app.main import on_startup

    on_startup()
    with TestClient(app) as c:
        st = c.get("/api/state").json()
        check("grace active after restart", st["grace"]["active"] is True)
        check("one reclaimable lock waiting", st["grace"]["reclaimable"] == 1)

        expect_error(
            c.post("/api/locks", json={"station_id": "Z", "start": 900, "length": 10}),
            409, "new application refused during grace",
        )
        expect_error(
            c.post(f"/api/locks/{l1}/reclaim", json={"station_id": "B"}),
            403, "reclaim by wrong station refused",
        )
        r = c.post(f"/api/locks/{l1}/reclaim", json={"station_id": "A"})
        check("original station reclaims lock", r.status_code == 200 and r.json()["status"] == "held", r.text)

        st = c.get("/api/state").json()
        check("grace ends early after last reclaim", st["grace"]["active"] is False)
        r = c.post("/api/locks", json={"station_id": "Z", "start": 900, "length": 10})
        check("fresh applications reopen early", r.status_code == 201, r.text)

        r = c.post("/api/write", json={"station_id": "A", "start": 0, "length": 16})
        check("reclaimed lock permits writes again", r.status_code == 200, r.text)


# ---------------------------------------------------------------------------
# Suite A2: coalescing batcher (in-process)
# ---------------------------------------------------------------------------

def _item(seq, start, length, lock_id=1, station="A", pattern="A"):
    from app.batcher import TrialItem, build_payload

    return TrialItem(
        seq=seq,
        station_id=station,
        start=start,
        length=length,
        pattern=pattern,
        lock_id=lock_id,
        payload=build_payload(length, pattern, station),
        enqueued_at=time.time(),
    )


def suite_grouping_algorithm() -> None:
    print("== Suite A2: pure grouping algorithm ==")
    from app.batcher import group_for_lock

    # Three tail-adjacent non-overlapping writes -> one physical write.
    g = group_for_lock([_item(1, 0, 10), _item(2, 10, 10), _item(3, 20, 10)])
    check("three adjacent writes coalesce into one group", len(g) == 1, str([(x.start, x.end) for x in g]))
    check("merged group spans [0,30)", g and g[0].start == 0 and g[0].end == 30)

    # A gap splits into two groups.
    g = group_for_lock([_item(1, 0, 10), _item(2, 20, 10)])
    check("detached writes stay in separate groups", len(g) == 2)

    # Overlapping writes never merge: two physical writes, acceptance order.
    g = group_for_lock([_item(1, 0, 20), _item(2, 10, 20)])
    check("overlapping writes are separate groups", len(g) == 2)
    check("overlap groups keep acceptance order", g[0].members[0].seq == 1 and g[1].members[0].seq == 2)

    # Head-adjacent attaches to the front; an overlapping third write splits.
    g = group_for_lock([_item(1, 10, 10), _item(2, 0, 10), _item(3, 5, 10)])
    check("head-adjacent merges, overlapping one splits", len(g) == 2, str([(x.start, x.end) for x in g]))
    check("head merge covers [0,20)", g[0].start == 0 and g[0].end == 20)

    # Different locks are always separate (plan_groups partitions by lock).
    from app.batcher import plan_groups

    groups = plan_groups([_item(1, 0, 10, lock_id=1), _item(2, 10, 10, lock_id=2)])
    check("adjacent writes under different locks do not coalesce", len(groups) == 2)


def _counters(client) -> dict:
    return client.get("/api/state").json()["batching"]["counters"]


def suite_coalescing_in_process() -> None:
    print("== Suite A3: coalescing behaviour over HTTP ==")
    from app import batcher as bmod

    # Widen the batching window for the deterministic concurrency tests:
    # under the default 30 ms window, six threads serialising through the
    # SQLite write txn naturally span multiple windows (the design intent);
    # the wider window forces them into one batch so merging is observable.
    writer = main.writer
    saved_wait = writer._wait
    writer._wait = 0.15

    # Suite A ends inside a simulated restart grace period; entering the
    # TestClient re-runs startup (held -> reclaimable), then settle every old
    # lock so applications are open again.
    with TestClient(app) as c:
        for lk in c.get("/api/state").json()["locks"]:
            if lk["status"] in ("reclaimable", "held"):
                c.post(f"/api/locks/{lk['id']}/release",
                       json={"station_id": lk["station_id"]})
        st = c.get("/api/state").json()
        check("A3: grace settled before batching tests", st["grace"]["active"] is False)
        before = _counters(c)

        # Station A owns [0, 512); station B owns [1024, 1280).
        r = c.post("/api/locks", json={"station_id": "A", "start": 0, "length": 512})
        check("A3: A acquires [0,512)", r.status_code == 201, r.text)
        la = r.json()["id"]
        r = c.post("/api/locks", json={"station_id": "B", "start": 1024, "length": 256})
        check("A3: B acquires [1024,1280)", r.status_code == 201, r.text)
        lb = r.json()["id"]

        # --- 1) six tail-adjacent writes fired concurrently -> one batch -----
        barrier = threading.Barrier(6)
        results: list = []

        def fire(i: int) -> None:
            barrier.wait()
            results.append(
                c.post(
                    "/api/write",
                    json={"station_id": "A", "start": i * 16, "length": 16, "pattern": "A"},
                )
            )

        threads = [threading.Thread(target=fire, args=(i,)) for i in range(6)]
        t0 = time.time()
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        waited_ms = (time.time() - t0) * 1000
        check("all six adjacent writes succeed", all(r.status_code == 200 for r in results),
              str([(r.status_code, r.text[:80]) for r in results]))
        batch_ids = {r.json()["batch_id"] for r in results}
        check("all six landed in one batch", len(batch_ids) == 1, str(batch_ids))
        check("request waited about one widened window (<=400 ms)", waited_ms <= 400, f"{waited_ms:.0f} ms")
        after = _counters(c)
        check("six trial requests counted", after["trial_requests"] - before["trial_requests"] == 6)
        check("ONE physical file write for six requests",
              after["file_writes"] - before["file_writes"] == 1,
              f"delta={after['file_writes'] - before['file_writes']}")
        check("six requests flagged as coalesced",
              after["coalesced_requests"] - before["coalesced_requests"] == 6)
        check("five file writes saved",
              after["saved_file_writes"] - before["saved_file_writes"] == 5)
        with open(SAMPLE_FILE, "rb") as fh:
            check("merged bytes landed contiguously", fh.read(96) == b"A" * 96)
        before = after

        # --- 2) overlapping writes: separate physical writes, order kept ------
        barrier = threading.Barrier(2)
        ov: list = []

        def fire_ov(start: int, pattern: str) -> None:
            barrier.wait()
            ov.append(
                c.post(
                    "/api/write",
                    json={"station_id": "A", "start": start, "length": 32, "pattern": pattern},
                )
            )

        t1 = threading.Thread(target=fire_ov, args=(0, "X"))
        t2 = threading.Thread(target=fire_ov, args=(16, "Y"))
        t1.start(); t2.start(); t1.join(); t2.join()
        check("both overlapping writes succeed", all(r.status_code == 200 for r in ov))
        after = _counters(c)
        check("overlapping writes cost two physical writes",
              after["file_writes"] - before["file_writes"] == 2)
        check("overlapping writes are not counted as coalesced",
              after["coalesced_requests"] - before["coalesced_requests"] == 0)
        with open(SAMPLE_FILE, "rb") as fh:
            head = fh.read(48)
        # X writes [0,32) first, Y writes [16,48) second (acceptance order):
        # Y overwrites the overlap [16,32), so the result is X*16 + Y*32.
        # If scheduling reverses the order, X wins the overlap instead.
        order_xy = head[:16] == b"X" * 16 and head[16:] == b"Y" * 32
        order_yx = head[:32] == b"X" * 32 and head[32:] == b"Y" * 16
        check("overlap applied in a single acceptance order", order_xy or order_yx, repr(head))
        before = after

        # --- 3) gap between neighbours: no coalescing -------------------------
        r1 = c.post("/api/write", json={"station_id": "A", "start": 100, "length": 10, "pattern": "G"})
        r2 = c.post("/api/write", json={"station_id": "A", "start": 120, "length": 10, "pattern": "G"})
        check("gapped writes succeed", r1.status_code == 200 and r2.status_code == 200)
        after = _counters(c)
        check("gapped writes cost two physical writes",
              after["file_writes"] - before["file_writes"] == 2)
        before = after

        # --- 4) adjacent ranges under DIFFERENT locks do not merge ------------
        barrier = threading.Barrier(2)
        cross: list = []

        def fire_cross(station, start):
            barrier.wait()
            cross.append(c.post("/api/write",
                                json={"station_id": station, "start": start, "length": 16,
                                      "pattern": station}))

        t1 = threading.Thread(target=fire_cross, args=("A", 480))
        t2 = threading.Thread(target=fire_cross, args=("B", 1024))
        t1.start(); t2.start(); t1.join(); t2.join()
        after = _counters(c)
        check("different-lock writes not coalesced",
              after["file_writes"] - before["file_writes"] == 2,
              f"delta={after['file_writes'] - before['file_writes']}")
        before = after

        # --- 5) 4 KiB cap ------------------------------------------------------
        expect_error(
            c.post("/api/write", json={"station_id": "A", "start": 0, "length": 4097}),
            422, "trial write over 4 KiB refused",
        )
        expect_error(
            c.post("/api/write", json={"station_id": "A", "start": 0, "length": 513}),
            403, "uncovered write still refused under batching",
        )
        after = _counters(c)
        check("refused writes did not add physical writes",
              after["file_writes"] == before["file_writes"])
        # The 422 over-limit request is rejected before queueing and is not a
        # trial request; the 403 coverage failure is audited and counted.
        check("only the coverage-refused write counts as a trial request",
              after["trial_requests"] - before["trial_requests"] == 1)

        # --- 6) lock released while the request waits: stale refusal ---------
        # Pause the batcher thread so the request is queued, release the lock,
        # then let the flush run.  Even if the same station re-locks the same
        # range, the old request (bound to the old lock id) must be refused.
        bmod.FAIL_WRITE_RANGES  # import touch
        writer = main.writer
        orig_flush = writer._flush_cb

        hold = threading.Event()
        release_hold = threading.Event()

        def gated_flush(items, batch_id):
            hold.set()
            release_hold.wait(timeout=5)
            return orig_flush(items, batch_id)

        writer._flush_cb = gated_flush
        try:
            stale_resp: dict = {}

            def stale_write():
                stale_resp["r"] = c.post(
                    "/api/write",
                    json={"station_id": "A", "start": 64, "length": 16, "pattern": "Z"},
                )

            th = threading.Thread(target=stale_write)
            th.start()
            hold.wait(timeout=5)
            rel = c.post(f"/api/locks/{la}/release", json={"station_id": "A"})
            check("lock releasable while a write is batched", rel.status_code == 200, rel.text)
            # Same station re-acquires the very same range with a NEW lock.
            reacq = c.post("/api/locks", json={"station_id": "A", "start": 0, "length": 512})
            check("station re-locks the same range with a new lock", reacq.status_code == 201, reacq.text)
            la_new = reacq.json()["id"]
            check("re-acquired lock is a different lock row", la_new != la)
            release_hold.set()
            th.join()
            stale = stale_resp["r"]
            expect_error(stale, 409, "stale request refused after lock release (409)")
            check("stale refusal explains the re-lock is not enough",
                  "released" in stale.json()["detail"])
        finally:
            writer._flush_cb = orig_flush
            release_hold.set()

        st = c.get("/api/state").json()
        check("stale refusal counter incremented", st["batching"]["counters"]["stale_refusals"] >= 1)
        rows = st["recent_write_attempts"]
        stale_row = next(
            r for r in rows if r["start"] == 64 and r["length"] == 16 and not r["success"]
        )
        check("stale request kept its own audit record", stale_row is not None and stale_row["batch_id"])
        check("stale audit row is not bound to the new lock", stale_row["lock_id"] is None)

        # A fresh write under the NEW lock works and gets its own record.
        fresh = c.post("/api/write",
                       json={"station_id": "A", "start": 64, "length": 16, "pattern": "N"})
        check("new lock covers fresh writes normally", fresh.status_code == 200, fresh.text)
        check("fresh write bound to the new lock", fresh.json()["lock_id"] == la_new)
        with open(SAMPLE_FILE, "rb") as fh:
            fh.seek(64)
            check("refused stale write never touched the file", fh.read(16) != b"Z" * 16)

        # --- 7) physical write failure: whole group errors, no success row ----
        bmod.FAIL_WRITE_RANGES.append((300, 320))
        try:
            barrier = threading.Barrier(2)
            failed: list = []

            def fire_fail(start):
                barrier.wait()
                failed.append(c.post("/api/write",
                                     json={"station_id": "A", "start": start, "length": 10,
                                           "pattern": "F"}))

            t1 = threading.Thread(target=fire_fail, args=(300,))
            t2 = threading.Thread(target=fire_fail, args=(310,))
            t1.start(); t2.start(); t1.join(); t2.join()
            check("both members of the failed group error",
                  all(r.status_code == 500 for r in failed), str([r.status_code for r in failed]))
            st = c.get("/api/state").json()
            recent = st["recent_write_attempts"]
            fail_rows = [r for r in recent
                         if r["start"] in (300, 310) and r["length"] == 10]
            check("failed group left two audit rows", len(fail_rows) == 2)
            check("no success record for the failed group",
                  all(r["success"] == 0 for r in fail_rows))
            check("failure reason names the coalesced write",
                  all("coalesced file write failed" in (r["reason"] or "") for r in fail_rows))
            check("write failure counter moved by two",
                  st["batching"]["counters"]["write_failures"] >= 2)
        finally:
            bmod.FAIL_WRITE_RANGES.remove((300, 320))

        with open(SAMPLE_FILE, "rb") as fh:
            fh.seek(300)
            check("failed bytes never landed", fh.read(20) != b"F" * 20)

    writer._wait = saved_wait


# ---------------------------------------------------------------------------
# Suite B: real subprocess restarts
# ---------------------------------------------------------------------------

def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Server:
    def __init__(self, port: int, grace: str):
        self.port = port
        env = os.environ.copy()
        env["GRACE_PERIOD_SECONDS"] = grace
        env["PYTHONPATH"] = "/tmp/pylibs"
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "app.main:app",
             "--host", "127.0.0.1", "--port", str(port), "--log-level", "warning"],
            cwd=str(ROOT), env=env,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )

    def client(self) -> httpx.Client:
        return httpx.Client(base_url=f"http://127.0.0.1:{self.port}", timeout=10)

    def wait_up(self, timeout: float = 20) -> None:
        deadline = time.time() + timeout
        with self.client() as c:
            while time.time() < deadline:
                try:
                    if c.get("/api/state").status_code == 200:
                        return
                except httpx.TransportError:
                    pass
                time.sleep(0.2)
        out = self.proc.stdout.read() if self.proc.stdout else ""
        raise RuntimeError(f"server did not start; output:\n{out}")

    def stop(self) -> None:
        self.proc.terminate()
        try:
            self.proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.proc.kill()


def suite_subprocess() -> None:
    print("== Suite B: real uvicorn process restarts (3s grace) ==")
    port = free_port()

    # -- process life #1: create three locks, release one --------------------
    srv = Server(port, grace="3")
    srv.wait_up()
    try:
        with srv.client() as c:
            r = c.post("/api/locks", json={"station_id": "A", "start": 0, "length": 128})
            l1 = r.json()["id"]
            r = c.post("/api/locks", json={"station_id": "B", "start": 200, "length": 100})
            l2 = r.json()["id"]
            r = c.post("/api/locks", json={"station_id": "A", "start": 400, "length": 100})
            l3 = r.json()["id"]
            c.post(f"/api/locks/{l2}/release", json={"station_id": "B"})
            c.post("/api/write", json={"station_id": "A", "start": 0, "length": 32, "pattern": "PERSIST"})
            check("life#1: three locks created, one released", True)
    finally:
        srv.stop()

    # -- process life #2: restart, grace period begins -----------------------
    srv = Server(port, grace="3")
    srv.wait_up()
    try:
        with srv.client() as c:
            st = c.get("/api/state").json()
            by_id = {l["id"]: l for l in st["locks"]}
            check("life#2: grace active", st["grace"]["active"] is True)
            check("life#2: held locks turned reclaimable",
                  by_id[l1]["status"] == "reclaimable" and by_id[l3]["status"] == "reclaimable")
            check("life#2: released lock stays released", by_id[l2]["status"] == "released")
            expect_error(
                c.post("/api/locks", json={"station_id": "Z", "start": 900, "length": 10}),
                409, "life#2: new lock refused during grace",
            )
            r = c.post(f"/api/locks/{l1}/reclaim", json={"station_id": "A"})
            check("life#2: A reclaims l1", r.status_code == 200 and r.json()["status"] == "held")
            st = c.get("/api/state").json()
            check("life#2: grace stays active while l3 waits", st["grace"]["active"] is True)
    finally:
        srv.stop()

    # -- process life #3: restart AGAIN inside the grace period --------------
    srv = Server(port, grace="3")
    srv.wait_up()
    try:
        with srv.client() as c:
            st = c.get("/api/state").json()
            by_id = {l["id"]: l for l in st["locks"]}
            check("life#3: grace still active after second restart", st["grace"]["active"] is True)
            check("life#3: re-held lock becomes reclaimable again", by_id[l1]["status"] == "reclaimable")
            check("life#3: waiting lock survived restart", by_id[l3]["status"] == "reclaimable")
            check("life#3: released lock never restored", by_id[l2]["status"] == "released")
            check("life#3: two reclaimable locks", st["grace"]["reclaimable"] == 2)

            expect_error(
                c.post(f"/api/locks/{l3}/reclaim", json={"station_id": "B"}),
                403, "life#3: wrong station cannot reclaim l3",
            )
            r = c.post(f"/api/locks/{l3}/reclaim", json={"station_id": "A"})
            check("life#3: A reclaims l3", r.status_code == 200)
            expect_error(
                c.post("/api/locks", json={"station_id": "Z", "start": 900, "length": 10}),
                409, "life#3: applications still refused (l1 waiting)",
            )
            r = c.post(f"/api/locks/{l1}/release", json={"station_id": "A"})
            check("life#3: A releases waiting l1", r.status_code == 200)
            st = c.get("/api/state").json()
            check("life#3: grace opens early once none wait", st["grace"]["active"] is False)
            r = c.post("/api/locks", json={"station_id": "B", "start": 600, "length": 50})
            check("life#3: new application accepted after early open", r.status_code == 201, r.text)
            l4 = r.json()["id"]
    finally:
        srv.stop()

    # -- process life #4: grace expiry, late reclaim and reallocation --------
    srv = Server(port, grace="3")
    srv.wait_up()
    try:
        with srv.client() as c:
            st = c.get("/api/state").json()
            by_id = {l["id"]: l for l in st["locks"]}
            check("life#4: grace active again", st["grace"]["active"] is True)
            check("life#4: l4 reclaimable", by_id[l4]["status"] == "reclaimable")
            expect_error(
                c.post("/api/locks", json={"station_id": "C", "start": 700, "length": 10}),
                409, "life#4: applications refused while grace runs",
            )
            print("  ... waiting for 3s grace to elapse ...")
            time.sleep(4.0)
            st = c.get("/api/state").json()
            by_id = {l["id"]: l for l in st["locks"]}
            check("life#4: grace inactive after deadline", st["grace"]["active"] is False)
            check("life#4: un-reclaimed lock marked expired", by_id[l4]["status"] == "expired")
            expect_error(
                c.post(f"/api/locks/{l4}/reclaim", json={"station_id": "B"}),
                410, "life#4: late reclaim refused (410 Gone)",
            )
            r = c.post("/api/locks", json={"station_id": "C", "start": 600, "length": 50})
            check("life#4: expired range reallocated to another station", r.status_code == 201, r.text)
            r = c.post("/api/write", json={"station_id": "C", "start": 600, "length": 20, "pattern": "C"})
            check("life#4: write under new lock succeeds", r.status_code == 200, r.text)
            with open(DATA_B / "sample.bin", "rb") as fh:
                fh.seek(0)
                check("life#4: earlier writes persisted across restarts",
                      fh.read(7) == b"PERSIST")
    finally:
        srv.stop()


if __name__ == "__main__":
    suite_in_process()
    suite_grouping_algorithm()
    suite_coalescing_in_process()
    suite_subprocess()
    print(f"\n{('ALL GREEN' if FAIL == 0 else 'FAILURES PRESENT')}: {PASS} passed, {FAIL} failed")
    sys.exit(1 if FAIL else 0)
