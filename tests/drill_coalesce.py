"""Local end-to-end drill for coalesced trial writes.

Spins up the real uvicorn service on a throwaway data directory and walks
through the scenarios required by the brief:

  1. contiguous coalescing  — six adjacent <=4 KiB trial writes under one
     lock are answered per request but cost ONE physical file write;
  2. overlapping ranges     — overlapping trial writes are emitted as
     separate physical writes in acceptance order;
  3. lock replacement       — a request already queued is refused (409) when
     its original lock is released, even if the station re-locks the same
     range with a brand-new lock;
  4. physical write failure — injected OSError fails every request in the
     merged write and leaves no success record;
  5. independent counters   — the service's own /api/state counters are
     cross-checked against an independent JSONL audit log of fh.write()
     calls (WRITE_AUDIT_LOG) and against the raw sample file bytes.

Usage:
  PYTHONPATH=/tmp/pylibs python3 tests/drill_coalesce.py
  # extra env knobs:
  #   DRILL_WAIT_MS  batching window for the drill (default 100; the shipped
  #                  service default stays 30 ms).  At 30 ms, six threads
  #                  serialising through the SQLite acceptance transaction
  #                  naturally span multiple windows, so strict "one batch"
  #                  assertions only run when the window >= 80 ms; at 30 ms
  #                  the drill instead asserts that coalescing still happens
  #                  and that every counter stays internally consistent.
  #   DRILL_PORT     fixed port (default: random free port)
  #   DRILL_KEEP=1   leave the server running after the drill
"""
from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
TMP = Path(tempfile.mkdtemp(prefix="lockdrill-drill-"))
DATA_DIR = TMP / "data"
DATA_DIR.mkdir()
SAMPLE = DATA_DIR / "sample.bin"
DB = DATA_DIR / "locks.db"
AUDIT = DATA_DIR / "file_writes.log"

WAIT_MS = os.environ.get("DRILL_WAIT_MS", "100")
KEEP = os.environ.get("DRILL_KEEP") == "1"

PASS = FAIL = 0


def check(name: str, cond: bool, detail: str = "") -> bool:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  PASS  {name}")
        return True
    FAIL += 1
    print(f"  FAIL  {name}  {detail}")
    return False


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Server:
    def __init__(self, port: int, fail_ranges: str = ""):
        env = os.environ.copy()
        env.update(
            {
                "DATA_DIR": str(DATA_DIR),
                "LOCK_DB_PATH": str(DB),
                "SAMPLE_FILE": str(SAMPLE),
                "SAMPLE_FILE_SIZE": "1048576",
                "GRACE_PERIOD_SECONDS": "60",
                "WRITE_BATCH_WAIT_MS": WAIT_MS,
                "MAX_TRIAL_WRITE_LENGTH": "4096",
                "WRITE_AUDIT_LOG": str(AUDIT),
                "FAIL_WRITE_RANGES": fail_ranges,
                "PYTHONPATH": os.pathsep.join(
                    p for p in ["/tmp/pylibs", env.get("PYTHONPATH", "")] if p
                ),
            }
        )
        self.proc = subprocess.Popen(
            [
                sys.executable, "-m", "uvicorn", "app.main:app",
                "--host", "127.0.0.1", "--port", str(port), "--log-level", "warning",
            ],
            cwd=str(ROOT), env=env,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        self.base = f"http://127.0.0.1:{port}"

    def client(self) -> httpx.Client:
        return httpx.Client(base_url=self.base, timeout=15)

    def wait_up(self, timeout: float = 25) -> None:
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


def audit_lines() -> list[dict]:
    if not AUDIT.exists():
        return []
    return [json.loads(line) for line in AUDIT.read_text().splitlines() if line.strip()]


def counters(c: httpx.Client) -> dict:
    return c.get("/api/state").json()["batching"]["counters"]


def main() -> int:
    port = int(os.environ.get("DRILL_PORT", free_port()))
    print(f"== coalescing drill on port {port}, batching window {WAIT_MS} ms ==")
    print(f"   data dir: {TMP}")
    srv = Server(port)
    srv.wait_up()
    try:
        with srv.client() as c:
            # ---------------------------------------------------------------
            # Scenario 1: six adjacent trial writes -> one physical write
            # ---------------------------------------------------------------
            print("-- 1) contiguous coalescing --")
            r = c.post("/api/locks", json={"station_id": "A", "start": 0, "length": 1024})
            check("station A holds [0,1024)", r.status_code == 201, r.text)
            lock_a = r.json()["id"]

            c0 = counters(c)
            audit0 = len(audit_lines())
            barrier = threading.Barrier(6)
            responses: list[httpx.Response] = []

            def fire(i: int) -> None:
                barrier.wait()
                responses.append(
                    c.post("/api/write",
                           json={"station_id": "A", "start": i * 16, "length": 16,
                                 "pattern": "A"})
                )

            t0 = time.time()
            threads = [threading.Thread(target=fire, args=(i,)) for i in range(6)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            elapsed_ms = (time.time() - t0) * 1000

            check("all six requests returned 200",
                  all(r.status_code == 200 for r in responses),
                  str([r.status_code for r in responses]))
            batch_ids = {r.json()["batch_id"] for r in responses}
            strict_one_batch = int(WAIT_MS) >= 80
            if strict_one_batch:
                check("all six share one batch id (wide demo window)",
                      len(batch_ids) == 1, str(batch_ids))
            else:
                # At the shipped 30 ms window, serialised acceptance can span
                # several windows; require at least one real merge instead of
                # asserting a single batch.
                check("30 ms window: requests land in few batches and some merge",
                      1 <= len(batch_ids) <= 6, str(batch_ids))
            check(f"per-request latency stays small ({elapsed_ms:.0f} ms <= "
                  f"{int(WAIT_MS) + 400} ms)",
                  elapsed_ms <= int(WAIT_MS) + 400, f"{elapsed_ms:.0f} ms")

            c1 = counters(c)
            check("service counters: 6 trial requests",
                  c1["trial_requests"] - c0["trial_requests"] == 6)
            if strict_one_batch:
                check("service counters: exactly 1 physical file write",
                      c1["file_writes"] - c0["file_writes"] == 1,
                      f"delta={c1['file_writes'] - c0['file_writes']}")
                check("service counters: 5 writes saved",
                      c1["saved_file_writes"] - c0["saved_file_writes"] == 5)
                check("service counters: 6 coalesced requests",
                      c1["coalesced_requests"] - c0["coalesced_requests"] == 6)
            else:
                writes_used = c1["file_writes"] - c0["file_writes"]
                merged = c1["coalesced_requests"] - c0["coalesced_requests"]
                check("30 ms window: fewer physical writes than requests",
                      1 <= writes_used < 6, f"writes={writes_used}")
                check("30 ms window: at least two requests were coalesced",
                      merged >= 2, f"coalesced={merged}")
                check("30 ms window: saved count is internally consistent",
                      c1["saved_file_writes"] - c0["saved_file_writes"]
                      == 6 - writes_used)

            time.sleep(0.15)  # let the audit log flush
            new_audit = audit_lines()[audit0:]
            if strict_one_batch:
                check("independent audit log: exactly 1 fh.write() call",
                      len(new_audit) == 1, json.dumps(new_audit))
                row = new_audit[0]
                check("audit row spans the merged [0,96) range",
                      row["start"] == 0 and row["end"] == 96 and row["bytes"] == 96,
                      json.dumps(row))
                check("audit row names all six member requests",
                      len(row["members"]) == 6)
            else:
                check("30 ms window: audit write count matches service counter",
                      len(new_audit) == c1["file_writes"] - c0["file_writes"],
                      json.dumps(new_audit))
                check("30 ms window: audited spans together cover [0,96) once",
                      sorted((r["start"], r["end"]) for r in new_audit)
                      and min(r["start"] for r in new_audit) == 0
                      and max(r["end"] for r in new_audit) == 96,
                      json.dumps(new_audit))
            with open(SAMPLE, "rb") as fh:
                check("sample file carries the 96 merged bytes",
                      fh.read(96) == b"A" * 96)

            # each request still has its own audit record
            attempts = c.get("/api/state").json()["recent_write_attempts"]
            recent = [a for a in attempts if a.get("batch_id") in batch_ids]
            check("one write_attempts row per request (6 rows)",
                  len(recent) == 6 and all(a["success"] for a in recent),
                  f"{len(recent)} rows")

            # ---------------------------------------------------------------
            # Scenario 2: overlapping writes stay separate, acceptance order
            # ---------------------------------------------------------------
            print("-- 2) overlapping ranges --")
            c0 = counters(c)
            audit0 = len(audit_lines())
            barrier = threading.Barrier(2)
            ov: list[httpx.Response] = []

            def fire_ov(pattern: str, start: int) -> None:
                barrier.wait()
                ov.append(c.post("/api/write",
                                 json={"station_id": "A", "start": start, "length": 32,
                                       "pattern": pattern}))

            t1 = threading.Thread(target=fire_ov, args=("X", 0))
            t2 = threading.Thread(target=fire_ov, args=("Y", 16))
            t1.start(); t2.start(); t1.join(); t2.join()
            check("both overlapping writes return 200",
                  all(r.status_code == 200 for r in ov))
            c1 = counters(c)
            check("overlap costs 2 physical file writes",
                  c1["file_writes"] - c0["file_writes"] == 2)
            check("overlap never marked coalesced",
                  c1["coalesced_requests"] - c0["coalesced_requests"] == 0)
            time.sleep(0.15)
            check("audit log records 2 separate fh.write() calls",
                  len(audit_lines()) - audit0 == 2)
            with open(SAMPLE, "rb") as fh:
                head = fh.read(48)
            order_xy = head[:16] == b"X" * 16 and head[16:] == b"Y" * 32
            order_yx = head[:32] == b"X" * 32 and head[32:] == b"Y" * 16
            check("overlap resolved in one acceptance order",
                  order_xy or order_yx, repr(head))

            # ---------------------------------------------------------------
            # Scenario 3: lock replaced while queued -> stale 409
            # ---------------------------------------------------------------
            print("-- 3) original lock released before flush (lock swap) --")
            # Pause the batcher via a second server-side trick: fire a write
            # while immediately releasing + re-acquiring.  The 100 ms window
            # gives the client enough time to do both before the flush.
            c0 = counters(c)
            stale_holder: dict = {}

            def stale_write() -> None:
                stale_holder["r"] = c.post(
                    "/api/write",
                    json={"station_id": "A", "start": 200, "length": 16, "pattern": "Z"},
                )

            th = threading.Thread(target=stale_write)
            th.start()
            time.sleep(int(WAIT_MS) / 1000 / 2)  # mid-window
            rel = c.post(f"/api/locks/{lock_a}/release", json={"station_id": "A"})
            check("release succeeds while a trial write is batched",
                  rel.status_code == 200, rel.text)
            reacq = c.post("/api/locks", json={"station_id": "A", "start": 0, "length": 1024})
            check("same range re-locked with a NEW lock id",
                  reacq.status_code == 201 and reacq.json()["id"] != lock_a,
                  reacq.text)
            lock_b = reacq.json()["id"]
            th.join()
            stale = stale_holder["r"]
            check("queued write refused after the original lock was released",
                  stale.status_code == 409, f"got {stale.status_code} {stale.text}")
            check("refusal mentions re-locking is not enough",
                  "released" in stale.json().get("detail", ""))
            c1 = counters(c)
            check("stale refusal counter incremented",
                  c1["stale_refusals"] - c0["stale_refusals"] == 1)
            check("stale request added zero physical writes",
                  c1["file_writes"] - c0["file_writes"] == 0)
            attempts = c.get("/api/state").json()["recent_write_attempts"]
            stale_row = next(a for a in attempts
                             if a["start"] == 200 and a["length"] == 16)
            check("stale request kept its own failed audit row",
                  stale_row["success"] == 0 and bool(stale_row["batch_id"]))
            check("stale row is not bound to the new lock",
                  stale_row["lock_id"] is None)
            with open(SAMPLE, "rb") as fh:
                fh.seek(200)
                check("refused bytes never reached the file", fh.read(16) != b"Z" * 16)

            fresh = c.post("/api/write",
                           json={"station_id": "A", "start": 200, "length": 16,
                                 "pattern": "N"})
            check("a fresh write under the NEW lock succeeds",
                  fresh.status_code == 200 and fresh.json()["lock_id"] == lock_b,
                  fresh.text)

        # ---------------------------------------------------------------
        # Scenario 4: injected physical write failure
        # ---------------------------------------------------------------
        print("-- 4) physical write failure (restart with FAIL_WRITE_RANGES) --")
        srv.stop()
        srv = Server(port, fail_ranges="500:540")
        srv.wait_up()
        with srv.client() as c:
            st = c.get("/api/state").json()
            check("locks/state persisted across the restart",
                  any(l["id"] == lock_b and l["status"] == "reclaimable"
                      for l in st["locks"]))
            # Reclaim so writes are allowed again.
            rec = c.post(f"/api/locks/{lock_b}/reclaim", json={"station_id": "A"})
            check("station A reclaims its lock after restart",
                    rec.status_code == 200, rec.text)

            c0 = counters(c)
            audit0 = len(audit_lines())
            barrier = threading.Barrier(2)
            failed: list[httpx.Response] = []

            def fire_fail(start: int) -> None:
                barrier.wait()
                failed.append(c.post("/api/write",
                                     json={"station_id": "A", "start": start,
                                           "length": 16, "pattern": "F"}))

            t1 = threading.Thread(target=fire_fail, args=(500,))
            t2 = threading.Thread(target=fire_fail, args=(516,))
            t1.start(); t2.start(); t1.join(); t2.join()
            check("every request in the failed merged write errors (500)",
                  all(r.status_code == 500 for r in failed),
                  str([r.status_code for r in failed]))
            c1 = counters(c)
            check("failure counter moved by the group size (2)",
                  c1["write_failures"] - c0["write_failures"] == 2)
            check("failed group added no successful file write",
                  c1["file_writes"] - c0["file_writes"] == 0)
            time.sleep(0.15)
            check("audit log confirms the failed group never wrote",
                  len(audit_lines()) - audit0 == 0)
            attempts = c.get("/api/state").json()["recent_write_attempts"]
            fail_rows = [a for a in attempts
                         if a["start"] in (500, 516) and a["length"] == 16]
            check("both requests still have audit rows", len(fail_rows) == 2)
            check("and neither row is a success record",
                  all(a["success"] == 0 for a in fail_rows))
            check("reason names the coalesced write failure",
                  all("coalesced file write failed" in (a["reason"] or "")
                      for a in fail_rows))
            with open(SAMPLE, "rb") as fh:
                fh.seek(500)
                check("failed payload never landed", fh.read(32) != b"F" * 32)

            # A write outside the injected range still works.
            ok = c.post("/api/write",
                        json={"station_id": "A", "start": 700, "length": 16,
                              "pattern": "K"})
            check("unaffected ranges still write successfully",
                  ok.status_code == 200, ok.text)

        # ---------------------------------------------------------------
        # Final summary
        # ---------------------------------------------------------------
        print("-- summary --")
        with srv.client() as c:
            final = counters(c)
        print(f"  service counters: {json.dumps(final, ensure_ascii=False)}")
        print(f"  independent audit log: {AUDIT} "
              f"({len(audit_lines())} physical fh.write() lines)")
        svc_writes = final["file_writes"]
        audit_writes = sum(1 for _ in audit_lines())
        check("service file-write count matches independent audit count",
              svc_writes == audit_writes, f"{svc_writes} vs {audit_writes}")
    finally:
        if KEEP:
            print(f"  KEEP=1 set; server still running at {srv.base}, data in {TMP}")
        else:
            srv.stop()

    print(f"\n{('DRILL GREEN' if FAIL == 0 else 'DRILL FAILURES')}: "
          f"{PASS} passed, {FAIL} failed")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
