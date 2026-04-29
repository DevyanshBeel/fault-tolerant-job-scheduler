"""
master/server.py

TCP server that multiplexes worker connections onto individual handler threads
and runs a background monitor thread responsible for heartbeat enforcement and
automatic job re-queuing when workers go silent.
"""

import logging
import socket
import threading
import time
import uuid

from core.protocol import (
    MSG_ACK, MSG_HEARTBEAT, MSG_JOB_ASSIGN, MSG_JOB_RESULT,
    MSG_NO_JOB, MSG_REGISTER, MSG_REQUEST_JOB,
    recv_message, send_message,
)
from master.state_manager import Job, JobQueue, WorkerRegistry

logger = logging.getLogger(__name__)

# Interval between heartbeat monitor sweeps.
MONITOR_INTERVAL_SECONDS = 3


class MasterServer:
    def __init__(self, host: str = "0.0.0.0", port: int = 9000) -> None:
        self.host = host
        self.port = port
        self._job_queue   = JobQueue()
        self._registry    = WorkerRegistry()
        self._server_sock: socket.socket | None = None
        self._shutdown    = threading.Event()

    # ------------------------------------------------------------------
    # Public bootstrap helpers
    # ------------------------------------------------------------------

    def seed_jobs(self, count: int = 20) -> None:
        """Pre-populate the queue with synthetic jobs before accepting workers."""
        for i in range(count):
            job = Job(
                job_id=f"job-{i:04d}",
                payload={"task": "compute", "duration": (i % 5) + 1},
            )
            self._job_queue.enqueue(job)
        logger.info("Seeded %d jobs into the queue.", count)

    def run(self) -> None:
        monitor = threading.Thread(target=self._monitor_loop, daemon=True, name="HeartbeatMonitor")
        monitor.start()

        self._server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server_sock.bind((self.host, self.port))
        self._server_sock.listen(64)
        self._server_sock.settimeout(1.0)

        logger.info("Master listening on %s:%d", self.host, self.port)
        try:
            while not self._shutdown.is_set():
                try:
                    conn, addr = self._server_sock.accept()
                except socket.timeout:
                    continue
                t = threading.Thread(
                    target=self._handle_worker,
                    args=(conn, addr),
                    daemon=True,
                    name=f"Handler-{addr}",
                )
                t.start()
        finally:
            self._server_sock.close()

    # ------------------------------------------------------------------
    # Per-connection handler (runs in its own thread per worker)
    # ------------------------------------------------------------------

    def _handle_worker(self, conn: socket.socket, addr: tuple) -> None:
        worker_id: str | None = None
        try:
            conn.settimeout(15.0)

            # First message must be REGISTER.
            msg = recv_message(conn)
            if msg.get("type") != MSG_REGISTER:
                logger.warning("First message from %s was not REGISTER; dropping.", addr)
                return

            worker_id = msg["worker_id"]
            self._registry.register(worker_id, addr)
            send_message(conn, {"type": MSG_ACK})

            # Subsequent messages arrive in an arbitrary order:
            # heartbeats interleaved with job requests and results.
            conn.settimeout(30.0)
            while not self._shutdown.is_set():
                msg = recv_message(conn)
                msg_type = msg.get("type")

                if msg_type == MSG_HEARTBEAT:
                    self._registry.update_heartbeat(worker_id)

                elif msg_type == MSG_REQUEST_JOB:
                    job = self._job_queue.dequeue()
                    if job:
                        self._registry.mark_busy(worker_id, job.job_id)
                        logger.info(
                            "Assigned %s -> worker %s  (queue depth=%d)",
                            job.job_id, worker_id, self._job_queue.depth(),
                        )
                        send_message(conn, {
                            "type":    MSG_JOB_ASSIGN,
                            "job_id":  job.job_id,
                            "payload": job.payload,
                        })
                    else:
                        send_message(conn, {"type": MSG_NO_JOB})

                elif msg_type == MSG_JOB_RESULT:
                    job_id = msg.get("job_id", "unknown")
                    status = msg.get("status", "UNKNOWN")
                    logger.info(
                        "Result for %s from worker %s: %s", job_id, worker_id, status
                    )
                    self._registry.mark_idle(worker_id)

                    # Re-queue failed jobs so another worker can retry.
                    if status == "FAILURE":
                        self._requeue(job_id, msg.get("payload", {}))

                    send_message(conn, {"type": MSG_ACK})

        except (ConnectionError, OSError, TimeoutError) as exc:
            logger.warning("Connection lost for worker %s: %s", worker_id or addr, exc)
        finally:
            conn.close()
            # If the handler exits, treat the worker as dead to reclaim any job.
            if worker_id:
                orphaned = self._registry.mark_dead(worker_id)
                if orphaned:
                    logger.warning(
                        "Re-queuing orphaned job %s from dead worker %s.",
                        orphaned, worker_id,
                    )
                    # Payload is not stored in the registry; re-enqueue with a
                    # minimal stub so the job isn't lost.
                    # TODO: Store full payloads alongside job_ids in the registry
                    #       (or a persistent store) to enable perfect re-queuing.
                    self._job_queue.enqueue(Job(job_id=orphaned, payload={"task": "compute", "duration": 3}))

    # ------------------------------------------------------------------
    # Background heartbeat monitor
    # ------------------------------------------------------------------

    def _monitor_loop(self) -> None:
        """
        Periodically sweeps the registry for workers whose last heartbeat
        exceeds HEARTBEAT_TIMEOUT_SECONDS.  Stale workers are marked DEAD and
        any in-flight job is reclaimed into the queue.

        The sweep deliberately minimises lock hold-time: it first collects
        stale IDs (short read-lock) then processes each individually.
        """
        while not self._shutdown.is_set():
            time.sleep(MONITOR_INTERVAL_SECONDS)
            stale = self._registry.get_stale_workers()
            for wid in stale:
                orphaned = self._registry.mark_dead(wid)
                if orphaned:
                    logger.warning(
                        "Monitor: re-queuing orphaned job %s from timed-out worker %s.",
                        orphaned, wid,
                    )
                    self._job_queue.enqueue(Job(job_id=orphaned, payload={"task": "compute", "duration": 3}))

            if stale:
                live = [r for r in self._registry.snapshot() if r.status != "DEAD"]
                logger.info("Monitor sweep complete. Live workers: %d", len(live))

    def _requeue(self, job_id: str, payload: dict) -> None:
        self._job_queue.enqueue(Job(job_id=job_id, payload=payload))
        logger.info("Re-queued failed job %s.", job_id)
