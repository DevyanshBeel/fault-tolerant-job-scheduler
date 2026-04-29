"""
worker/client.py

Worker node implementation.

Two threads of control:
  1. HeartbeatThread  – fires a HEARTBEAT frame every HEARTBEAT_INTERVAL seconds
                        on the shared socket.
  2. Main thread      – loops: REQUEST_JOB -> execute -> JOB_RESULT -> repeat.

Socket access from both threads is serialised via _sock_lock to prevent
interleaved writes that would corrupt the length-prefixed framing.

TODO: Implement exponential backoff with jitter for reconnection attempts
      so that a master restart does not cause a thundering-herd of workers.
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

logger = logging.getLogger(__name__)

HEARTBEAT_INTERVAL_SECONDS = 3
JOB_POLL_INTERVAL_SECONDS  = 1


class HeartbeatThread(threading.Thread):
    """Dedicated thread that owns the periodic heartbeat emission."""

    def __init__(self, sock: socket.socket, lock: threading.Lock, worker_id: str, stop_event: threading.Event) -> None:
        super().__init__(daemon=True, name=f"Heartbeat-{worker_id}")
        self._sock      = sock
        self._lock      = lock
        self._worker_id = worker_id
        self._stop      = stop_event

    def run(self) -> None:
        while not self._stop.is_set():
            time.sleep(HEARTBEAT_INTERVAL_SECONDS)
            if self._stop.is_set():
                break
            try:
                with self._lock:
                    send_message(self._sock, {"type": MSG_HEARTBEAT, "worker_id": self._worker_id})
                logger.debug("Heartbeat sent.")
            except OSError:
                # Socket is dead; the main thread will detect and exit.
                break


class WorkerClient:
    def __init__(self, master_host: str = "127.0.0.1", master_port: int = 9000) -> None:
        self._master_host = master_host
        self._master_port = master_port
        self._worker_id   = f"worker-{uuid.uuid4().hex[:8]}"
        self._sock: socket.socket | None = None
        self._sock_lock   = threading.Lock()
        self._stop_event  = threading.Event()

    def run(self) -> None:
        logger.info("Worker %s starting.", self._worker_id)
        self._connect_and_register()

        heartbeat_thread = HeartbeatThread(
            sock=self._sock,
            lock=self._sock_lock,
            worker_id=self._worker_id,
            stop_event=self._stop_event,
        )
        heartbeat_thread.start()

        try:
            self._job_loop()
        finally:
            self._stop_event.set()
            self._sock.close()
            logger.info("Worker %s shut down.", self._worker_id)

    # ------------------------------------------------------------------
    # Connection
    # ------------------------------------------------------------------

    def _connect_and_register(self) -> None:
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.connect((self._master_host, self._master_port))
        logger.info("Connected to master at %s:%d", self._master_host, self._master_port)

        send_message(self._sock, {"type": MSG_REGISTER, "worker_id": self._worker_id})
        ack = recv_message(self._sock)
        if ack.get("type") != MSG_ACK:
            raise RuntimeError(f"Expected ACK after REGISTER, got: {ack}")
        logger.info("Registered as %s.", self._worker_id)

    # ------------------------------------------------------------------
    # Job execution loop
    # ------------------------------------------------------------------

    def _job_loop(self) -> None:
        """
        Continuously requests jobs from the master, executes them, and
        returns results.  The loop exits when the socket closes or the
        stop event fires.
        """
        while not self._stop_event.is_set():
            try:
                # Acquire lock only for the network send/recv pair so the
                # heartbeat thread is not starved during long job execution.
                with self._sock_lock:
                    send_message(self._sock, {"type": MSG_REQUEST_JOB, "worker_id": self._worker_id})
                    response = recv_message(self._sock)

                if response["type"] == MSG_NO_JOB:
                    logger.debug("No job available; polling again in %ds.", JOB_POLL_INTERVAL_SECONDS)
                    time.sleep(JOB_POLL_INTERVAL_SECONDS)
                    continue

                if response["type"] == MSG_JOB_ASSIGN:
                    job_id  = response["job_id"]
                    payload = response["payload"]
                    result, status = self._execute(job_id, payload)

                    with self._sock_lock:
                        send_message(self._sock, {
                            "type":      MSG_JOB_RESULT,
                            "job_id":    job_id,
                            "worker_id": self._worker_id,
                            "status":    status,
                            "result":    result,
                            "payload":   payload,
                        })
                        ack = recv_message(self._sock)
                        if ack.get("type") != MSG_ACK:
                            logger.warning("Unexpected response after JOB_RESULT: %s", ack)

            except (ConnectionError, OSError) as exc:
                logger.error("Lost connection to master: %s", exc)
                break

    def _execute(self, job_id: str, payload: dict) -> tuple[str, str]:
        """
        Simulate computation.  Duration is driven by the job payload so
        different jobs exercise different timing paths through the scheduler.
        """
        duration = payload.get("duration", 2)
        logger.info("Executing %s  (simulated duration=%ds)", job_id, duration)
        try:
            time.sleep(duration)
            logger.info("Completed %s.", job_id)
            return f"output-of-{job_id}", "SUCCESS"
        except Exception as exc:  # pragma: no cover
            logger.error("Job %s raised: %s", job_id, exc)
            return str(exc), "FAILURE"
