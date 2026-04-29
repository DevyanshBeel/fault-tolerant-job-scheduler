"""
master/state_manager.py

Owns all mutable shared state for the master node.  Every public method that
touches the job queue or worker registry acquires the corresponding lock before
reading or writing, making the data structures safe for concurrent access from
multiple handler threads.
"""

import logging
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Dict, Optional

logger = logging.getLogger(__name__)

# A worker is considered dead if no heartbeat arrives within this window.
HEARTBEAT_TIMEOUT_SECONDS = 10


@dataclass
class WorkerRecord:
    worker_id: str
    addr: tuple
    status: str = "IDLE"          # IDLE | BUSY | DEAD
    current_job_id: Optional[str] = None
    last_heartbeat: float = field(default_factory=time.monotonic)


@dataclass
class Job:
    job_id: str
    payload: dict


class JobQueue:
    """Thread-safe FIFO job queue."""

    def __init__(self) -> None:
        self._queue: deque[Job] = deque()
        self._lock = threading.Lock()

    def enqueue(self, job: Job) -> None:
        with self._lock:
            self._queue.appendleft(job)
            logger.info("Enqueued job %s  (queue depth=%d)", job.job_id, len(self._queue))

    def dequeue(self) -> Optional[Job]:
        with self._lock:
            if self._queue:
                return self._queue.pop()
            return None

    def depth(self) -> int:
        with self._lock:
            return len(self._queue)


class WorkerRegistry:
    """
    Thread-safe registry mapping worker_id -> WorkerRecord.

    The single registry lock serializes all mutations.  Reads that only need
    a snapshot also acquire the lock to avoid torn reads during sweeps.
    """

    def __init__(self) -> None:
        self._registry: Dict[str, WorkerRecord] = {}
        self._lock = threading.Lock()

    def register(self, worker_id: str, addr: tuple) -> None:
        with self._lock:
            self._registry[worker_id] = WorkerRecord(worker_id=worker_id, addr=addr)
            logger.info("Registered worker %s from %s", worker_id, addr)

    def update_heartbeat(self, worker_id: str) -> None:
        with self._lock:
            record = self._registry.get(worker_id)
            if record and record.status != "DEAD":
                record.last_heartbeat = time.monotonic()

    def mark_busy(self, worker_id: str, job_id: str) -> None:
        with self._lock:
            record = self._registry.get(worker_id)
            if record:
                record.status = "BUSY"
                record.current_job_id = job_id

    def mark_idle(self, worker_id: str) -> None:
        with self._lock:
            record = self._registry.get(worker_id)
            if record:
                record.status = "IDLE"
                record.current_job_id = None

    def mark_dead(self, worker_id: str) -> Optional[str]:
        """
        Transition worker to DEAD and return its in-flight job_id (if any)
        so the caller can re-queue it.  Returns None if the worker was idle.
        """
        with self._lock:
            record = self._registry.get(worker_id)
            if not record or record.status == "DEAD":
                return None
            record.status = "DEAD"
            orphaned_job = record.current_job_id
            record.current_job_id = None
            logger.warning("Marked worker %s as DEAD  orphaned_job=%s", worker_id, orphaned_job)
            return orphaned_job

    def get_stale_workers(self) -> list[str]:
        """
        Return a list of worker_ids whose last heartbeat exceeds the timeout.
        Snapshot is taken under lock; mark_dead calls are made outside to keep
        lock hold-time short.
        """
        now = time.monotonic()
        with self._lock:
            return [
                wid
                for wid, rec in self._registry.items()
                if rec.status != "DEAD"
                and (now - rec.last_heartbeat) > HEARTBEAT_TIMEOUT_SECONDS
            ]

    def snapshot(self) -> list[WorkerRecord]:
        with self._lock:
            return list(self._registry.values())
