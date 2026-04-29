# Distributed Fault-Tolerant Job Scheduler

A lightweight, distributed computational job scheduler built entirely on Python standard libraries.
A central **master node** distributes jobs from a thread-safe queue to connected **worker nodes** over raw TCP.
The system is strictly fault-tolerant: missed heartbeats trigger automatic dead-worker detection and job re-queuing.

---

## Architecture Overview

### Wire Protocol

All messages are **4-byte big-endian length-prefixed JSON frames**, preventing TCP stream fragmentation.

| Message       | Direction        | Purpose                              |
|---------------|-----------------|--------------------------------------|
| `REGISTER`    | Worker → Master | Initial handshake on connect         |
| `HEARTBEAT`   | Worker → Master | Periodic liveness signal (every 3 s) |
| `REQUEST_JOB` | Worker → Master | Ask for the next available job       |
| `JOB_ASSIGN`  | Master → Worker | Deliver a job payload                |
| `NO_JOB`      | Master → Worker | Queue is currently empty             |
| `JOB_RESULT`  | Worker → Master | Report success or failure            |
| `ACK`         | Master → Worker | Acknowledge REGISTER / JOB_RESULT    |

### Fault-Tolerance Mechanism

1. Workers emit a `HEARTBEAT` every **3 seconds** from a dedicated background thread.
2. The master's `HeartbeatMonitor` thread sweeps the `WorkerRegistry` every **3 seconds**.
3. Any worker whose last heartbeat timestamp is older than **10 seconds** is declared `DEAD`.
4. The monitor retrieves the worker's in-flight `job_id` and re-enqueues it for another worker.
5. When a worker's TCP connection drops, the handler thread exits and immediately calls `mark_dead`, triggering the same re-queue path — even before the next monitor sweep.

---

## Project Structure

```
distributed_scheduler/
│
├── core/
│   ├── __init__.py
│   └── protocol.py         # JSON framing, socket send/recv helpers
│
├── master/
│   ├── __init__.py
│   ├── server.py           # TCP accept loop, per-worker handler threads, monitor thread
│   └── state_manager.py    # Thread-safe JobQueue and WorkerRegistry
│
├── worker/
│   ├── __init__.py
│   └── client.py           # HeartbeatThread + job execution loop
│
├── tests/
│   └── test_fault_tolerance.py
│
├── run_master.py
├── run_worker.py
└── README.md
```

---

## Running the System

All commands are run from inside the `distributed_scheduler/` directory.

### 1. Start the Master

```bash
python run_master.py
```

The master seeds **20 jobs** into the queue and begins listening on `0.0.0.0:9000`.

### 2. Start Workers (separate terminals)

```bash
# Terminal 2
python run_worker.py

# Terminal 3
python run_worker.py

# Terminal 4  (optional third worker)
python run_worker.py
```

Each worker auto-generates a unique ID (e.g. `worker-a3f1c2d4`), registers with the master,
and begins pulling and executing jobs. Watch the master terminal for assignment and result logs.

### 3. Simulate a Worker Crash (Fault-Tolerance Demo)

The most direct way to observe re-queuing is to **hard-kill a worker process** while it is
mid-job, bypassing any graceful shutdown:

```bash
# In a new terminal, find the worker's PID:
ps aux | grep run_worker

# Send SIGKILL (not SIGTERM) to guarantee no cleanup code runs:
kill -9 <PID>
```

**What you will observe in the master terminal:**

```
10:04:17  WARNING   [Handler-...]  Connection lost for worker worker-a3f1c2d4: ...
10:04:17  WARNING   [Handler-...]  Marked worker worker-a3f1c2d4 as DEAD  orphaned_job=job-0007
10:04:17  WARNING   [Handler-...]  Re-queuing orphaned job job-0007 from dead worker worker-a3f1c2d4.
10:04:18  INFO      [Handler-...]  Assigned job-0007 -> worker worker-b9e2f1a0  (queue depth=...)
```

`job-0007` (or whichever job was in-flight) is immediately reclaimed and handed to a surviving worker.

Alternatively, to test the **heartbeat timeout path** without killing the process, you can
`SIGSTOP` the worker (pauses it without closing the socket):

```bash
kill -STOP <PID>
```

After ~10 seconds the master's monitor thread will declare it dead and re-queue the job.
Resume with `kill -CONT <PID>` to observe the worker's side of the disconnect.

---

## Configuration

| Constant                         | File                      | Default | Description                         |
|----------------------------------|---------------------------|---------|-------------------------------------|
| `HEARTBEAT_INTERVAL_SECONDS`     | `worker/client.py`        | 3 s     | How often workers send heartbeats   |
| `HEARTBEAT_TIMEOUT_SECONDS`      | `master/state_manager.py` | 10 s    | Age at which a worker is declared dead |
| `MONITOR_INTERVAL_SECONDS`       | `master/server.py`        | 3 s     | How often the monitor sweeps        |
| `JOB_POLL_INTERVAL_SECONDS`      | `worker/client.py`        | 1 s     | Idle poll rate when queue is empty  |

---

## Known Limitations & Planned Improvements

- **No payload persistence** – if the master process itself crashes, the in-memory job queue is lost.
  `TODO` in `server.py` tracks the planned WAL/disk-persistence layer.
- **No reconnection** – workers do not attempt to reconnect after a master restart.
  `TODO` in `client.py` tracks exponential-backoff reconnection.
- **Stub re-queue payload** – orphaned job re-queuing currently uses a hardcoded fallback payload
  because full payloads are not stored in the registry. The `TODO` in `server.py` tracks fixing this.
