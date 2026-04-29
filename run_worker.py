#!/usr/bin/env python3
"""
run_worker.py  –  Start a worker node.

Connects to the master at HOST:PORT (defaults to 127.0.0.1:9000),
registers, then enters the job-request / heartbeat loop.

Usage:
    python run_worker.py [HOST] [PORT]
"""

import logging
import sys

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  [%(threadName)s]  %(message)s",
    datefmt="%H:%M:%S",
    stream=sys.stdout,
)

from worker.client import WorkerClient


def main() -> None:
    host = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1"
    port = int(sys.argv[2]) if len(sys.argv) > 2 else 9000

    client = WorkerClient(master_host=host, master_port=port)
    try:
        client.run()
    except KeyboardInterrupt:
        print("\nWorker shutting down.")


if __name__ == "__main__":
    main()
