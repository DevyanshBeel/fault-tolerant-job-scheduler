#!/usr/bin/env python3
"""
run_master.py  –  Start the master node.

Seeds the job queue with 20 synthetic jobs, then blocks accepting worker
connections until interrupted with Ctrl-C.
"""

import logging
import sys

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  [%(threadName)s]  %(message)s",
    datefmt="%H:%M:%S",
    stream=sys.stdout,
)

from master.server import MasterServer


def main() -> None:
    server = MasterServer(host="0.0.0.0", port=9000)
    server.seed_jobs(count=20)
    try:
        server.run()
    except KeyboardInterrupt:
        print("\nMaster shutting down.")


if __name__ == "__main__":
    main()
