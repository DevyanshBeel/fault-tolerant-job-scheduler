"""
core/protocol.py

Defines the wire protocol between master and worker nodes.
All messages are length-prefixed JSON frames to handle TCP stream fragmentation.

Message type constants and payload schemas:

  REGISTER    -> { "type": "REGISTER", "worker_id": str }
  HEARTBEAT   -> { "type": "HEARTBEAT", "worker_id": str }
  REQUEST_JOB -> { "type": "REQUEST_JOB", "worker_id": str }
  JOB_ASSIGN  -> { "type": "JOB_ASSIGN",  "job_id": str, "payload": dict }
  NO_JOB      -> { "type": "NO_JOB" }
  JOB_RESULT  -> { "type": "JOB_RESULT",  "job_id": str, "worker_id": str,
                   "status": "SUCCESS"|"FAILURE", "result": any }
  ACK         -> { "type": "ACK" }
"""

import json
import socket
import struct

# 4-byte big-endian unsigned int header encodes payload length.
_HEADER_FORMAT = "!I"
_HEADER_SIZE = struct.calcsize(_HEADER_FORMAT)

# ---------------------------------------------------------------------------
# Message type sentinels
# ---------------------------------------------------------------------------
MSG_REGISTER    = "REGISTER"
MSG_HEARTBEAT   = "HEARTBEAT"
MSG_REQUEST_JOB = "REQUEST_JOB"
MSG_JOB_ASSIGN  = "JOB_ASSIGN"
MSG_NO_JOB      = "NO_JOB"
MSG_JOB_RESULT  = "JOB_RESULT"
MSG_ACK         = "ACK"


def send_message(sock: socket.socket, message: dict) -> None:
    """Serialize *message* to JSON and write it as a length-prefixed frame."""
    payload = json.dumps(message).encode("utf-8")
    header  = struct.pack(_HEADER_FORMAT, len(payload))
    sock.sendall(header + payload)


def recv_message(sock: socket.socket) -> dict:
    """
    Block until a complete length-prefixed frame arrives, then deserialize it.

    Raises ConnectionError if the socket closes before a full frame is read.
    """
    raw_header = _recv_exact(sock, _HEADER_SIZE)
    payload_length = struct.unpack(_HEADER_FORMAT, raw_header)[0]
    raw_payload = _recv_exact(sock, payload_length)
    return json.loads(raw_payload.decode("utf-8"))


def _recv_exact(sock: socket.socket, n: int) -> bytes:
    """Read exactly *n* bytes from *sock*, handling partial reads."""
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("Socket closed mid-frame.")
        buf.extend(chunk)
    return bytes(buf)
