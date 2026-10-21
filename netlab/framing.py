"""Length-prefixed message framing for TCP.

TCP is a byte stream: one send() on one side can arrive as several recv() calls on the other,
or several sends can arrive glued together. So every message gets a 4-byte length in front
and the reader keeps reading until it has exactly that many bytes.
"""

import json
import socket
import struct

MAX_MESSAGE = 64 * 1024  # refuse absurd lengths so a bad peer cannot make us allocate gigabytes


class ConnectionClosed(Exception):
    pass


def recv_exact(sock: socket.socket, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionClosed("peer closed the connection")
        buf.extend(chunk)
    return bytes(buf)


def send_message(sock: socket.socket, message: dict) -> None:
    body = json.dumps(message).encode("utf-8")
    if len(body) > MAX_MESSAGE:
        raise ValueError("message too large")
    sock.sendall(struct.pack("!I", len(body)) + body)


def recv_message(sock: socket.socket) -> dict:
    (length,) = struct.unpack("!I", recv_exact(sock, 4))
    if length > MAX_MESSAGE:
        raise ValueError(f"declared length {length} exceeds limit")
    return json.loads(recv_exact(sock, length).decode("utf-8"))
