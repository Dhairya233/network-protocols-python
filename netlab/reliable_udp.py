"""Reliable file transfer on top of UDP, using the Go-Back-N sliding-window protocol.

UDP can drop, duplicate, reorder or corrupt packets and tells nobody. This module adds, by hand,
what TCP does for you:  sequence numbers, a checksum, cumulative acknowledgements, a sender
window and a retransmission timer.

Packet:  | type 1B | seq 4B | length 2B | crc32 4B | payload |     (big-endian)
  DATA  = a chunk of the file          ACK = "I have everything before seq" (cumulative)
  FIN   = last numbered packet, tells the receiver the file is complete

Safety rules: packets from any other address than the peer are ignored, and the receiver refuses
transfers larger than `max_bytes`, so a stranger on the network can neither inject data nor make
the receiver store an unlimited amount of it.

Try it:  python -m netlab.reliable_udp demo --loss 0.2 --corrupt 0.1
"""

import argparse
import hashlib
import os
import random
import socket
import struct
import threading
import time
import zlib
from dataclasses import dataclass

DATA, ACK, FIN = 1, 2, 3
HEADER = struct.Struct("!BIH")  # type, seq, length; the CRC follows
CRC = struct.Struct("!I")
CHUNK = 1024


def pack(kind: int, seq: int, payload: bytes = b"") -> bytes:
    head = HEADER.pack(kind, seq, len(payload))
    crc = zlib.crc32(head + payload)
    return head + CRC.pack(crc) + payload


def unpack(raw: bytes):
    """Return (kind, seq, payload), or None if the packet is damaged or malformed."""
    size = HEADER.size + CRC.size
    if len(raw) < size:
        return None
    kind, seq, length = HEADER.unpack_from(raw)
    (crc,) = CRC.unpack_from(raw, HEADER.size)
    payload = raw[size:]
    if len(payload) != length or zlib.crc32(raw[: HEADER.size] + payload) != crc:
        return None
    if kind not in (DATA, ACK, FIN):
        return None
    return kind, seq, payload


class LossySocket:
    """Wraps a UDP socket and randomly drops or corrupts outgoing packets, to simulate a bad network."""

    def __init__(self, sock: socket.socket, loss: float = 0.0, corrupt: float = 0.0, seed: int | None = None):
        self.sock, self.loss, self.corrupt = sock, loss, corrupt
        self.rng = random.Random(seed)  # nosec B311 - simulating a bad network, not doing cryptography
        self.dropped = self.corrupted = 0

    def sendto(self, data: bytes, addr) -> None:
        if self.rng.random() < self.loss:
            self.dropped += 1
            return
        if data and self.rng.random() < self.corrupt:
            self.corrupted += 1
            i = self.rng.randrange(len(data))
            data = data[:i] + bytes([data[i] ^ 0xFF]) + data[i + 1 :]
        self.sock.sendto(data, addr)

    def __getattr__(self, name):  # recvfrom, settimeout, getsockname, close ...
        return getattr(self.sock, name)


@dataclass
class SendStats:
    packets: int
    transmissions: int  # includes retransmissions
    timeouts: int


class TransferFailed(Exception):
    pass


def send_data(sock, addr, data: bytes, window: int = 8, timeout: float = 0.05, max_timeouts: int = 300) -> SendStats:
    packets = [pack(DATA, i, data[o : o + CHUNK]) for i, o in enumerate(range(0, len(data), CHUNK))]
    packets.append(pack(FIN, len(packets)))
    peer = (socket.gethostbyname(addr[0]), addr[1])  # ACKs are only believed when they come from here
    base = nxt = 0
    transmissions = timeouts = consecutive = 0
    deadline = time.monotonic() + timeout
    while base < len(packets):
        while nxt < min(base + window, len(packets)):
            sock.sendto(packets[nxt], addr)
            transmissions += 1
            nxt += 1
        sock.settimeout(max(0.001, deadline - time.monotonic()))
        try:
            raw, source = sock.recvfrom(65535)
        except (TimeoutError, ConnectionResetError) as exc:
            if isinstance(exc, ConnectionResetError):
                # Windows reports an ICMP "port unreachable" (nobody is listening yet) as a reset error on the next
                # receive, where Linux just stays silent. Treat it the same way: wait out the timer, then resend.
                time.sleep(max(0.0, deadline - time.monotonic()))
            timeouts += 1
            consecutive += 1
            if consecutive > max_timeouts:
                raise TransferFailed("receiver stopped answering") from None
            for i in range(base, nxt):  # Go-Back-N: resend the whole window
                sock.sendto(packets[i], addr)
                transmissions += 1
            deadline = time.monotonic() + timeout
            continue
        parsed = unpack(raw)
        if source != peer:
            continue  # not from the receiver: ignore (a forged ACK could otherwise end the transfer early)
        if parsed and parsed[0] == ACK and parsed[1] > base:
            base = min(parsed[1], len(packets))
            consecutive = 0
            deadline = time.monotonic() + timeout
    return SendStats(len(packets), transmissions, timeouts)


def receive_data(
    sock, timeout: float = 5.0, linger: float = 0.3, expect_from=None, max_bytes: int = 256 * 1024 * 1024
) -> bytes:
    """Collect one transfer. After FIN it lingers briefly so a lost final ACK can be re-sent.

    The first valid packet fixes who the sender is, and packets from anyone else are ignored.
    Pass `expect_from=(host, port)` to pin the sender in advance instead of trusting the first packet.
    Raises TransferFailed if more than `max_bytes` arrive.
    """
    expected, chunks, received, finished_at, sender = 0, [], 0, None, expect_from
    while True:
        if finished_at is None:
            sock.settimeout(timeout)
        else:
            sock.settimeout(max(0.001, finished_at + linger - time.monotonic()))
        try:
            raw, peer = sock.recvfrom(65535)
        except ConnectionResetError:
            continue  # Windows: an ICMP "port unreachable" for an ACK we sent earlier. Not an error for a receiver
        except TimeoutError:
            if finished_at is None:
                raise TransferFailed("no data arrived") from None
            return b"".join(chunks)
        parsed = unpack(raw)
        if parsed is None:
            continue  # damaged: stay silent, the sender will time out and resend
        if sender is None:
            sender = peer
        elif peer != sender:
            continue  # somebody else: ignore
        kind, seq, payload = parsed
        if kind == DATA and seq == expected:
            received += len(payload)
            if received > max_bytes:
                raise TransferFailed(f"transfer is larger than the limit of {max_bytes} bytes")
            chunks.append(payload)
            expected += 1
        elif kind == FIN and seq == expected:
            expected += 1
            finished_at = time.monotonic()
        # Always answer with the next packet we want. Out-of-order packets get discarded.
        sock.sendto(pack(ACK, expected), peer)


# ---------------------------------------------------------------------------------------------
# Command line: a self-contained demo, and real send / receive between two machines
# ---------------------------------------------------------------------------------------------
def run_demo(
    size: int = 60_000, loss: float = 0.2, corrupt: float = 0.1, seed: int = 42, window: int = 8, timeout: float = 0.05
) -> dict:
    """Send random data through a simulated bad network on this machine and report what happened."""
    data = os.urandom(size)
    rx_raw = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    tx_raw = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    rx_raw.bind(("127.0.0.1", 0))
    tx_raw.bind(("127.0.0.1", 0))
    rx = LossySocket(rx_raw, loss, corrupt, seed + 1)
    tx = LossySocket(tx_raw, loss, corrupt, seed)
    box: dict = {}
    receiver = threading.Thread(target=lambda: box.update(data=receive_data(rx)))
    receiver.start()
    started = time.monotonic()
    stats = send_data(tx, rx_raw.getsockname(), data, window=window, timeout=timeout)
    receiver.join(30)
    elapsed = time.monotonic() - started
    rx_raw.close()
    tx_raw.close()
    got = box.get("data")
    return {
        "size": size,
        "loss": loss,
        "corrupt": corrupt,
        "seed": seed,
        "window": window,
        "timeout": timeout,
        "packets": stats.packets,
        "transmissions": stats.transmissions,
        "timeouts": stats.timeouts,
        "dropped": tx.dropped + rx.dropped,
        "corrupted": tx.corrupted + rx.corrupted,
        "seconds": elapsed,
        "sha256": hashlib.sha256(data).hexdigest(),
        "intact": got == data,
    }


def _print_demo(r: dict) -> None:
    print(
        f"Reliable UDP demo: {r['size']:,} bytes in {r['packets']} packets (window {r['window']}, "
        f"timeout {r['timeout'] * 1000:.0f} ms)"
    )
    print(f"Simulated network: {r['loss']:.0%} loss, {r['corrupt']:.0%} corruption (seed {r['seed']})")
    print(f"Finished in {r['seconds']:.2f} s")
    print(f"  packets needed ........ {r['packets']}")
    print(f"  transmissions ......... {r['transmissions']}  ({r['transmissions'] / r['packets']:.1f}x)")
    print(f"  timeouts .............. {r['timeouts']}")
    print(f"  dropped by network .... {r['dropped']}")
    print(f"  corrupted by network .. {r['corrupted']}")
    print(f"Integrity: {'OK, SHA-256 matches' if r['intact'] else 'FAILED, data differs'} ({r['sha256'][:16]}...)")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="python -m netlab.reliable_udp", description=__doc__.split("\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)
    d = sub.add_parser("demo", help="transfer random data over a simulated bad network and show the statistics")
    d.add_argument("--size", type=int, default=60_000, help="bytes to send")
    d.add_argument("--loss", type=float, default=0.2, help="chance (0-1) that a packet is dropped")
    d.add_argument("--corrupt", type=float, default=0.1, help="chance (0-1) that a packet is damaged")
    d.add_argument("--seed", type=int, default=42)
    d.add_argument("--window", type=int, default=8)
    r = sub.add_parser("receive", help="wait for a file and save it")
    r.add_argument("output")
    r.add_argument("--host", default="0.0.0.0")  # nosec B104 - receiving from another machine is the point
    r.add_argument("--port", type=int, default=6060)
    r.add_argument("--max-bytes", type=int, default=256 * 1024 * 1024)
    t = sub.add_parser("send", help="send a file to a waiting receiver")
    t.add_argument("file")
    t.add_argument("--host", default="127.0.0.1")
    t.add_argument("--port", type=int, default=6060)
    args = parser.parse_args(argv)

    if args.command == "demo":
        for name in ("loss", "corrupt"):
            if not 0 <= getattr(args, name) < 1:
                parser.error(f"--{name} must be at least 0 and below 1")
        result = run_demo(args.size, args.loss, args.corrupt, args.seed, args.window)
        _print_demo(result)
        return 0 if result["intact"] else 1
    if args.command == "receive":
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.bind((args.host, args.port))
            print(f"waiting for a file on {args.host}:{args.port} ...")
            data = receive_data(sock, timeout=60, max_bytes=args.max_bytes)
        with open(args.output, "wb") as f:
            f.write(data)
        print(f"saved {len(data):,} bytes to {args.output} (sha256 {hashlib.sha256(data).hexdigest()[:16]}...)")
        return 0
    with open(args.file, "rb") as f:
        payload = f.read()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("0.0.0.0", 0))  # nosec B104
        stats = send_data(sock, (args.host, args.port), payload)
    print(f"sent {len(payload):,} bytes in {stats.transmissions} transmissions ({stats.timeouts} timeouts)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
