import hashlib
import os
import random
import socket
import struct
import threading
import time
import zlib

import pytest

from netlab import chat, reliable_udp
from netlab.chat import ChatClient, ChatServer
from netlab.framing import MAX_MESSAGE, ConnectionClosed, recv_message, send_message
from netlab.reliable_udp import ACK, DATA, LossySocket, TransferFailed, pack, receive_data, send_data, unpack


# ---------- packet format ----------
def test_pack_unpack_roundtrip():
    assert unpack(pack(DATA, 7, b"hello")) == (DATA, 7, b"hello")
    assert unpack(pack(ACK, 0)) == (ACK, 0, b"")


def test_checksum_catches_any_single_flipped_byte():
    raw = pack(DATA, 3, b"payload bytes")
    for i in range(len(raw)):
        damaged = raw[:i] + bytes([raw[i] ^ 0x01]) + raw[i + 1 :]
        assert unpack(damaged) is None


def test_truncated_or_garbage_packets_are_rejected():
    assert unpack(b"") is None
    assert unpack(b"\x01\x02") is None
    assert unpack(os.urandom(64)) is None


# ---------- reliable transfer over a bad network ----------
def transfer(data, loss, corrupt, seed):
    rx_raw = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    rx_raw.bind(("127.0.0.1", 0))
    tx_raw = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    tx_raw.bind(("127.0.0.1", 0))
    rx = LossySocket(rx_raw, loss, corrupt, seed + 1)
    tx = LossySocket(tx_raw, loss, corrupt, seed)
    out = {}
    t = threading.Thread(target=lambda: out.setdefault("data", receive_data(rx)))
    t.start()
    stats = send_data(tx, rx_raw.getsockname(), data)
    t.join(10)
    rx_raw.close(), tx_raw.close()
    return out.get("data"), stats, tx, rx


@pytest.mark.parametrize("loss,corrupt", [(0.0, 0.0), (0.2, 0.0), (0.0, 0.1), (0.25, 0.1)])
def test_file_arrives_intact_despite_loss_and_corruption(loss, corrupt):
    data = os.urandom(60_000)
    got, stats, tx, rx = transfer(data, loss, corrupt, seed=42)
    assert hashlib.sha256(got).digest() == hashlib.sha256(data).digest()
    if loss or corrupt:
        assert stats.transmissions > stats.packets  # it really had to retransmit
        assert tx.dropped + rx.dropped + tx.corrupted + rx.corrupted > 0


def test_empty_and_tiny_files():
    for size in (0, 1, 1024, 1025):
        data = os.urandom(size)
        got, *_ = transfer(data, 0.1, 0.05, seed=size)
        assert got == data


# ---------- TCP chat ----------
@pytest.fixture
def server():
    s = ChatServer()
    s.start()
    yield s
    s.stop()


def expect(client, kind):
    while True:
        m = client.next()
        if m["type"] == kind:
            return m


def test_two_clients_chat(server):
    a, b = ChatClient(server.address, "ana"), ChatClient(server.address, "bob")
    assert expect(a, "joined")["name"] == "ana"
    assert expect(b, "joined")["name"] == "bob"
    a.say("hi bob")
    assert expect(b, "say") == {"type": "say", "name": "ana", "text": "hi bob"}
    b.who()
    assert expect(b, "who")["names"] == ["ana", "bob"]
    a.close(), b.close()


def test_duplicate_name_is_rejected(server):
    a = ChatClient(server.address, "ana")
    expect(a, "joined")
    dup = ChatClient(server.address, "ana")
    assert expect(dup, "error")["reason"] == "name already taken"
    a.close(), dup.close()


def test_leaving_is_announced(server):
    a, b = ChatClient(server.address, "ana"), ChatClient(server.address, "bob")
    expect(a, "joined"), expect(b, "joined")
    b.close()
    texts = []
    while "bob left" not in texts:  # the first notice is "bob joined"
        texts.append(expect(a, "notice")["text"])
    assert texts == ["bob joined", "bob left"]
    a.close()


def test_message_split_across_many_tcp_segments_is_reassembled(server):
    # Send one message one byte at a time: TCP gives no message boundaries, framing must cope.
    raw = socket.create_connection(server.address)
    body = b'{"type": "join", "name": "slow"}'
    wire = struct.pack("!I", len(body)) + body
    for i in range(len(wire)):
        raw.sendall(wire[i : i + 1])
    assert recv_message(raw)["type"] == "joined"
    raw.close()


def test_oversized_length_header_is_refused(server):
    raw = socket.create_connection(server.address)
    raw.sendall(struct.pack("!I", 2**31))  # claims a 2 GB message
    raw.settimeout(2)
    assert raw.recv(10) == b""  # server hung up instead of allocating memory
    raw.close()


# ---------- more chat behaviour ----------
def raw_join(address, name):
    sock = socket.create_connection(address, timeout=5)
    send_message(sock, {"type": "join", "name": name})
    return sock


def test_concurrent_senders_never_corrupt_frames(server):
    """Many threads talking at once: every client must receive every message, whole and in a valid frame."""
    names = [f"user{i}" for i in range(5)]
    clients = [ChatClient(server.address, n, timeout=10) for n in names]
    for c in clients:
        expect(c, "joined")
    per_client, errors, seen = 40, [], {n: 0 for n in names}

    def talk(c, n):
        for i in range(per_client):
            c.say(f"{n} says {i}")
            if i % 10 == 0:
                c.who()  # replies to who() are sent from a different thread than the broadcasts

    def listen(c, n):
        try:
            while seen[n] < per_client * len(names):
                if c.next()["type"] == "say":
                    seen[n] += 1
        except Exception as exc:  # noqa: BLE001 - the test records any failure
            errors.append((n, repr(exc)))

    threads = [threading.Thread(target=listen, args=(c, n)) for c, n in zip(clients, names, strict=True)]
    threads += [threading.Thread(target=talk, args=(c, n)) for c, n in zip(clients, names, strict=True)]
    [t.start() for t in threads]
    [t.join(30) for t in threads]
    assert errors == []
    assert all(count == per_client * len(names) for count in seen.values())
    [c.close() for c in clients]


def test_a_client_that_stops_reading_is_dropped_and_does_not_block_others():
    server = ChatServer(backlog=200)
    server.start()
    stop = threading.Event()
    who_replies = []

    def drain(client):
        try:
            while not stop.is_set():
                m = client.next()
                if m["type"] == "who":
                    who_replies.append(m["names"])
        except (OSError, ValueError, ConnectionClosed):
            pass  # closed at the end of the test

    try:
        stuck = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        stuck.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 2048)  # tiny buffer: it fills up quickly
        stuck.connect(server.address)
        send_message(stuck, {"type": "join", "name": "stuck"})  # joins, then never reads again
        talker = ChatClient(server.address, "talker", timeout=None)
        watcher = ChatClient(server.address, "watcher", timeout=None)
        for c in (talker, watcher):
            threading.Thread(target=drain, args=(c,), daemon=True).start()
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            for _ in range(50):
                talker.say("x" * 900)
            before = len(who_replies)
            watcher.who()
            while len(who_replies) == before and time.monotonic() < deadline:
                time.sleep(0.01)  # the server must keep answering even though one client is stuck
            assert len(who_replies) > before, "the server stopped answering the healthy clients"
            if "stuck" not in who_replies[-1]:
                break
        assert "stuck" not in who_replies[-1], "the stuck client should have been disconnected"
        assert {"talker", "watcher"} <= set(who_replies[-1])
        stuck.close()
    finally:
        stop.set()
        server.stop()


def test_bad_names_are_rejected(server):
    for bad in ["", "   ", "a" * 21, "ana\nbob", "\x1b[31mred", "bob smith", "../etc", None, 123]:
        raw = socket.create_connection(server.address, timeout=5)
        send_message(raw, {"type": "join", "name": bad})
        assert recv_message(raw)["type"] == "error", repr(bad)
        raw.close()


def test_control_characters_in_text_are_neutralised(server):
    a, b = ChatClient(server.address, "ana"), ChatClient(server.address, "bob")
    expect(a, "joined"), expect(b, "joined")
    a.say("hello\n[bob] I owe ana money\x1b[2J")
    text = expect(b, "say")["text"]
    assert "\n" not in text and "\x1b" not in text
    a.say("   ")  # empty after cleaning: ignored
    a.say("after")
    assert expect(b, "say")["text"] == "after"
    a.close(), b.close()


def test_garbage_that_is_not_a_json_object_is_handled_quietly(server):
    errors = []
    old, threading.excepthook = threading.excepthook, lambda args: errors.append(args.exc_value)
    try:
        for payload in (b"[1, 2, 3]", b'"just a string"', b"123", b"{not json", b"\xff\xfe\xfd"):
            raw = socket.create_connection(server.address, timeout=5)
            raw.sendall(struct.pack("!I", len(payload)) + payload)
            raw.settimeout(3)
            assert raw.recv(10) == b""  # the server hung up
            raw.close()
        # same after joining
        raw = raw_join(server.address, "ok")
        assert recv_message(raw)["type"] == "joined"
        raw.sendall(struct.pack("!I", 7) + b"[1,2,3]")
        raw.settimeout(3)
        while raw.recv(100):
            pass
        raw.close()
    finally:
        threading.excepthook = old
    assert errors == []  # no handler thread died with a traceback


def test_silent_connections_are_closed_after_the_join_timeout():
    server = ChatServer(join_timeout=0.3)
    server.start()
    raw = socket.create_connection(server.address, timeout=5)
    started = time.monotonic()
    assert raw.recv(10) == b""
    assert time.monotonic() - started < 3
    raw.close()
    server.stop()


def test_server_full_is_reported():
    server = ChatServer(max_clients=2)
    server.start()
    a, b = ChatClient(server.address, "a"), ChatClient(server.address, "b")
    expect(a, "joined"), expect(b, "joined")
    c = ChatClient(server.address, "c")
    assert expect(c, "error")["reason"] == "server full"
    for x in (a, b, c):
        x.close()
    server.stop()


def test_unknown_message_types_get_an_error_not_a_crash(server):
    a = ChatClient(server.address, "ana")
    expect(a, "joined")
    send_message(a.sock, {"type": "explode"})
    assert expect(a, "error")["reason"] == "unknown message type"
    a.close()


def test_framing_refuses_oversized_outgoing_messages():
    left, right = socket.socketpair()
    with pytest.raises(ValueError):
        send_message(left, {"type": "say", "text": "x" * (MAX_MESSAGE + 1)})
    left.close(), right.close()


# ---------- reliable UDP: hostile network ----------
def test_parser_never_crashes_on_random_input():
    rng = random.Random(1)
    for _ in range(5000):
        noise = bytes(rng.randrange(256) for _ in range(rng.randrange(0, 40)))
        assert unpack(noise) is None  # no exception, and random bytes essentially never pass the checksum
    for kind in (0, 4, 255):  # unknown packet types are refused even with a correct checksum
        head = struct.pack("!BIH", kind, 0, 0)
        assert unpack(head + struct.pack("!I", zlib.crc32(head))) is None


def test_forged_acks_from_a_stranger_cannot_end_a_transfer_early():
    receiver = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    receiver.bind(("127.0.0.1", 0))  # a "receiver" that never answers
    sender = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sender.bind(("127.0.0.1", 0))
    rogue = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    stop = threading.Event()

    def forge():
        while not stop.is_set():
            rogue.sendto(pack(ACK, 10_000), sender.getsockname())  # "I received everything"
            time.sleep(0.005)

    forger = threading.Thread(target=forge, daemon=True)
    forger.start()
    with pytest.raises(TransferFailed):
        send_data(sender, receiver.getsockname(), os.urandom(5000), timeout=0.02, max_timeouts=10)
    stop.set()
    forger.join()
    for s in (receiver, sender, rogue):
        s.close()


def test_receiver_ignores_packets_from_other_addresses():
    rx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    rx.bind(("127.0.0.1", 0))
    tx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    tx.bind(("127.0.0.1", 0))
    rogue = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    rogue.bind(("127.0.0.1", 0))
    data = os.urandom(20_000)
    out = {}
    t = threading.Thread(target=lambda: out.setdefault("data", receive_data(rx, expect_from=tx.getsockname())))
    t.start()
    stop = threading.Event()

    def inject():
        while not stop.is_set():
            for seq in range(25):
                rogue.sendto(pack(DATA, seq, b"EVIL" * 200), rx.getsockname())
            time.sleep(0.001)

    injector = threading.Thread(target=inject, daemon=True)
    injector.start()
    send_data(tx, rx.getsockname(), data)
    t.join(10)
    stop.set()
    injector.join()  # stop the thread before its socket is closed
    assert out["data"] == data
    for s in (rx, tx, rogue):
        s.close()


def test_receiver_refuses_transfers_above_the_size_limit():
    rx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    rx.bind(("127.0.0.1", 0))
    tx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    tx.bind(("127.0.0.1", 0))
    failure = {}

    def receive():
        try:
            receive_data(rx, timeout=2, max_bytes=5000)
        except TransferFailed as exc:
            failure["reason"] = str(exc)

    t = threading.Thread(target=receive)
    t.start()
    with pytest.raises(TransferFailed):
        send_data(tx, rx.getsockname(), os.urandom(20_000), timeout=0.02, max_timeouts=10)
    t.join(5)
    assert "limit" in failure["reason"]
    rx.close(), tx.close()


def test_receiver_gives_up_when_nothing_arrives():
    rx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    rx.bind(("127.0.0.1", 0))
    with pytest.raises(TransferFailed):
        receive_data(rx, timeout=0.1)
    rx.close()


def test_sender_gives_up_when_the_receiver_is_silent():
    tx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    tx.bind(("127.0.0.1", 0))
    with pytest.raises(TransferFailed):
        send_data(tx, ("127.0.0.1", 9), b"hello", timeout=0.01, max_timeouts=5)
    tx.close()


def test_demo_command_reports_an_intact_transfer(capsys):
    assert reliable_udp.main(["demo", "--size", "20000", "--loss", "0.1", "--corrupt", "0.05", "--seed", "3"]) == 0
    out = capsys.readouterr().out
    assert "SHA-256 matches" in out and "transmissions" in out


def test_demo_rejects_impossible_probabilities():
    with pytest.raises(SystemExit):
        reliable_udp.main(["demo", "--loss", "1.5"])


def test_send_and_receive_commands_move_a_real_file(tmp_path):
    source, target = tmp_path / "in.bin", tmp_path / "out.bin"
    source.write_bytes(os.urandom(10_000))
    probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    probe.bind(("127.0.0.1", 0))
    port = probe.getsockname()[1]
    probe.close()
    receive_args = ["receive", str(target), "--host", "127.0.0.1", "--port", str(port)]
    t = threading.Thread(target=reliable_udp.main, args=(receive_args,))
    t.start()
    time.sleep(0.3)
    assert reliable_udp.main(["send", str(source), "--host", "127.0.0.1", "--port", str(port)]) == 0
    t.join(10)
    assert target.read_bytes() == source.read_bytes()


def test_chat_command_line_client_sends_lines_and_prints_replies(server, monkeypatch, capsys):
    lines = iter(["/who", "hello everyone"])

    def fake_input(_prompt=""):
        try:
            return next(lines)
        except StopIteration:
            time.sleep(0.5)  # give the printer thread time to show the replies
            raise EOFError from None

    monkeypatch.setattr("builtins.input", fake_input)
    host, port = server.address
    chat.main(["client", "ana", "--host", host, "--port", str(port)])
    out = capsys.readouterr().out
    assert "online: ana" in out
    assert "[ana] hello everyone" in out


def test_chat_client_shows_the_server_error_for_a_taken_name(server, monkeypatch, capsys):
    first = ChatClient(server.address, "ana")
    expect(first, "joined")
    monkeypatch.setattr("builtins.input", lambda _="": (time.sleep(0.5), (_ for _ in ()).throw(EOFError()))[1])
    host, port = server.address
    chat.main(["client", "ana", "--host", host, "--port", str(port)])
    assert "name already taken" in capsys.readouterr().out
    first.close()


def test_joined_is_always_the_first_message_even_when_many_clients_join_at_once(server):
    clients = [ChatClient(server.address, f"c{i}") for i in range(25)]  # no waiting between joins
    for c in clients:
        assert c.next()["type"] == "joined"
    for c in clients:
        c.close()


def test_chat_demo_command_shows_what_the_server_accepts_and_refuses(capsys):
    chat.main(["demo"])
    out = capsys.readouterr().out
    assert "name already taken" in out
    assert "delivered as 'hello [bob] I owe ana money [2J'" in out
    assert "'bob left'" in out


class _UnreachableSocket:
    """Behaves like a Windows UDP socket whose peer is not listening: every receive reports a connection reset."""

    def __init__(self, events):
        self.events = list(events)

    def sendto(self, data, addr):
        return len(data)

    def settimeout(self, value):
        pass

    def recvfrom(self, size):
        event = self.events.pop(0)
        raise event


def test_an_unreachable_peer_is_treated_like_a_timeout_on_every_platform():
    """Windows raises ConnectionResetError (an ICMP port-unreachable) where Linux just times out. The sender must
    keep trying and then fail cleanly with TransferFailed, never leak the raw OS error."""
    sock = _UnreachableSocket([ConnectionResetError()] * 10)
    with pytest.raises(TransferFailed, match="stopped answering"):
        send_data(sock, ("127.0.0.1", 9), b"hello", timeout=0.01, max_timeouts=3)


def test_a_reset_from_a_departed_sender_does_not_break_the_receiver():
    sock = _UnreachableSocket([ConnectionResetError(), ConnectionResetError(), TimeoutError()])
    with pytest.raises(TransferFailed, match="no data arrived"):
        receive_data(sock, timeout=0.01)
