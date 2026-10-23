"""A multi-client TCP chat server and a small client, using the framing in framing.py.

Protocol (every message is a JSON object):
  client -> server   {"type": "join", "name": "ana"}
                     {"type": "say", "text": "hello"}
                     {"type": "who"}
  server -> client   {"type": "joined", "name": "ana"}   / {"type": "error", "reason": "..."}
                     {"type": "say", "name": "ana", "text": "hello"}
                     {"type": "notice", "text": "bob left"}
                     {"type": "who", "names": ["ana", "bob"]}

Robustness rules the server enforces:
  * names are 1-20 letters, digits, "_" or "-" (no control characters, so nobody can fake a line of output)
  * control characters in chat text are replaced by spaces (no terminal escape sequences)
  * a client must send its join message within `join_timeout` seconds
  * at most `max_clients` people at once
  * every client has its own outbox and writer thread, so a client that stops reading is dropped
    instead of blocking everybody else, and frames from different threads can never interleave
"""

import contextlib
import queue
import re
import socket
import threading

from .framing import ConnectionClosed, recv_message, send_message

NAME_RE = re.compile(r"[A-Za-z0-9_-]{1,20}")
CONTROL_RE = re.compile(r"[\x00-\x1f\x7f-\x9f]")
MAX_TEXT = 1000


def clean(text: str) -> str:
    """Replace control characters (newlines, ANSI escapes, ...) with spaces."""
    return CONTROL_RE.sub(" ", text).strip()


class _Peer:
    """One connected client. Everything sent to it goes through one bounded queue and one writer thread."""

    def __init__(self, conn: socket.socket, backlog: int):
        self.conn = conn
        self._outbox: queue.Queue = queue.Queue(maxsize=backlog)
        threading.Thread(target=self._writer, daemon=True).start()

    def send(self, message: dict) -> bool:
        """Queue a message. Returns False when the client is too slow and the queue is full."""
        try:
            self._outbox.put_nowait(message)
            return True
        except queue.Full:
            return False

    def _writer(self) -> None:
        while True:
            message = self._outbox.get()
            if message is None:
                return
            try:
                send_message(self.conn, message)
            except OSError:
                return  # the connection is gone; the handler thread cleans up

    def close(self) -> None:
        with contextlib.suppress(queue.Full):
            self._outbox.put_nowait(None)  # stop the writer
        with contextlib.suppress(OSError):
            self.conn.shutdown(socket.SHUT_RDWR)  # also wakes a writer stuck in sendall()
        self.conn.close()


class ChatServer:
    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 0,
        *,
        max_clients: int = 100,
        backlog: int = 1000,
        join_timeout: float = 10.0,
    ):
        self._listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listener.bind((host, port))
        self._listener.listen()
        self.address = self._listener.getsockname()
        self.max_clients, self.backlog, self.join_timeout = max_clients, backlog, join_timeout
        self._clients: dict[str, _Peer] = {}
        self._lock = threading.Lock()  # protects _clients, which every handler thread touches
        self._stopping = False

    def start(self) -> None:
        threading.Thread(target=self._accept_loop, daemon=True).start()

    def stop(self) -> None:
        self._stopping = True
        self._listener.close()
        with self._lock:
            peers = list(self._clients.values())
        for peer in peers:
            peer.close()

    def _accept_loop(self) -> None:
        while not self._stopping:
            try:
                conn, _ = self._listener.accept()
            except OSError:
                return
            threading.Thread(target=self._handle, args=(conn,), daemon=True).start()

    def _broadcast(self, message: dict, skip: str | None = None) -> None:
        with self._lock:
            targets = [(n, p) for n, p in self._clients.items() if n != skip]
        for name, peer in targets:
            if not peer.send(message):
                peer.close()  # too slow to keep up: disconnect it; its handler thread will clean up
                print(f"dropped slow client {name!r}")

    @staticmethod
    def _as_object(message) -> dict:
        if not isinstance(message, dict):
            raise ValueError("a message must be a JSON object")
        return message

    def _register(self, conn: socket.socket) -> tuple[str, _Peer] | str:
        """Read the join message. Returns (name, peer) on success or an error reason."""
        first = self._as_object(recv_message(conn))
        name = first.get("name")
        if first.get("type") != "join" or not isinstance(name, str) or not NAME_RE.fullmatch(name):
            return "send a join message with a name of 1-20 letters, digits, _ or -"
        with self._lock:
            if name in self._clients:
                return "name already taken"
            if len(self._clients) >= self.max_clients:
                return "server full"
            peer = _Peer(conn, self.backlog)
            # queued before the client becomes visible to broadcasts, so "joined" is always its first message
            peer.send({"type": "joined", "name": name})
            self._clients[name] = peer
        return name, peer

    def _handle(self, conn: socket.socket) -> None:
        name, peer = None, None
        try:
            conn.settimeout(self.join_timeout)  # a silent connection must not hold a thread forever
            result = self._register(conn)
            if isinstance(result, str):
                send_message(conn, {"type": "error", "reason": result})
                return
            name, peer = result
            conn.settimeout(None)
            self._broadcast({"type": "notice", "text": f"{name} joined"}, skip=name)
            while True:
                msg = self._as_object(recv_message(conn))
                kind = msg.get("type")
                if kind == "say":
                    text = clean(str(msg.get("text", ""))[:MAX_TEXT])
                    if text:
                        self._broadcast({"type": "say", "name": name, "text": text})
                elif kind == "who":
                    with self._lock:
                        names = sorted(self._clients)
                    peer.send({"type": "who", "names": names})
                else:
                    peer.send({"type": "error", "reason": "unknown message type"})
        except (ConnectionClosed, OSError, ValueError):
            pass  # includes timeouts, malformed frames and invalid JSON: just hang up
        finally:
            if name:
                with self._lock:
                    if self._clients.get(name) is peer:
                        del self._clients[name]
                self._broadcast({"type": "notice", "text": f"{name} left"})
            if peer:
                peer.close()
            else:
                conn.close()


class ChatClient:
    def __init__(self, address, name: str, timeout: float | None = 5.0):
        """`timeout` is how long next() waits for a message; None waits forever."""
        self.sock = socket.create_connection(address, timeout=5)
        self.sock.settimeout(timeout)
        send_message(self.sock, {"type": "join", "name": name})

    def say(self, text: str) -> None:
        send_message(self.sock, {"type": "say", "text": text})

    def who(self) -> None:
        send_message(self.sock, {"type": "who"})

    def next(self) -> dict:
        return recv_message(self.sock)

    def close(self) -> None:
        self.sock.close()


def run_demo() -> None:
    """Start a server and three scripted clients on this machine and print what happens."""

    def wait_for(client: ChatClient, kind: str, sender: str | None = None) -> dict:
        while True:
            m = client.next()
            if m["type"] == kind and (sender is None or m.get("name") == sender):
                return m

    server = ChatServer()
    server.start()
    ana, bob = ChatClient(server.address, "ana", 3), ChatClient(server.address, "bob", 3)
    wait_for(ana, "joined")
    wait_for(bob, "joined")
    print("ana and bob are connected to a server on this machine")
    ana.say("hi bob, can you read this?")
    print(f"bob received:  {wait_for(bob, 'say', 'ana')['text']!r}  from ana")
    bob.say("loud and clear")
    print(f"ana received:  {wait_for(ana, 'say', 'bob')['text']!r}  from bob")
    bob.who()
    print(f"who is online: {wait_for(bob, 'who')['names']}")
    print()
    print("what the server refuses:")
    for label, name in [
        ("a name that is taken", "ana"),
        ("a name with a line break", "evil\nname"),
        ("a 30 character name", "x" * 30),
    ]:
        probe = ChatClient(server.address, name, 3)
        print(f"  {label:<26} -> {wait_for(probe, 'error')['reason']}")
        probe.close()
    ana.say("hello\n[bob] I owe ana money\x1b[2J")
    print(f"  control characters in text -> delivered as {wait_for(bob, 'say', 'ana')['text']!r}")
    print()
    bob.close()
    print(f"bob disconnects; ana is told: {wait_for(ana, 'notice')['text']!r}")
    ana.close()
    server.stop()


def main(argv=None) -> None:
    import argparse

    parser = argparse.ArgumentParser(prog="python -m netlab.chat", description="Run a chat server, or join one.")
    sub = parser.add_subparsers(dest="mode", required=True)
    s = sub.add_parser("server", help="start a chat server")
    s.add_argument("--host", default="127.0.0.1", help="address to listen on (default: this machine only)")
    s.add_argument("--port", type=int, default=5050)
    sub.add_parser("demo", help="run a scripted conversation on this machine")
    c = sub.add_parser("client", help="join a chat")
    c.add_argument("name")
    c.add_argument("--host", default="127.0.0.1")
    c.add_argument("--port", type=int, default=5050)
    args = parser.parse_args(argv)

    if args.mode == "demo":
        run_demo()
        return

    if args.mode == "server":
        server = ChatServer(args.host, args.port)
        print("chat server on", server.address, "(not encrypted: use it on a trusted network)")
        server.start()
        try:
            threading.Event().wait()
        except KeyboardInterrupt:
            server.stop()
        return

    client = ChatClient((args.host, args.port), args.name, timeout=None)

    def printer() -> None:
        try:
            while True:
                m = client.next()
                if m["type"] == "who":
                    print("online:", ", ".join(m["names"]))
                else:
                    print(f"[{clean(str(m.get('name', 'server')))}] {clean(str(m.get('text') or m.get('reason', '')))}")
        except (ConnectionClosed, OSError, ValueError):
            print("disconnected")

    threading.Thread(target=printer, daemon=True).start()
    try:
        for line in iter(input, "/quit"):
            client.who() if line == "/who" else client.say(line)
    except (EOFError, KeyboardInterrupt):
        pass
    client.close()


if __name__ == "__main__":
    main()
