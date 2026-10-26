# netlab: networking from scratch

[![CI](https://github.com/Dhairya233/network-protocols-python/actions/workflows/ci.yml/badge.svg)](https://github.com/Dhairya233/network-protocols-python/actions/workflows/ci.yml)
[![CodeQL](https://github.com/Dhairya233/network-protocols-python/actions/workflows/codeql.yml/badge.svg)](https://github.com/Dhairya233/network-protocols-python/actions/workflows/codeql.yml)
[![Python](https://img.shields.io/badge/python-3.10%2B-3776AB?logo=python&logoColor=white)](https://www.python.org)
[![Dependencies](https://img.shields.io/badge/runtime%20dependencies-none-brightgreen)](pyproject.toml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

I built two networking projects directly on sockets, with **no networking libraries and no runtime dependencies**:

1. **Reliable file transfer over UDP** using the Go-Back-N sliding window protocol, which I proved out over a simulated network that drops and corrupts packets.
2. **A multi-client TCP chat server** with message framing, built to survive slow, silent and hostile clients.

<p align="center">
  <img src="docs/demo.svg" alt="Terminal recording: a UDP transfer over a lossy network, the chat demo, and the test run" width="838">
</p>

<p align="center"><sub>Recorded from the real commands by <code>python scripts/record_demo.py</code>. Numbers vary slightly from run to run.</sub></p>

<p align="center">
  <a href="docs/walkthrough.mp4"><img src="docs/video-thumbnail.png" alt="Video walkthrough: click to play" width="640"></a>
  <br><sub>Click to play my one-minute video walkthrough (with music and sound effects).</sub>
</p>


## Contents

- [Why I built it](#why-i-built-it)
- [Quick start](#quick-start)
- [Reliable UDP](#reliable-udp)
- [TCP chat](#tcp-chat)
- [Security and robustness](#security-and-robustness)
- [Testing](#testing)
- [Project structure](#project-structure)
- [Design decisions and what I learned](#design-decisions-and-what-i-learned)
- [Limitations](#limitations)

## Why I built it

Networking courses say that TCP gives reliability and ordering and that UDP gives neither. I wanted to build the reliability layer myself to see why each piece (sequence numbers, checksums, acknowledgements, timers, windows) is needed, and to find out what it takes to keep a threaded server healthy when clients misbehave.

## Quick start

Python 3.10 or newer. Nothing to install to run it (`pip install -r requirements.txt` is only for the development tools).

```bash
# UDP: send random data through a network that drops 20% and corrupts 10% of packets
python -m netlab.reliable_udp demo --loss 0.2 --corrupt 0.1

# Chat: a scripted conversation, showing what the server accepts and refuses
python -m netlab.chat demo

# Chat for real (three terminals)
python -m netlab.chat server
python -m netlab.chat client ana
python -m netlab.chat client bob          # type a message, /who to list people, /quit to leave

# Send a real file over UDP between two terminals or machines
python -m netlab.reliable_udp receive copy.bin --port 6060
python -m netlab.reliable_udp send photo.jpg --host 127.0.0.1 --port 6060
```

## Reliable UDP

In [`netlab/reliable_udp.py`](netlab/reliable_udp.py) I add, by hand, what TCP gives you for free.

**Packet format** (big-endian):

| Field | Size | Purpose |
| --- | --- | --- |
| type | 1 byte | `DATA`, `ACK` or `FIN` |
| seq | 4 bytes | sequence number, so the receiver can spot missing and out-of-order packets |
| length | 2 bytes | payload length, to detect truncation |
| crc32 | 4 bytes | checksum over the header and payload; damaged packets are silently discarded |
| payload | up to 1024 bytes | a chunk of the file |

**How it recovers** (Go-Back-N, window of 8 in the example):

```mermaid
sequenceDiagram
    participant S as Sender
    participant R as Receiver
    S->>R: DATA 0
    S->>R: DATA 1 (lost)
    S->>R: DATA 2
    R-->>S: ACK 1 (I have everything before 1)
    Note over R: DATA 2 arrived out of order, so it is discarded
    Note over S: timer expires, ACK 2 never came
    S->>R: DATA 1 (resend the whole window)
    S->>R: DATA 2
    R-->>S: ACK 2
    R-->>S: ACK 3
    S->>R: FIN 3
    R-->>S: ACK 4 (transfer complete)
```

- **Cumulative ACKs:** "I have everything before number N".
- **Sender window** (8 packets in flight) and a **retransmission timer**: on timeout the whole window is resent.
- **FIN packet** marks the end; the receiver lingers briefly so a lost final ACK can be answered again.
- **`LossySocket`** wraps a real UDP socket and randomly drops or corrupts outgoing packets, so the protocol can be tested on one machine.

## TCP chat

TCP is a byte stream with no message boundaries, so I send every message as a **4-byte length followed by JSON** ([`netlab/framing.py`](netlab/framing.py)). The reader loops until it has exactly that many bytes.

| Direction | Message | Meaning |
| --- | --- | --- |
| client → server | `{"type": "join", "name": "ana"}` | must be the first message |
| client → server | `{"type": "say", "text": "hello"}` | broadcast to everyone |
| client → server | `{"type": "who"}` | list who is online |
| server → client | `{"type": "joined", "name": "ana"}` | always the first message a client receives |
| server → client | `{"type": "say", "name": "ana", "text": "hello"}` | someone spoke |
| server → client | `{"type": "notice", "text": "bob left"}` | someone joined or left |
| server → client | `{"type": "who", "names": ["ana", "bob"]}` | reply to `who` |
| server → client | `{"type": "error", "reason": "..."}` | something was refused |

How the server stays healthy:

```mermaid
flowchart LR
    C1[Client A] <-->|frames| H1["handler thread A<br/>(reads and validates)"]
    C2[Client B] <-->|frames| H2["handler thread B"]
    H1 -->|broadcast| R[("shared client table<br/>guarded by one lock")]
    H2 --> R
    R -->|"put_nowait"| Q1["outbox A (bounded)"]
    R -->|"put_nowait"| Q2["outbox B (bounded)"]
    Q1 --> W1["writer thread A"] --> C1
    Q2 --> W2["writer thread B"] --> C2
    Q2 -. "queue full: client too slow, disconnect it" .-> X((dropped))
```

I give every client **one outbox and one writer thread**. That gives two guarantees: frames from different threads can never interleave on a socket, and a client that stops reading fills only its own queue and is disconnected instead of freezing everyone else's broadcasts.

## Security and robustness

I wrote an automated test for each row.

| Risk | Defence | Test |
| --- | --- | --- |
| A peer claims a 2 GB message to exhaust memory | Declared lengths above 64 KB are refused before anything is allocated | `test_oversized_length_header_is_refused` |
| Corrupted packets accepted as data | CRC32 over header and payload; every single flipped byte is caught | `test_checksum_catches_any_single_flipped_byte`, `test_parser_never_crashes_on_random_input` |
| A stranger sends forged ACKs to end a transfer early | The sender only believes packets from the receiver's address | `test_forged_acks_from_a_stranger_cannot_end_a_transfer_early` |
| A stranger injects data into a transfer | The receiver locks onto its sender (or a pinned `expect_from` address) | `test_receiver_ignores_packets_from_other_addresses` |
| A sender streams unlimited data | `max_bytes` limit (256 MiB by default) | `test_receiver_refuses_transfers_above_the_size_limit` |
| A client that never reads freezes the server | Per-client bounded outbox; slow clients are dropped | `test_a_client_that_stops_reading_is_dropped_and_does_not_block_others` |
| Two threads write one socket and corrupt frames | A single writer thread per client | `test_concurrent_senders_never_corrupt_frames` |
| Silent connections hold threads forever | A join timeout (10 s) and a client limit (100) | `test_silent_connections_are_closed_after_the_join_timeout`, `test_server_full_is_reported` |
| Spoofing output with names or text containing newlines or terminal escape codes | Names are `[A-Za-z0-9_-]{1,20}`; control characters in text become spaces | `test_bad_names_are_rejected`, `test_control_characters_in_text_are_neutralised` |
| Malformed JSON, non-object JSON, invalid UTF-8 | The connection is closed quietly and no thread dies with a traceback | `test_garbage_that_is_not_a_json_object_is_handled_quietly` |
| Broadcasts arriving before the join confirmation | `joined` is queued before the client becomes visible to broadcasts | `test_joined_is_always_the_first_message_even_when_many_clients_join_at_once` |
| Vulnerable dependencies and insecure code patterns | `pip-audit`, `bandit` and CodeQL run in CI | [CI workflow](.github/workflows/ci.yml) |

See [`SECURITY.md`](SECURITY.md) for the policy and the honest list of what is *not* protected (there is no encryption or authentication).

## Testing

```bash
pip install -r requirements.txt
python -m pytest                      # 37 tests, about 10 seconds
python -m pytest --cov                # coverage report (98%, CI requires at least 90%)
ruff check . && ruff format --check . # lint and formatting
bandit -r netlab                      # security linter
pip-audit -r requirements.txt         # known vulnerabilities in the dev tools
```

What is covered:

- A 60 KB random file is transferred with 0% loss, 20% loss, 10% corruption and 25% loss plus 10% corruption. The SHA-256 of the received file must equal the original, and the tests check that retransmissions really happened.
- Empty, 1-byte and chunk-boundary files; senders and receivers that give up when the other side is silent.
- The `demo`, `send` and `receive` commands, including a real file moved through them.
- Chat: two-client conversation, who-list, join and leave notices, duplicate names, 25 clients joining at once, five clients talking at the same time, a message sent **one byte at a time**, and the hostile cases in the table above.

## Project structure

```
netlab/
  framing.py        length-prefixed JSON framing for TCP
  chat.py           chat server (handler + writer threads), client and demo
  reliable_udp.py   Go-Back-N sender and receiver, LossySocket, demo/send/receive commands
tests/test_netlab.py
scripts/record_demo.py   regenerates docs/demo.svg from the real commands
docs/demo.svg
pyproject.toml           project metadata, pytest, coverage and ruff settings
.github/                 CI (Python 3.10, 3.12, 3.13), CodeQL, Dependabot
```

## Design decisions and what I learned

- **Why UDP needs its own reliability, and Go-Back-N versus Selective Repeat:** Go-Back-N is simple (the receiver keeps no buffer) but wastes bandwidth by resending good packets after a loss. The demo shows it: at 20% loss and 10% corruption it sends about four times the minimum number of packets.
- **A timeout must be longer than a round trip,** otherwise the sender resends packets that were never lost.
- **Why TCP needs framing:** a stream has no message boundaries, so the protocol must create them, and the length field must be checked before it is trusted.
- **Concurrency has to be designed, not hoped for.** My first version wrote to sockets from several threads and could block on one slow client. Writing the tests for those cases found real bugs (interleaved frames, a stalled broadcast, `joined` arriving after a notice, `null` accepted as the name "None"), which is why each now has a regression test.

- **Platforms differ.** Running my tests on Windows found a bug that Linux hides: sending UDP to a port where nobody listens makes the *next receive* raise `ConnectionResetError` on Windows (an ICMP "port unreachable"), while Linux stays silent. I now treat it as a timeout in the sender and ignore it in the receiver, and a stub-socket test reproduces it on every OS.

## Limitations

- Fixed retransmission timeout (real TCP adapts it to the measured round-trip time) and no congestion control.
- UDP transfers are not encrypted or authenticated. The receiver trusts the first valid sender unless you pass `expect_from`. The strict source-address check can also reject replies on multi-homed machines.
- One transfer at a time, tested over localhost.
- The chat is plain text with no accounts, history or per-user rate limit. Do not expose it to the internet.

## Development timeline

| Date | Milestone |
| --- | --- |
| 21 Oct 2026 | Message framing and reliable file transfer over UDP |
| 23 Oct 2026 | Multi-client TCP chat server and client |
| 24 Oct 2026 | Test suite |
| 26 Oct 2026 | Documentation, CI, security policy and demo recording |

## License

[MIT](LICENSE)
