# Security policy

## Reporting a problem

If you find a security problem in this project, please open an issue on this repository and describe it
without posting working exploit details or any secrets. I will read it and reply when I can. This is a
personal project, so there is no guaranteed response time.

## Scope

This is a learning project and I only support the latest commit on `main`. The protections I implemented
and the tests that prove them are listed in the README under **Security and robustness**.

## Known limitations (by design)

- **No encryption.** Chat messages and UDP file contents travel in plain text. Anyone on the network path can
  read or modify them (the CRC32 detects accidents, not attackers).
- **No authentication.** Chat names are not accounts, and the UDP receiver trusts the first valid sender
  unless `expect_from` is used.
- **No per-user rate limiting** in the chat server. I bound memory (bounded outboxes, 64 KB messages,
  a client limit), but a connected client can still send messages quickly.

Please do not expose the chat server to the internet. By default it listens on `127.0.0.1` only.
