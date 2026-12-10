# LAN Chat: Real-Time Client-Server Messaging (CSEN 503, Winter 2026)

**Students:** Pierre Amin (ID 64-9532, T-31), Mohamed Mostafa Hassan Mohamed (ID 65-33784, T-10) &nbsp;|&nbsp; **TA:** Dr. Tasneem

**Language:** Python 3 (standard library only) + HTML/JS &nbsp;|&nbsp; **Repo:** https://github.com/pierreamgad12-cloud/Networks_lan_chat_app_for_project

## 1. Overview and how to run
- **Architecture:** one laptop runs the server (`python -m server.main`); every phone is a client that opens `http://<laptop-ip>:8080/` in its browser (mobile-friendly web app). No dependencies to install.
- **Run:** `python -m server.main` prints the phone URL. Dashboard: `/dashboard`. Tests: `python -m tools.test_integration`. Benchmarks: `python -m tools.bench all`.
- **Code layout:** `server/db.py` (SQLite), `server/core.py` (chat logic, transport-independent), `server/httpd.py` + `server/ws.py` (both protocols), `server/metrics.py`, `client/index.html` (chat UI), `client/dashboard.html`, `tools/` (tests, benchmarks).

## 2. Design decisions per layer
**Network / Link layer**
- Laptop and phones join the **same Wi-Fi (WLAN, IEEE 802.11)**; devices get IPv4 addresses from the router's DHCP. The server binds `0.0.0.0` so it accepts connections on the Wi-Fi interface and prints its LAN IP for the phones.
- The phone reaches the laptop directly inside the subnet (ARP resolves IP to MAC, no routing needed). The laptop firewall must allow inbound TCP 8080, and the router must not enable "client isolation".

**Transport layer (TCP)**
- Everything uses **TCP** (reliable, ordered byte stream), via `asyncio` sockets: one event loop serves many simultaneous clients, and each connection has its own handler task and its own outgoing queue.
- TCP alone does not guarantee delivery when a *connection breaks*, so we add **application-level reliability**:
  - **No loss:** the client keeps every message in an *outbox* until the server's `ack` arrives, and re-sends the outbox after every reconnect.
  - **No duplication:** each message has a client-generated id (`cid`); the DB has `UNIQUE(sender, cid)`, so a re-sent message is stored once. Clients also keep messages in a map keyed by server `seq`, so a message seen twice (live + replay) is shown once.
  - **Instant sync after offline:** the server numbers messages with a global `seq`. On connect the client sends `last_seq`; the server replays everything newer *before* starting live delivery, in one synchronous step, so no message can fall in a gap.
  - **Closed sockets:** a dead connection raises an exception only inside its own handler; `finally` removes the session. Server ping every 20 s and a 60 s idle timeout remove half-open peers; a client whose queue overflows (2000 frames) is dropped and resyncs later, so a slow phone cannot stall others.

**Application layer: two protocols (same JSON message schema, different rules)**
- **Protocol 1: WebSocket (RFC 6455), implemented by hand in `ws.py`.** HTTP `Upgrade` handshake (`Sec-WebSocket-Accept = base64(SHA1(key + GUID))`), then masked client frames / unmasked server frames (opcode, length 7/16/64 bits, ping/pong/close). One persistent full-duplex TCP connection; first frame is `hello{token,last_seq}`; 2-6 bytes of framing per message.
- **Protocol 2: HTTP/1.1 + Server-Sent Events.** Downstream: `GET /sse` returns `text/event-stream`, pushing `data: <json>\n\n` events. Upstream: each message is a separate `POST /api/frame` with `Authorization: Bearer <token>`; the HTTP response carries the ack. Half-duplex, text-based, works through proxies, but each uplink message pays ~150 bytes of HTTP headers.
- **Message frames (JSON):** `send, join, leave, ping` (client to server); `ready, batch, synced, msg, ack, dir, groups, pong, error` (server to client). The browser can switch protocols at runtime (drop-down in the chat header); WS and SSE users can chat with each other.
- **UI:** distinct chat log per person/group, unread badges, online dots, per-message state ("sending", "delivered + round-trip ms"), automatic reconnect with back-off.

## 3. Additional functionality
1. **User registration + persistent storage (database).** `POST /api/register|/api/login`; passwords stored as salted PBKDF2-HMAC-SHA256 (100k iterations), login returns a random token (one per device). All messages are stored in SQLite (WAL mode), so the *full history is available from any device* (a new device logs in with `last_seq = 0`) and survives server restarts (tested).
2. **Group chat.** Anyone can create/join a group by name; a message to a group is delivered to all members' devices; non-members cannot post or receive; late joiners receive the group history. Groups use the same reliability path as direct messages.

## 4. Server monitoring
- `/metrics` (JSON) and `/dashboard` (auto-refresh every second): active connections (WS/SSE), users online, messages stored, **messages/s**, **bytes in/out per second**, total bytes, processing time (avg/p95), duplicates suppressed, errors, kicked slow clients, per-connection table (user, protocol, peer IP, age, queue length) and an event log.

## 5. Performance evaluation
Measured on the laptop (loopback, Python test clients, 300 messages per run; `python -m tools.bench all`). Loopback removes Wi-Fi effects, so it isolates **server + protocol cost**; the chat UI also shows live round-trip time over real Wi-Fi.

**(1) Latency: sender to recipient, end to end (includes DB write)**

| Protocol | mean | p50 | p95 | sender ack RTT |
|---|---|---|---|---|
| WebSocket | 0.34 ms | 0.29 ms | 0.52 ms | 0.31 ms |
| HTTP + SSE | 0.35 ms | 0.29 ms | 0.47 ms | 0.31 ms |

**(2) Protocol comparison: bytes the client sends per chat message (same message, "hello world")**

| Protocol | uplink bytes/message | persistent connections per client |
|---|---|---|
| WebSocket (masked frame) | 119 | 1 (full duplex) |
| HTTP POST + SSE | 275 (+156 B of HTTP headers) | 2 (SSE stream + POST keep-alive) |

**(3) Scalability: one sender, N group members, 40 messages each**

| Clients | mean latency to a receiver | time until all N have it | deliveries/s |
|---|---|---|---|
| 10 | 0.94 ms | 1.1 ms | 5 450 |
| 50 | 3.0 ms | 3.4 ms | 11 300 |
| 100 | 5.3 ms | 6.1 ms | 13 900 |
| 200 | 13.9 ms | 15.7 ms | 12 100 |

**(4) Additional-feature comparison: cost of persistence (SQLite vs in-memory only)**

| Storage | mean | p50 | p95 |
|---|---|---|---|
| In-memory (no persistence) | 0.25 ms | 0.23 ms | 0.35 ms |
| SQLite file (WAL) | 0.31 ms | 0.27 ms | 0.39 ms |

- **Analysis:** on a LAN, latency is dominated by the Wi-Fi hop (milliseconds), not by the server (sub-millisecond), so the two protocols feel identical to the user; WebSocket's advantage is **efficiency** (2.3x fewer uplink bytes, one connection, less battery). Latency grows roughly linearly with group size because the single-threaded event loop serialises fan-out, and throughput saturates near 12-14 k deliveries/s. Durability costs only ~0.06 ms per message, so storing every message is worth it.

## 6. Verification and limitations
- `tools/test_integration.py` (13 end-to-end tests, run for both protocols): multi-client bi-directional chat, offline sync without loss/duplication, duplicate-id suppression, group isolation, abrupt socket kill, cross-protocol chat, persistence across restart, metrics. Browser flows were tested with a headless browser (offline outbox, protocol switch).
- **Limitations:** plain HTTP/WS without TLS or end-to-end encryption (acceptable on a private LAN); single process (one CPU core); SQLite writes run on the event loop; the tokens never expire.
