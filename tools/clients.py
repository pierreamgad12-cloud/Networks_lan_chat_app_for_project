"""
clients.py - Small asyncio clients for BOTH protocols, used by the tests and benchmarks.
(Real users use the browser UI in client/index.html.)
"""
import asyncio
import base64
import json
import os
import subprocess
import sys
import time
import uuid

from server import ws

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


# ---------------------------------------------------------------- plain HTTP
async def http_json(host, port, method, path, obj=None, token=None):
    """One-shot HTTP request (Connection: close). Returns (status, parsed_json)."""
    reader, writer = await asyncio.open_connection(host, port)
    body = json.dumps(obj).encode() if obj is not None else b""
    auth = f"Authorization: Bearer {token}\r\n" if token else ""
    writer.write((f"{method} {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n{auth}"
                  f"Content-Type: application/json\r\nContent-Length: {len(body)}\r\n\r\n").encode() + body)
    await writer.drain()
    raw = await reader.read()
    writer.close()
    head, _, payload = raw.partition(b"\r\n\r\n")
    status = int(head.split(b" ", 2)[1])
    return status, (json.loads(payload) if payload else None)


async def register(host, port, username, password="secret"):
    status, data = await http_json(host, port, "POST", "/api/register", {"username": username, "password": password})
    if status != 200:                                    # already exists -> log in instead
        status, data = await http_json(host, port, "POST", "/api/login", {"username": username, "password": password})
    return data["token"]


class KeepAliveHttp:
    """Persistent HTTP connection used by the SSE client to POST frames."""

    def __init__(self, host, port, token):
        self.host, self.port, self.token = host, port, token
        self.reader = self.writer = None

    async def post(self, frame):
        if self.writer is None:
            self.reader, self.writer = await asyncio.open_connection(self.host, self.port)
        body = json.dumps(frame).encode()
        self.writer.write((f"POST /api/frame HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {self.token}\r\n"
                           f"Content-Length: {len(body)}\r\n\r\n").encode() + body)
        await self.writer.drain()
        head = await self.reader.readuntil(b"\r\n\r\n")
        n = int([l for l in head.decode().split("\r\n") if l.lower().startswith("content-length")][0].split(":")[1])
        return json.loads(await self.reader.readexactly(n))

    def close(self):
        if self.writer:
            self.writer.close()


# -------------------------------------------------------------- WebSocket
class WSClient:
    """Frames received from the server land in `self.inbox` (an asyncio.Queue)."""

    def __init__(self, host, port, token, last_seq=0):
        self.host, self.port, self.token, self.last_seq = host, port, token, last_seq
        self.inbox = asyncio.Queue()
        self.proto = "ws"

    async def connect(self):
        self.reader, self.writer = await asyncio.open_connection(self.host, self.port)
        key = base64.b64encode(os.urandom(16)).decode()
        self.writer.write((f"GET /ws HTTP/1.1\r\nHost: {self.host}\r\nUpgrade: websocket\r\n"
                           f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n").encode())
        await self.writer.drain()
        head = await self.reader.readuntil(b"\r\n\r\n")
        assert b" 101 " in head.split(b"\r\n")[0], head
        assert ws.accept_key(key).encode() in head, "bad Sec-WebSocket-Accept"
        self.task = asyncio.create_task(self._read_loop())
        await self._raw_send({"t": "hello", "token": self.token, "last_seq": self.last_seq})
        return self

    async def _raw_send(self, obj):
        self.writer.write(ws.encode_frame(ws.OP_TEXT, json.dumps(obj).encode(), os.urandom(4)))
        await self.writer.drain()

    send = _raw_send

    async def _read_loop(self):
        try:
            while True:
                op, payload = await ws.read_frame(self.reader)
                if op == ws.OP_TEXT:
                    self.inbox.put_nowait(json.loads(payload))
                elif op == ws.OP_PING:
                    self.writer.write(ws.encode_frame(ws.OP_PONG, payload, os.urandom(4)))
                elif op == ws.OP_CLOSE:
                    break
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        self.inbox.put_nowait(None)                       # sentinel: connection closed

    def kill(self):
        """Abruptly drop the TCP connection (like switching a phone to airplane mode)."""
        self.task.cancel()
        self.writer.transport.abort()

    async def close(self):
        try:
            self.writer.write(ws.encode_frame(ws.OP_CLOSE, b"", os.urandom(4)))
            await self.writer.drain()
        except ConnectionError:
            pass
        self.task.cancel()
        self.writer.close()


# -------------------------------------------------------------------- SSE
class SSEClient:
    def __init__(self, host, port, token, last_seq=0):
        self.host, self.port, self.token, self.last_seq = host, port, token, last_seq
        self.inbox = asyncio.Queue()
        self.http = KeepAliveHttp(host, port, token)
        self.proto = "sse"

    async def connect(self):
        self.reader, self.writer = await asyncio.open_connection(self.host, self.port)
        self.writer.write((f"GET /sse?token={self.token}&last_seq={self.last_seq} HTTP/1.1\r\n"
                           f"Host: {self.host}\r\nAccept: text/event-stream\r\n\r\n").encode())
        await self.writer.drain()
        head = await self.reader.readuntil(b"\r\n\r\n")
        assert b" 200 " in head.split(b"\r\n")[0], head
        self.task = asyncio.create_task(self._read_loop())
        return self

    async def _read_loop(self):
        try:
            while True:
                line = await self.reader.readline()
                if not line:
                    break
                if line.startswith(b"data: "):
                    self.inbox.put_nowait(json.loads(line[6:]))
        except ConnectionError:
            pass
        self.inbox.put_nowait(None)

    async def send(self, frame):
        reply = await self.http.post(frame)
        self.inbox.put_nowait(reply)                      # replies (acks) appear in the inbox, like WS
        return reply

    def kill(self):
        self.task.cancel()
        self.writer.transport.abort()
        self.http.close()

    async def close(self):
        self.task.cancel()
        self.writer.close()
        self.http.close()


async def open_client(proto, host, port, token, last_seq=0):
    cls = WSClient if proto == "ws" else SSEClient
    return await cls(host, port, token, last_seq).connect()


# ------------------------------------------------------------- helpers
async def wait_for(client, predicate, timeout=5.0):
    """Consume frames until predicate(frame) is true; return that frame."""
    async def loop():
        while True:
            frame = await client.inbox.get()
            if frame is None:
                raise ConnectionError("connection closed")
            if predicate(frame):
                return frame
    return await asyncio.wait_for(loop(), timeout)


async def drain_until_synced(client, timeout=5.0):
    """Collect every message replayed during (re)connect. Returns the list of messages."""
    got = []
    async def loop():
        while True:
            f = await client.inbox.get()
            if f is None:
                raise ConnectionError("closed")
            if f["t"] == "batch":
                got.extend(f["msgs"])
            elif f["t"] == "synced":
                return got
    return await asyncio.wait_for(loop(), timeout)


def new_cid():
    return uuid.uuid4().hex


class ServerProcess:
    """Starts `python -m server.main` as a child process (used by tests and benchmarks)."""

    def __init__(self, port, db=":memory:"):
        self.port, self.db = port, db
        self.proc = None

    def start(self):
        self.proc = subprocess.Popen([sys.executable, "-m", "server.main", "--port", str(self.port),
                                      "--db", self.db, "--host", "127.0.0.1"],
                                     cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        deadline = time.time() + 10
        import socket
        while time.time() < deadline:
            try:
                socket.create_connection(("127.0.0.1", self.port), timeout=0.2).close()
                return self
            except OSError:
                time.sleep(0.1)
        raise RuntimeError("server did not start")

    def stop(self):
        if self.proc:
            self.proc.terminate()
            try:
                self.proc.wait(5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
            self.proc = None

    def __enter__(self):
        return self.start()

    def __exit__(self, *a):
        self.stop()
