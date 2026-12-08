"""
httpd.py - The network front-end: one asyncio TCP server that speaks

  Application-layer protocol #1  WebSocket (RFC 6455)     GET /ws
        full-duplex, one long-lived TCP connection, JSON text frames both ways.

  Application-layer protocol #2  HTTP/1.1 + Server-Sent Events (SSE)
        server -> client : GET /sse         (text/event-stream, pushed "data:" events)
        client -> server : POST /api/frame  (ordinary request/response, JSON body)

  plus plain HTTP for the web UI, login/registration and the metrics endpoint:
        GET /            chat UI              POST /api/register | /api/login
        GET /dashboard   monitoring UI        GET  /metrics   (JSON)

Everything is built on asyncio streams (TCP sockets), so thousands of idle
connections cost almost nothing, and a broken socket only raises an exception
inside its OWN handler task - it can never disturb the other clients.
"""
import asyncio
import json
import os
import traceback
from urllib.parse import parse_qs, urlsplit

from . import ws
from .core import Session

MAX_HEADER = 16 * 1024
MAX_BODY = 64 * 1024
KEEPALIVE_TIMEOUT = 75     # idle HTTP keep-alive connection is closed after this
WS_IDLE_TIMEOUT = 60       # no frame (not even a pong) for this long -> dead peer
WS_AUTH_TIMEOUT = 10       # a WebSocket must send "hello" within this time
PING_INTERVAL = 20         # server keep-alive ping on idle sockets

STATUS = {101: "Switching Protocols", 200: "OK", 400: "Bad Request", 401: "Unauthorized",
          404: "Not Found", 405: "Method Not Allowed", 413: "Payload Too Large"}


class BadRequest(Exception):
    def __init__(self, msg, status=400):
        super().__init__(msg)
        self.status = status


def http_response(status, body=b"", ctype="application/json; charset=utf-8"):
    head = (f"HTTP/1.1 {status} {STATUS[status]}\r\nContent-Type: {ctype}\r\n"
            f"Content-Length: {len(body)}\r\nCache-Control: no-store\r\n\r\n")
    return head.encode() + body


def json_response(status, obj):
    return http_response(status, json.dumps(obj, separators=(",", ":")).encode())


def dumps(obj):
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=False).encode()


class HttpServer:
    def __init__(self, core, metrics, client_dir):
        self.core, self.m, self.client_dir = core, metrics, client_dir

    # ------------------------------------------------------------------
    # One call of handle() per accepted TCP connection.
    # ------------------------------------------------------------------
    async def handle(self, reader, writer):
        peername = writer.get_extra_info("peername")
        peer = f"{peername[0]}:{peername[1]}" if peername else "?"
        self.m.inc("conn_opened")
        try:
            while True:                                   # HTTP keep-alive loop
                try:
                    req = await self._read_request(reader)
                except BadRequest as e:
                    writer.write(json_response(e.status, {"error": str(e)}))
                    await writer.drain()
                    break
                if req is None:
                    break
                method, path, query, headers, body = req
                self.m.inc("http_requests")
                self.m.inc("bytes_in", len(body))
                if path == "/ws":                         # protocol #1 takes over the socket
                    await self.serve_ws(reader, writer, headers, peer)
                    break
                if path == "/sse":                        # protocol #2 (server push half)
                    await self.serve_sse(reader, writer, query, peer)
                    break
                resp = self.route(method, path, query, headers, body)
                writer.write(resp)
                self.m.inc("bytes_out", len(resp))
                await writer.drain()
                if headers.get("connection", "").lower() == "close":
                    break
        except (ConnectionError, asyncio.IncompleteReadError, asyncio.TimeoutError, OSError):
            pass                                          # client vanished: normal life
        except Exception:                                 # a bug must not kill the server
            self.m.inc("errors")
            self.m.event("internal error in connection handler (see server log)")
            traceback.print_exc()
        finally:
            self.m.inc("conn_closed")
            try:
                writer.close()
            except Exception:
                pass

    async def _read_request(self, reader):
        try:
            head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), KEEPALIVE_TIMEOUT)
        except (asyncio.IncompleteReadError, asyncio.TimeoutError, ConnectionError):
            return None
        except asyncio.LimitOverrunError:
            raise BadRequest("headers too large", 413)
        if len(head) > MAX_HEADER:
            raise BadRequest("headers too large", 413)
        lines = head.decode("latin-1").split("\r\n")
        try:
            method, target, _version = lines[0].split(" ", 2)
        except ValueError:
            raise BadRequest("malformed request line")
        headers = {}
        for line in lines[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                headers[k.strip().lower()] = v.strip()
        try:
            n = int(headers.get("content-length", "0"))
        except ValueError:
            raise BadRequest("bad content-length")
        if n > MAX_BODY:
            raise BadRequest("body too large", 413)
        body = await reader.readexactly(n) if n else b""
        parts = urlsplit(target)
        return method, parts.path, parse_qs(parts.query), headers, body

    # ------------------------------------------------------------------
    # Plain HTTP routes
    # ------------------------------------------------------------------
    def route(self, method, path, query, headers, body):
        if method == "GET" and path in ("/", "/index.html"):
            return self._static("index.html")
        if method == "GET" and path == "/dashboard":
            return self._static("dashboard.html")
        if method == "GET" and path == "/metrics":
            return json_response(200, self.m.snapshot(self.core.gauges()))
        if path in ("/api/register", "/api/login"):
            if method != "POST":
                return json_response(405, {"error": "POST only"})
            try:
                data = json.loads(body or b"{}")
            except ValueError:
                return json_response(400, {"error": "invalid JSON"})
            fn = self.core.register if path == "/api/register" else self.core.login
            token, error = fn(data.get("username"), data.get("password"))
            if error:
                return json_response(401 if path == "/api/login" else 400, {"error": error})
            return json_response(200, {"token": token, "user": data["username"]})
        if path == "/api/frame":                          # SSE clients send frames here
            if method != "POST":
                return json_response(405, {"error": "POST only"})
            auth = headers.get("authorization", "")
            user = self.core.user_for_token(auth[7:] if auth.startswith("Bearer ") else "")
            if not user:
                return json_response(401, {"error": "invalid token"})
            try:
                frame = json.loads(body)
            except ValueError:
                return json_response(400, {"error": "invalid JSON"})
            return json_response(200, self.core.dispatch(user, frame) or {"t": "ok"})
        return json_response(404, {"error": "not found"})

    def _static(self, name):
        try:
            with open(os.path.join(self.client_dir, name), "rb") as f:
                return http_response(200, f.read(), "text/html; charset=utf-8")
        except OSError:
            return json_response(404, {"error": f"{name} missing"})

    # ------------------------------------------------------------------
    # Protocol #1: WebSocket
    # ------------------------------------------------------------------
    async def serve_ws(self, reader, writer, headers, peer):
        key = headers.get("sec-websocket-key")
        if "websocket" not in headers.get("upgrade", "").lower() or not key:
            writer.write(json_response(400, {"error": "WebSocket upgrade expected"}))
            await writer.drain()
            return
        writer.write(ws.handshake_response(key))
        await writer.drain()

        sess = Session("ws", peer, on_dead=writer.close)
        pump = asyncio.create_task(self._ws_pump(sess, writer))
        authed = False
        try:
            while True:
                timeout = WS_IDLE_TIMEOUT if authed else WS_AUTH_TIMEOUT
                opcode, payload = await asyncio.wait_for(ws.read_frame(reader), timeout)
                self.m.inc("bytes_in", len(payload))
                if opcode == ws.OP_CLOSE:
                    writer.write(ws.encode_frame(ws.OP_CLOSE, payload[:2]))
                    break
                if opcode == ws.OP_PING:
                    writer.write(ws.encode_frame(ws.OP_PONG, payload))
                    continue
                if opcode != ws.OP_TEXT:
                    continue                              # pongs / binary are ignored
                try:
                    frame = json.loads(payload)
                except ValueError:
                    sess.push({"t": "error", "msg": "invalid JSON"})
                    continue
                if not authed:
                    if (not isinstance(frame, dict) or frame.get("t") != "hello"
                            or not self.core.attach(sess, frame.get("token"), frame.get("last_seq"))):
                        sess.push({"t": "error", "msg": "authentication failed"})
                        await asyncio.sleep(0.05)         # let the error frame flush
                        break
                    authed = True
                    continue
                reply = self.core.dispatch(sess.user, frame)
                if reply:
                    sess.push(reply)
        except (asyncio.IncompleteReadError, ConnectionError, asyncio.TimeoutError,
                ws.ProtocolError, OSError):
            pass                                          # dropped / idle / garbage: just clean up
        finally:
            self.core.detach(sess)
            pump.cancel()

    async def _ws_pump(self, sess, writer):
        """Drains the session's outgoing queue onto the socket (and sends keep-alive pings)."""
        try:
            while True:
                try:
                    frame = await asyncio.wait_for(sess.queue.get(), PING_INTERVAL)
                except asyncio.TimeoutError:
                    writer.write(ws.encode_frame(ws.OP_PING))
                    await writer.drain()
                    continue
                out = bytearray()
                while True:                               # coalesce everything already queued
                    data = dumps(frame)
                    out += ws.encode_frame(ws.OP_TEXT, data)
                    self.m.inc("bytes_out", len(data))
                    if sess.queue.empty():
                        break
                    frame = sess.queue.get_nowait()
                writer.write(bytes(out))
                await writer.drain()
        except (ConnectionError, OSError):
            pass

    # ------------------------------------------------------------------
    # Protocol #2: HTTP + Server-Sent Events
    # ------------------------------------------------------------------
    async def serve_sse(self, reader, writer, query, peer):
        token = query.get("token", [""])[0]
        last_seq = query.get("last_seq", ["0"])[0]
        sess = Session("sse", peer, on_dead=writer.close)
        if not self.core.attach(sess, token, last_seq):
            writer.write(json_response(401, {"error": "invalid token"}))
            await writer.drain()
            return
        writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
                     b"Cache-Control: no-cache\r\nConnection: close\r\n"
                     b"X-Accel-Buffering: no\r\n\r\n")
        pump = asyncio.create_task(self._sse_pump(sess, writer))
        eof = asyncio.create_task(reader.read(1))         # returns b"" when the client disconnects
        try:
            await asyncio.wait({pump, eof}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            self.core.detach(sess)
            pump.cancel()
            eof.cancel()

    async def _sse_pump(self, sess, writer):
        """SSE wire format:   data: <json>\\n\\n    (a line starting with ':' is a comment/keep-alive)"""
        try:
            while True:
                try:
                    frame = await asyncio.wait_for(sess.queue.get(), PING_INTERVAL)
                except asyncio.TimeoutError:
                    writer.write(b": keep-alive\n\n")
                    await writer.drain()
                    continue
                out = bytearray()
                while True:
                    data = dumps(frame)
                    out += b"data: " + data + b"\n\n"
                    self.m.inc("bytes_out", len(data) + 8)
                    if sess.queue.empty():
                        break
                    frame = sess.queue.get_nowait()
                writer.write(bytes(out))
                await writer.drain()
        except (ConnectionError, OSError):
            pass
