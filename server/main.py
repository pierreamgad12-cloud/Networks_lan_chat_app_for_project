"""
main.py - Entry point.

    python -m server.main                       # listen on 0.0.0.0:8080, DB file chat.db
    python -m server.main --port 9000 --db :memory:

Open  http://<laptop-ip>:8080/            on each phone (same Wi-Fi) for the chat UI
Open  http://<laptop-ip>:8080/dashboard   on the laptop for live server metrics
"""
import argparse
import asyncio
import os
import socket

from .core import Core
from .db import Database
from .httpd import HttpServer
from .metrics import Metrics

CLIENT_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "client")


def lan_ip():
    """Best-effort guess of the laptop's Wi-Fi address (no packet is actually sent)."""
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("10.255.255.255", 1))
        return s.getsockname()[0]
    except OSError:
        return "127.0.0.1"
    finally:
        s.close()


async def run(args):
    metrics = Metrics()
    core = Core(Database(args.db), metrics)
    app = HttpServer(core, metrics, CLIENT_DIR)
    server = await asyncio.start_server(app.handle, args.host, args.port, limit=2 ** 16, backlog=1024)
    ip = lan_ip()
    print(f"Chat server running  (database: {args.db})")
    print(f"  Phones   -> http://{ip}:{args.port}/")
    print(f"  Metrics  -> http://{ip}:{args.port}/dashboard")
    print("Press Ctrl+C to stop.")
    async with server:
        await server.serve_forever()


def main():
    p = argparse.ArgumentParser(description="Real-time chat server")
    p.add_argument("--host", default="0.0.0.0")
    p.add_argument("--port", type=int, default=8080)
    p.add_argument("--db", default="chat.db", help="SQLite file, or :memory: for no persistence")
    args = p.parse_args()
    try:
        asyncio.run(run(args))
    except KeyboardInterrupt:
        print("\nbye")


if __name__ == "__main__":
    main()
