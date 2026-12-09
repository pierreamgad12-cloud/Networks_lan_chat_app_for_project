"""
bench.py - Performance evaluation for the report.

    python -m tools.bench all            # everything (about 1-2 minutes)
    python -m tools.bench latency        # WebSocket vs HTTP+SSE
    python -m tools.bench scale          # 10 / 50 / 100 / 200 simultaneous clients
    python -m tools.bench storage        # SQLite file vs in-memory (persistence cost)

    # Against a REAL server on your Wi-Fi (run the server yourself first), from a second laptop:
    python -m tools.bench latency --host 192.168.1.20 --port 8080

All timings use time.perf_counter() on ONE machine (sender and receiver are in the same
process), so there is no clock-sync error. Results are also written to bench_results.json.
"""
import argparse
import asyncio
import json
import os
import statistics
import sys
import tempfile
import time

from server import ws
from .clients import ServerProcess, open_client, register, wait_for, drain_until_synced, new_cid

NOW = time.perf_counter


def stats(values_s):
    """seconds -> dict in milliseconds"""
    v = sorted(x * 1000 for x in values_s)
    return {"n": len(v), "mean_ms": round(statistics.mean(v), 2), "p50_ms": round(v[len(v) // 2], 2),
            "p95_ms": round(v[min(len(v) - 1, int(len(v) * 0.95))], 2), "max_ms": round(v[-1], 2)}


async def timed_wait(client, pred, timeout=10):
    frame = await wait_for(client, pred, timeout)
    return frame, NOW()


# ----------------------------------------------------------------- 1. latency
async def latency_run(host, port, proto, n, tag=""):
    ta, tb = await register(host, port, f"lat_a{tag}"), await register(host, port, f"lat_b{tag}")
    a, b = await open_client(proto, host, port, ta), await open_client(proto, host, port, tb)
    await drain_until_synced(a); await drain_until_synced(b)
    e2e, ack = [], []
    for i in range(n + 10):                                  # first 10 are warm-up
        cid, text = new_cid(), f"m{i}"
        t0 = NOW()
        wait_b = asyncio.create_task(timed_wait(b, lambda f, t=text: f["t"] == "msg" and f["text"] == t))
        wait_a = asyncio.create_task(timed_wait(a, lambda f, c=cid: f["t"] == "ack" and f["cid"] == c))
        await a.send({"t": "send", "cid": cid, "to_type": "user", "to": f"lat_b{tag}", "text": text})
        (_, tb_), (_, ta_) = await asyncio.gather(wait_b, wait_a)
        if i >= 10:
            e2e.append(tb_ - t0); ack.append(ta_ - t0)
    await a.close(); await b.close()
    return {"end_to_end": stats(e2e), "sender_ack_rtt": stats(ack)}


def uplink_bytes(proto, frame):
    """Bytes the client must put on the wire (application layer) to send one chat frame."""
    body = json.dumps(frame).encode()
    if proto == "ws":
        return len(ws.encode_frame(ws.OP_TEXT, body, b"abcd"))
    head = ("POST /api/frame HTTP/1.1\r\nHost: 192.168.1.20:8080\r\nAuthorization: Bearer " + "x" * 32 +
            "\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n" % len(body))
    return len(head) + len(body)


async def bench_latency(host, port, n):
    out = {}
    for proto in ("ws", "sse"):
        out[proto] = await latency_run(host, port, proto, n, tag=proto)
        sample = {"t": "send", "cid": "0" * 32, "to_type": "user", "to": "lat_b", "text": "hello world"}
        out[proto]["uplink_bytes_per_msg"] = uplink_bytes(proto, sample)
    return out


# ------------------------------------------------------------------ 2. scale
async def scale_run(host, port, n_clients, n_msgs):
    toks = [await register(host, port, f"sc{i}") for i in range(n_clients)]
    clients = [await open_client("ws", host, port, t) for t in toks]
    for c in clients:
        await drain_until_synced(c)
        await c.send({"t": "join", "group": "bench"})
    await asyncio.sleep(1.0 + n_clients * 0.01)              # let the group-membership broadcasts settle
    recv = {}                                                # text -> list of arrival times

    async def consume(c):
        while True:
            f = await c.inbox.get()
            if f is None:
                return
            if f["t"] == "msg" and f["text"].startswith("b"):
                recv.setdefault(f["text"], []).append(NOW())
    tasks = [asyncio.create_task(consume(c)) for c in clients]
    last_done, per_receiver = [], []
    t_start = NOW()
    for i in range(n_msgs):
        text = f"b{i}"
        t0 = NOW()
        await clients[0].send({"t": "send", "cid": new_cid(), "to_type": "group", "to": "bench", "text": text})
        while len(recv.get(text, [])) < n_clients:           # wait until EVERY client has it
            await asyncio.sleep(0.0005)
            if NOW() - t0 > 10:
                raise RuntimeError(f"message lost? {len(recv.get(text, []))}/{n_clients}")
        arr = recv[text]
        last_done.append(max(arr) - t0)
        per_receiver.extend(x - t0 for x in arr)
    total = NOW() - t_start
    for t in tasks:
        t.cancel()
    for c in clients:
        c.kill()
    return {"clients": n_clients, "messages": n_msgs,
            "fanout_complete": stats(last_done), "per_receiver": stats(per_receiver),
            "deliveries_per_sec": round(n_clients * n_msgs / total)}


async def bench_scale(host, port_base, sizes, n_msgs):
    out = []
    for n in sizes:
        with ServerProcess(port_base + n):                   # fresh server per size
            out.append(await scale_run(host, port_base + n, n, n_msgs))
    return out


# ---------------------------------------------------------------- 3. storage
async def bench_storage(host, port, n):
    out = {}
    for label, db in (("in_memory", ":memory:"), ("sqlite_file", os.path.join(tempfile.mkdtemp(), "b.db"))):
        with ServerProcess(port, db):
            out[label] = (await latency_run(host, port, "ws", n))["end_to_end"]
    return out


# ------------------------------------------------------------------- output
def md_latency(r):
    lines = ["| Protocol | end-to-end mean | p50 | p95 | max | sender ack RTT (mean) | uplink bytes/msg |",
             "|---|---|---|---|---|---|---|"]
    for proto, name in (("ws", "WebSocket"), ("sse", "HTTP + SSE")):
        e, a = r[proto]["end_to_end"], r[proto]["sender_ack_rtt"]
        lines.append(f"| {name} | {e['mean_ms']} ms | {e['p50_ms']} | {e['p95_ms']} | {e['max_ms']} | "
                     f"{a['mean_ms']} ms | {r[proto]['uplink_bytes_per_msg']} |")
    return "\n".join(lines)


def md_scale(rows):
    lines = ["| Clients | mean latency to a receiver | p95 | time until ALL clients have it (mean) | deliveries/s |",
             "|---|---|---|---|---|"]
    for r in rows:
        lines.append(f"| {r['clients']} | {r['per_receiver']['mean_ms']} ms | {r['per_receiver']['p95_ms']} | "
                     f"{r['fanout_complete']['mean_ms']} ms | {r['deliveries_per_sec']} |")
    return "\n".join(lines)


def md_storage(r):
    lines = ["| Storage | mean | p50 | p95 |", "|---|---|---|---|"]
    for k, name in (("in_memory", "No persistence (in-memory)"), ("sqlite_file", "SQLite file (WAL)")):
        lines.append(f"| {name} | {r[k]['mean_ms']} ms | {r[k]['p50_ms']} | {r[k]['p95_ms']} |")
    return "\n".join(lines)


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("what", choices=["latency", "scale", "storage", "all"])
    ap.add_argument("--host", default=None, help="benchmark an already-running server (latency only)")
    ap.add_argument("--port", type=int, default=18100)
    ap.add_argument("-n", type=int, default=300, help="messages per latency run")
    args = ap.parse_args()
    results = {}

    if args.what in ("latency", "all"):
        if args.host:
            results["latency"] = await bench_latency(args.host, args.port, args.n)
        else:
            with ServerProcess(args.port, os.path.join(tempfile.mkdtemp(), "l.db")):
                results["latency"] = await bench_latency("127.0.0.1", args.port, args.n)
        print("\n### Latency: WebSocket vs HTTP+SSE\n" + md_latency(results["latency"]))
    if args.what in ("scale", "all"):
        results["scale"] = await bench_scale("127.0.0.1", 19000, [10, 50, 100, 200], 40)
        print("\n### Scalability (group chat, one sender, N receivers)\n" + md_scale(results["scale"]))
    if args.what in ("storage", "all"):
        results["storage"] = await bench_storage("127.0.0.1", args.port + 1, args.n)
        print("\n### Cost of persistence (WebSocket)\n" + md_storage(results["storage"]))

    with open("bench_results.json", "w") as f:
        json.dump(results, f, indent=2)
    print("\n(raw numbers saved to bench_results.json)")


if __name__ == "__main__":
    asyncio.run(main())
