"""
test_integration.py - End-to-end tests that map to the grading checklist.

    python -m tools.test_integration

Each test starts from a clean server and checks one requirement:
  1  multiple simultaneous clients, bi-directional exchange
  2  offline -> reconnect sync (no manual refresh), no loss, no duplication
  3  duplicate resend of the same message id is stored once
  4  group chat only reaches members
  5  one abruptly-closed socket does not disturb the others
  6  both protocols interoperate (WebSocket <-> SSE)
  7  persistence: history survives a server restart / new device login
  8  metrics endpoint reports live numbers
"""
import asyncio
import os
import tempfile
import traceback

from .clients import (ServerProcess, drain_until_synced, http_json, new_cid, open_client,
                      register, wait_for)

H, PORT = "127.0.0.1", 18080


async def say(client, to, text, cid=None, to_type="user"):
    cid = cid or new_cid()
    await client.send({"t": "send", "cid": cid, "to_type": to_type, "to": to, "text": text})
    return cid


def is_msg(text):
    return lambda f: f["t"] == "msg" and f["text"] == text


async def test_bidirectional_multi_client(proto):
    toks = {n: await register(H, PORT, n) for n in ("alice", "bob", "carol")}
    cl = {n: await open_client(proto, H, PORT, t) for n, t in toks.items()}
    for c in cl.values():
        await drain_until_synced(c)
    await say(cl["alice"], "bob", "hi bob")
    await say(cl["bob"], "alice", "hi alice")
    await say(cl["carol"], "alice", "hi from carol")
    await wait_for(cl["bob"], is_msg("hi bob"))
    await wait_for(cl["alice"], is_msg("hi alice"))
    await wait_for(cl["alice"], is_msg("hi from carol"))
    for c in cl.values():
        await c.close()


async def test_offline_sync_no_loss_no_dup(proto):
    ta, tb = await register(H, PORT, "alice"), await register(H, PORT, "bob")
    a = await open_client(proto, H, PORT, ta)
    await drain_until_synced(a)
    for i in range(25):                                   # bob is OFFLINE the whole time
        await say(a, "bob", f"offline-{i}")
    b = await open_client(proto, H, PORT, tb, last_seq=0)  # bob comes online
    msgs = await drain_until_synced(b)
    texts = [m["text"] for m in msgs]
    assert texts == [f"offline-{i}" for i in range(25)], texts
    last = msgs[-1]["seq"]
    await b.close()
    await say(a, "bob", "while-gone")
    b2 = await open_client(proto, H, PORT, tb, last_seq=last)   # reconnect with cursor
    msgs2 = await drain_until_synced(b2)
    assert [m["text"] for m in msgs2] == ["while-gone"], msgs2   # only the new one: no duplicates
    await a.close(); await b2.close()


async def test_duplicate_cid_stored_once(proto):
    ta, tb = await register(H, PORT, "alice"), await register(H, PORT, "bob")
    a = await open_client(proto, H, PORT, ta)
    await drain_until_synced(a)
    cid = new_cid()
    for _ in range(3):                                    # simulate retries after a lost ack
        await say(a, "bob", "once-only", cid=cid)
    acks = []
    while len(acks) < 3:
        acks.append(await wait_for(a, lambda f: f["t"] == "ack"))
    assert len({x["seq"] for x in acks}) == 1, acks
    assert [x["dup"] for x in acks] == [False, True, True]
    b = await open_client(proto, H, PORT, tb)
    msgs = await drain_until_synced(b)
    assert len(msgs) == 1, msgs
    await a.close(); await b.close()


async def test_group_chat(proto):
    toks = {n: await register(H, PORT, n) for n in ("alice", "bob", "carol")}
    cl = {n: await open_client(proto, H, PORT, t) for n, t in toks.items()}
    for c in cl.values():
        await drain_until_synced(c)
    await cl["alice"].send({"t": "join", "group": "team"})
    await cl["bob"].send({"t": "join", "group": "team"})
    await asyncio.sleep(0.2)
    await say(cl["alice"], "team", "hello team", to_type="group")
    await wait_for(cl["bob"], is_msg("hello team"))
    await wait_for(cl["alice"], is_msg("hello team"))
    # carol is not a member: she cannot post, and must not receive anything
    await cl["carol"].send({"t": "send", "cid": new_cid(), "to_type": "group", "to": "team", "text": "intruder"})
    err = await wait_for(cl["carol"], lambda f: f["t"] == "error")
    assert "join" in err["msg"]
    try:
        await wait_for(cl["carol"], is_msg("hello team"), timeout=0.4)
        raise AssertionError("non-member received group message")
    except asyncio.TimeoutError:
        pass
    # late joiner receives the history
    await cl["carol"].send({"t": "join", "group": "team"})
    hist = await wait_for(cl["carol"], lambda f: f["t"] == "batch")
    assert [m["text"] for m in hist["msgs"]] == ["hello team"]
    for c in cl.values():
        await c.close()


async def test_closed_socket_isolated(proto):
    toks = {n: await register(H, PORT, n) for n in ("alice", "bob", "carol")}
    cl = {n: await open_client(proto, H, PORT, t) for n, t in toks.items()}
    for c in cl.values():
        await drain_until_synced(c)
    cl["carol"].kill()                                    # abrupt TCP reset, no goodbye
    await asyncio.sleep(0.3)
    await say(cl["alice"], "carol", "to dead socket")     # must not crash anything
    await say(cl["alice"], "bob", "still alive?")
    await wait_for(cl["bob"], is_msg("still alive?"))
    _, m = await http_json(H, PORT, "GET", "/metrics")
    assert m["active_connections"]["total"] == 2, m["active_connections"]
    await cl["alice"].close(); await cl["bob"].close()


async def test_cross_protocol():
    ta, tb = await register(H, PORT, "alice"), await register(H, PORT, "bob")
    a = await open_client("ws", H, PORT, ta)
    b = await open_client("sse", H, PORT, tb)
    await drain_until_synced(a); await drain_until_synced(b)
    await say(a, "bob", "ws->sse")
    await wait_for(b, is_msg("ws->sse"))
    await say(b, "alice", "sse->ws")
    await wait_for(a, is_msg("sse->ws"))
    await a.close(); await b.close()


async def test_persistence_across_restart():
    dbfile = os.path.join(tempfile.mkdtemp(), "t.db")
    server = ServerProcess(PORT, dbfile).start()
    try:
        ta = await register(H, PORT, "alice"); await register(H, PORT, "bob")
        a = await open_client("ws", H, PORT, ta)
        await drain_until_synced(a)
        await say(a, "bob", "survives restart")
        await wait_for(a, lambda f: f["t"] == "ack")
        await a.close()
    finally:
        server.stop()
    server = ServerProcess(PORT, dbfile).start()
    try:
        tb = await register(H, PORT, "bob")               # falls back to login: account persisted
        b = await open_client("ws", H, PORT, tb, last_seq=0)   # "new device": full history
        msgs = await drain_until_synced(b)
        assert [m["text"] for m in msgs] == ["survives restart"]
        await b.close()
    finally:
        server.stop()


async def test_metrics():
    ta = await register(H, PORT, "alice"); await register(H, PORT, "bob")
    a = await open_client("ws", H, PORT, ta)
    await drain_until_synced(a)
    for i in range(5):
        await say(a, "bob", f"m{i}")
    await asyncio.sleep(0.2)
    _, m = await http_json(H, PORT, "GET", "/metrics")
    assert m["messages_total"] == 5 and m["active_connections"]["ws"] == 1 and m["users_online"] == 1, m
    await a.close()


# ----------------------------------------------------------------------
TESTS = [
    ("bi-directional, 3 clients (WebSocket)", lambda: test_bidirectional_multi_client("ws")),
    ("bi-directional, 3 clients (SSE)", lambda: test_bidirectional_multi_client("sse")),
    ("offline sync, no loss/dup (WebSocket)", lambda: test_offline_sync_no_loss_no_dup("ws")),
    ("offline sync, no loss/dup (SSE)", lambda: test_offline_sync_no_loss_no_dup("sse")),
    ("duplicate message id stored once (WebSocket)", lambda: test_duplicate_cid_stored_once("ws")),
    ("duplicate message id stored once (SSE)", lambda: test_duplicate_cid_stored_once("sse")),
    ("group chat (WebSocket)", lambda: test_group_chat("ws")),
    ("group chat (SSE)", lambda: test_group_chat("sse")),
    ("closed socket isolated (WebSocket)", lambda: test_closed_socket_isolated("ws")),
    ("closed socket isolated (SSE)", lambda: test_closed_socket_isolated("sse")),
    ("cross-protocol WS <-> SSE", test_cross_protocol),
    ("metrics endpoint", test_metrics),
]


async def main():
    failed = 0
    for name, factory in TESTS:
        with ServerProcess(PORT):                         # fresh in-memory server per test
            try:
                await asyncio.wait_for(factory(), 20)
                print(f"  PASS  {name}")
            except Exception:
                failed += 1
                print(f"  FAIL  {name}")
                traceback.print_exc()
    try:
        await test_persistence_across_restart()
        print("  PASS  persistence across server restart")
    except Exception:
        failed += 1
        print("  FAIL  persistence across server restart")
        traceback.print_exc()
    print("\nALL TESTS PASSED" if not failed else f"\n{failed} TEST(S) FAILED")
    raise SystemExit(1 if failed else 0)


if __name__ == "__main__":
    asyncio.run(main())
