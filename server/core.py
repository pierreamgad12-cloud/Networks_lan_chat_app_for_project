"""
core.py - Chat logic that is INDEPENDENT of the transport.

Both application-layer protocols (WebSocket and HTTP+SSE) call the very same
methods here, so the behaviour (ordering, dedup, groups, sync) is identical and
only the wire format / connection style differs.

Message schema (JSON). Frames are always objects with a type field "t".

Client -> server
  {"t":"hello","token":..,"last_seq":N}                  (WebSocket only: first frame)
  {"t":"send","cid":..,"to_type":"user|group","to":..,"text":..}
  {"t":"join","group":..}   /   {"t":"leave","group":..}
  {"t":"ping","ts":..}

Server -> client
  {"t":"ready","user":..,"server_seq":N}
  {"t":"batch","msgs":[...]}            missed messages replayed on (re)connect
  {"t":"synced","upto":N}               end of the replay
  {"t":"msg", seq, cid, from, to_type, to, text, ts}      live message
  {"t":"ack","cid":..,"seq":N,"dup":bool}                 message safely stored
  {"t":"dir","users":[{"n":..,"on":bool}]}                 directory + presence
  {"t":"groups","groups":[{"n":..,"m":count,"joined":bool}]}
  {"t":"pong","ts":..}   {"t":"error","cid":..,"msg":..}

Design for reliability
  * The DB assigns `seq` -> total order. Clients dedupe on `seq`.
  * Clients keep unacknowledged messages in an outbox and re-send them after a
    reconnect. Because the DB enforces UNIQUE(sender, cid), the resend is harmless.
    => at-least-once delivery from the client + idempotent server = exactly-once effect.
  * Live delivery goes through a per-connection bounded queue. If a client is so
    slow that its queue fills up, it is disconnected (it will resync from the DB
    when it reconnects) so one slow phone can never stall the server or other clients.
"""
import asyncio
import itertools
import re
import time
from collections import defaultdict
from time import perf_counter

NAME_RE = re.compile(r"^[A-Za-z0-9_\-]{1,32}$")
MAX_TEXT = 2000
MAX_QUEUE = 2000
BATCH_SIZE = 200


class Session:
    """One live connection (a WebSocket or an SSE stream) from one device."""
    _ids = itertools.count(1)

    def __init__(self, proto, peer, on_dead):
        self.id = next(Session._ids)
        self.proto = proto            # 'ws' or 'sse'
        self.peer = peer
        self.user = None
        self.queue = asyncio.Queue(maxsize=MAX_QUEUE)   # frames waiting to be written
        self.dead = False
        self.on_dead = on_dead        # closes the socket
        self.connected_at = time.time()

    def push(self, frame):
        """Non-blocking enqueue. Never raises, never waits."""
        if self.dead:
            return True
        try:
            self.queue.put_nowait(frame)
            return True
        except asyncio.QueueFull:
            self.dead = True
            self.on_dead()
            return False


class Core:
    def __init__(self, db, metrics):
        self.db = db
        self.m = metrics
        self.sessions = set()
        self.by_user = defaultdict(set)     # username -> its live sessions (multi-device)
        self._token_cache = {}

    # ------------------------------------------------------------ accounts
    def register(self, username, password):
        if not isinstance(username, str) or not NAME_RE.match(username):
            return None, "Username: 1-32 letters, digits, _ or -"
        if not isinstance(password, str) or len(password) < 4:
            return None, "Password must be at least 4 characters"
        if not self.db.create_user(username, password):
            return None, "Username already taken"
        self.m.event(f"registered user '{username}'")
        self._broadcast_dir()
        return self.db.new_token(username), None

    def login(self, username, password):
        if not isinstance(username, str) or not isinstance(password, str):
            return None, "Bad request"
        if not self.db.check_password(username, password):
            return None, "Wrong username or password"
        return self.db.new_token(username), None

    def user_for_token(self, token):
        if not isinstance(token, str):
            return None
        user = self._token_cache.get(token)
        if user is None:
            user = self.db.user_for_token(token)
            if user:
                self._token_cache[token] = user
        return user

    # ------------------------------------------------------------ sessions
    def attach(self, session, token, last_seq):
        """
        Authenticate a connection and bring it up to date. Everything below runs
        synchronously (no `await`), so no message can slip between the replay
        and the start of live delivery -> nothing lost, nothing duplicated.
        """
        user = self.user_for_token(token)
        if not user:
            return False
        try:
            last_seq = max(0, int(last_seq or 0))
        except (TypeError, ValueError):
            last_seq = 0
        session.user = user
        self.sessions.add(session)
        self.by_user[user].add(session)

        session.push({"t": "ready", "user": user, "server_seq": self.db.max_seq()})
        session.push(self._groups_frame(user))
        missed = self.db.messages_for(user, last_seq)
        for i in range(0, len(missed), BATCH_SIZE):
            session.push({"t": "batch", "msgs": missed[i:i + BATCH_SIZE]})
        session.push({"t": "synced", "upto": self.db.max_seq()})
        self.m.event(f"{session.proto.upper()} attach user='{user}' from {session.peer} "
                     f"(replayed {len(missed)} msgs since seq {last_seq})")
        self._broadcast_dir()
        return True

    def detach(self, session):
        self.sessions.discard(session)
        session.dead = True
        user = session.user
        if user:
            self.by_user[user].discard(session)
            if not self.by_user[user]:
                del self.by_user[user]
                self._broadcast_dir()
            self.m.event(f"{session.proto.upper()} detach user='{user}' from {session.peer}")

    # -------------------------------------------------------------- frames
    def dispatch(self, user, frame):
        """Handle one client frame. Returns the reply frame (or None)."""
        if not isinstance(frame, dict):
            return {"t": "error", "msg": "frame must be a JSON object"}
        kind = frame.get("t")
        if kind == "send":
            return self._send(user, frame)
        if kind == "join":
            return self._join(user, frame)
        if kind == "leave":
            return self._leave(user, frame)
        if kind == "ping":
            return {"t": "pong", "ts": frame.get("ts")}
        return {"t": "error", "msg": f"unknown frame type {kind!r}"}

    def _send(self, user, f):
        t0 = perf_counter()
        cid, to_type, to, text = f.get("cid"), f.get("to_type"), f.get("to"), f.get("text")

        def err(msg):
            self.m.inc("errors")
            return {"t": "error", "cid": cid, "msg": msg}

        if not isinstance(cid, str) or not (1 <= len(cid) <= 64):
            return err("bad cid")
        if not isinstance(text, str) or not text.strip() or len(text) > MAX_TEXT:
            return err(f"text must be 1..{MAX_TEXT} characters")
        if to_type == "user":
            if not isinstance(to, str) or not self.db.user_exists(to):
                return err("no such user")
        elif to_type == "group":
            if not isinstance(to, str) or not self.db.is_member(to, user):
                return err("join the group first")
        else:
            return err("to_type must be 'user' or 'group'")

        msg, is_new = self.db.add_message(user, cid, to_type, to, text)
        if is_new:
            self.m.inc("messages")
            self._deliver(msg)
        else:
            self.m.inc("duplicates")   # a retry of an already-stored message: ignored
        self.m.observe_processing(perf_counter() - t0)
        return {"t": "ack", "cid": cid, "seq": msg["seq"], "dup": not is_new}

    def _join(self, user, f):
        group = f.get("group")
        if not isinstance(group, str) or not NAME_RE.match(group):
            return {"t": "error", "msg": "group name: 1-32 letters, digits, _ or -"}
        if self.db.join_group(group, user):
            self.m.event(f"'{user}' joined group '{group}'")
            # Replay the group's earlier messages to all of this user's devices.
            history = self.db.group_messages(group)
            for s in list(self.by_user.get(user, ())):
                for i in range(0, len(history), BATCH_SIZE):
                    s.push({"t": "batch", "msgs": history[i:i + BATCH_SIZE]})
            self._broadcast_groups()
        return {"t": "ok", "group": group}

    def _leave(self, user, f):
        group = f.get("group")
        if isinstance(group, str) and self.db.leave_group(group, user):
            self._broadcast_groups()
        return {"t": "ok", "group": group}

    # ------------------------------------------------------------ fan-out
    def _deliver(self, msg):
        """Push a live message to every device of every recipient (and the sender)."""
        recipients = {msg["from"]}
        if msg["to_type"] == "user":
            recipients.add(msg["to"])
        else:
            recipients.update(self.db.members(msg["to"]))
        frame = {"t": "msg", **msg}
        for user in recipients:
            for s in list(self.by_user.get(user, ())):
                if not s.push(frame):
                    self.m.inc("kicked")
                    self.m.event(f"kicked slow client '{s.user}' ({s.peer}); it will resync on reconnect")

    def _dir_frame(self):
        return {"t": "dir", "users": [{"n": u, "on": u in self.by_user} for u in self.db.all_users()]}

    def _groups_frame(self, user):
        mine = self.db.groups_of(user)
        return {"t": "groups",
                "groups": [{"n": n, "m": c, "joined": n in mine} for n, c in self.db.groups_overview()]}

    def _broadcast_dir(self):
        frame = self._dir_frame()
        for s in list(self.sessions):
            s.push(frame)

    def _broadcast_groups(self):
        for s in list(self.sessions):
            s.push(self._groups_frame(s.user))

    # ------------------------------------------------------------ gauges
    def gauges(self):
        ws = sum(1 for s in self.sessions if s.proto == "ws")
        sse = sum(1 for s in self.sessions if s.proto == "sse")
        return {
            "active_connections": {"ws": ws, "sse": sse, "total": ws + sse},
            "users_online": len(self.by_user),
            "users_registered": self.db.count_users(),
            "sessions": [{"id": s.id, "user": s.user, "proto": s.proto, "peer": s.peer,
                          "age_s": round(time.time() - s.connected_at), "queued": s.queue.qsize()}
                         for s in sorted(self.sessions, key=lambda s: s.id)],
        }
