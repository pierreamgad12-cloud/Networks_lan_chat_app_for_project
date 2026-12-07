"""
db.py - Persistent storage (SQLite).

The database is the single source of truth for every message. This is what makes
the "no loss / no duplication / sync on reconnect" requirements easy:

  * Every accepted message gets a globally increasing sequence number `seq`
    (SQLite AUTOINCREMENT). Clients remember the highest `seq` they have seen and
    ask for "everything after seq N" when they reconnect.
  * A UNIQUE(sender, cid) constraint makes message insertion idempotent. `cid` is
    a client-generated unique id, so if a client re-sends a message because it
    never received the ack, the server recognises it and does NOT store it twice.

Only the standard library is used (sqlite3, hashlib, secrets).
"""
import hashlib
import hmac
import secrets
import sqlite3
import time

PBKDF2_ITERATIONS = 100_000  # password hashing cost

SCHEMA = """
CREATE TABLE IF NOT EXISTS users(
    username TEXT PRIMARY KEY,
    salt     BLOB NOT NULL,
    pw_hash  BLOB NOT NULL,
    created  REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS tokens(          -- one row per logged-in device
    token    TEXT PRIMARY KEY,
    username TEXT NOT NULL REFERENCES users(username)
);
CREATE TABLE IF NOT EXISTS chat_groups(
    name     TEXT PRIMARY KEY,
    created  REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS group_members(
    grp      TEXT NOT NULL,
    username TEXT NOT NULL,
    PRIMARY KEY (grp, username)
);
CREATE TABLE IF NOT EXISTS messages(
    seq      INTEGER PRIMARY KEY AUTOINCREMENT,   -- global ordering + sync cursor
    sender   TEXT NOT NULL,
    cid      TEXT NOT NULL,                       -- client message id (dedup key)
    to_type  TEXT NOT NULL,                       -- 'user' or 'group'
    to_name  TEXT NOT NULL,                       -- username or group name
    text     TEXT NOT NULL,
    ts       REAL NOT NULL,                       -- server receive time (epoch s)
    UNIQUE(sender, cid)
);
CREATE INDEX IF NOT EXISTS idx_messages_to ON messages(to_type, to_name, seq);
"""

_COLUMNS = "seq, cid, sender, to_type, to_name, text, ts"


def _row_to_msg(r):
    """Convert a DB row into the dict that goes over the wire."""
    return {"seq": r[0], "cid": r[1], "from": r[2], "to_type": r[3],
            "to": r[4], "text": r[5], "ts": r[6]}


class Database:
    def __init__(self, path=":memory:"):
        self.path = path
        # isolation_level=None -> autocommit: every statement is its own transaction.
        self.conn = sqlite3.connect(path, isolation_level=None, check_same_thread=False)
        if path != ":memory:":
            self.conn.execute("PRAGMA journal_mode=WAL")  # readers don't block writer
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.executescript(SCHEMA)

    # ------------------------------------------------------------------ users
    @staticmethod
    def _hash(password, salt):
        return hashlib.pbkdf2_hmac("sha256", password.encode(), salt, PBKDF2_ITERATIONS)

    def create_user(self, username, password):
        """Returns True if created, False if the username already exists."""
        salt = secrets.token_bytes(16)
        try:
            self.conn.execute("INSERT INTO users VALUES (?,?,?,?)",
                              (username, salt, self._hash(password, salt), time.time()))
            return True
        except sqlite3.IntegrityError:
            return False

    def check_password(self, username, password):
        row = self.conn.execute("SELECT salt, pw_hash FROM users WHERE username=?",
                                (username,)).fetchone()
        if not row:
            return False
        return hmac.compare_digest(self._hash(password, row[0]), row[1])

    def new_token(self, username):
        token = secrets.token_urlsafe(24)
        self.conn.execute("INSERT INTO tokens VALUES (?,?)", (token, username))
        return token

    def user_for_token(self, token):
        row = self.conn.execute("SELECT username FROM tokens WHERE token=?", (token,)).fetchone()
        return row[0] if row else None

    def user_exists(self, username):
        return self.conn.execute("SELECT 1 FROM users WHERE username=?", (username,)).fetchone() is not None

    def all_users(self):
        return [r[0] for r in self.conn.execute("SELECT username FROM users ORDER BY username")]

    # ----------------------------------------------------------------- groups
    def join_group(self, group, username):
        """Create the group if needed and add the user. Returns True if newly joined."""
        self.conn.execute("INSERT OR IGNORE INTO chat_groups VALUES (?,?)", (group, time.time()))
        cur = self.conn.execute("INSERT OR IGNORE INTO group_members VALUES (?,?)", (group, username))
        return cur.rowcount == 1

    def leave_group(self, group, username):
        cur = self.conn.execute("DELETE FROM group_members WHERE grp=? AND username=?", (group, username))
        return cur.rowcount == 1

    def is_member(self, group, username):
        return self.conn.execute("SELECT 1 FROM group_members WHERE grp=? AND username=?",
                                 (group, username)).fetchone() is not None

    def members(self, group):
        return [r[0] for r in self.conn.execute("SELECT username FROM group_members WHERE grp=?", (group,))]

    def groups_overview(self):
        """[(group_name, member_count)] for every group."""
        return self.conn.execute(
            "SELECT g.name, COUNT(m.username) FROM chat_groups g "
            "LEFT JOIN group_members m ON m.grp = g.name GROUP BY g.name ORDER BY g.name").fetchall()

    def groups_of(self, username):
        return {r[0] for r in self.conn.execute("SELECT grp FROM group_members WHERE username=?", (username,))}

    # --------------------------------------------------------------- messages
    def add_message(self, sender, cid, to_type, to_name, text):
        """
        Idempotent insert. Returns (message_dict, is_new).
        If (sender, cid) was already stored, nothing is inserted and the ORIGINAL
        message is returned with is_new=False  ->  no duplicates, ever.
        """
        ts = time.time()
        cur = self.conn.execute(
            "INSERT INTO messages(sender, cid, to_type, to_name, text, ts) VALUES (?,?,?,?,?,?) "
            "ON CONFLICT(sender, cid) DO NOTHING", (sender, cid, to_type, to_name, text, ts))
        is_new = cur.rowcount == 1
        row = self.conn.execute(f"SELECT {_COLUMNS} FROM messages WHERE sender=? AND cid=?",
                                (sender, cid)).fetchone()
        return _row_to_msg(row), is_new

    def messages_for(self, username, since_seq=0):
        """
        Every message `username` is allowed to see with seq > since_seq:
        sent by them, sent to them, or sent to a group they belong to.
        """
        rows = self.conn.execute(
            f"SELECT {_COLUMNS} FROM messages WHERE seq > ? AND ("
            " sender = ? OR (to_type='user' AND to_name = ?) OR"
            " (to_type='group' AND to_name IN (SELECT grp FROM group_members WHERE username = ?)))"
            " ORDER BY seq", (since_seq, username, username, username)).fetchall()
        return [_row_to_msg(r) for r in rows]

    def group_messages(self, group, since_seq=0):
        rows = self.conn.execute(
            f"SELECT {_COLUMNS} FROM messages WHERE to_type='group' AND to_name=? AND seq > ? ORDER BY seq",
            (group, since_seq)).fetchall()
        return [_row_to_msg(r) for r in rows]

    def max_seq(self):
        return self.conn.execute("SELECT COALESCE(MAX(seq),0) FROM messages").fetchone()[0]

    def count_users(self):
        return self.conn.execute("SELECT COUNT(*) FROM users").fetchone()[0]
