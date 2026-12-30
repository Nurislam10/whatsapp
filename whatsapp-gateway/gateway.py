#!/usr/bin/env python3
"""WhatsApp gateway: an independent service on top of the WhatsApp bridge.

Any number of systems (amoCRM, EduCRM, Supabase, an AI alerter) connect here,
not to the bridge itself:

- Webhooks. Every new message becomes a `messages.create` event in the same
  envelope Radist.Online uses ({company_id, event_type, event:{connection_id,
  chat, message}}), so receivers written for Radist work unchanged. Bridge
  health changes become `connection.status` events. Each subscriber has its own
  URL, secret (HMAC-SHA256 signature), event list and chat filter. Events go
  through a persistent queue: 2xx = delivered, 4xx (except 408/429) = dropped,
  anything else is retried every minute up to 60 times, like Radist. Delivery
  is at-least-once; event_id is stable so receivers can deduplicate.
- REST API (X-Api-Key, scoped keys): chats, messages, contacts, connection
  state, webhook management, signed media links, and sending (off by default).
- Several numbers (connections). The main number ("wa-main") is the old
  single bridge. Extra numbers live in the sessions manager (bridge run with
  --sessions) and are added by QR code: from the panel at /panel, through the
  API, or through a secret link /connect/<id>?t=... that the number's owner
  opens without access to the panel. Numbers listed in private_connections
  (by default the main, personal number) reach a webhook only when the
  webhook names them in filter.connection_ids.

Standard library only, Python 3.8+.
  python3 -I gateway.py --config gateway.json            run
  python3 -I gateway.py --config gateway.json --new-key educrm --scopes read,webhooks
  python3 -I gateway.py --config gateway.json --list-keys
"""

import argparse
import concurrent.futures
import hashlib
import hmac
import json
import os
import secrets
import sqlite3
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from wa_store import Store, iso, parse_ts  # noqa: E402
from panel import CONNECT_HTML, PAGE_HEADERS, PANEL_HTML  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))

DEFAULTS = {
    "store_dir": os.path.join(HERE, "..", "whatsapp-bridge", "store"),
    "db_file": os.path.join(HERE, "gateway.db"),
    "keys_file": os.path.expanduser("~/.config/wa-gateway/keys.json"),
    "listen_host": "127.0.0.1",
    "listen_port": 8090,
    "public_base_url": "http://127.0.0.1:8090",
    "bridge_url": "http://127.0.0.1:8080",
    "account_id": "314online",
    "connection_id": "wa-main",
    "poll_seconds": 2,
    "timeout_seconds": 5,
    "retry_seconds": 60,
    "max_attempts": 60,
    "delivery_workers": 8,
    "max_message_age_hours": 24,
    "media_url_ttl_seconds": 7 * 86400,
    "allow_send": False,
    "send_per_minute": 10,
    "allow_http_webhooks": False,
    "keep_delivered_days": 7,
    # Extra numbers (bridge run with --sessions DIR --port 8081).
    "sessions_url": "http://127.0.0.1:8081",
    "sessions_dir": os.path.join(HERE, "..", "whatsapp-bridge", "sessions"),
    "main_connection_name": "Негізгі нөмір",
    # Numbers whose chats reach a webhook only if the webhook names them.
    "private_connections": ["wa-main"],
}

EVENT_TYPES = {"messages.create", "connection.status"}
SCOPES = {"read", "webhooks", "send", "admin"}
PROBLEM_STATES = {"logged_out", "stream_replaced", "temporary_ban", "connect_failure", "client_outdated", "needs_qr",
                  "qr_timeout", "pair_error"}
QR_STATES = {"needs_qr", "qr_timeout", "logged_out", "passkey_confirm", "passkey_request", "pair_error"}
AUTH_STATES = {"temporary_ban", "stream_replaced", "client_outdated"}


def status_fields(state):
    """Radist-style status: (status_type good|bad, status_subtype)."""
    if state == "connected":
        return "good", "normal"
    if state in QR_STATES:
        return "bad", "whatsapp_qr_not_scanned"
    if state in AUTH_STATES:
        return "bad", "generic_authorization_error"
    return "bad", "generic_connection_error"


class Connections:
    """The main number plus the extra numbers listed in sessions.json."""

    def __init__(self, cfg):
        self.cfg = cfg
        self.main_id = cfg["connection_id"]
        self._stores = {}
        self._lock = threading.Lock()

    def all(self):
        out = [{"id": self.main_id, "kind": "main", "name": self.cfg["main_connection_name"],
                "store_dir": self.cfg["store_dir"], "created_at": None}]
        path = os.path.join(self.cfg["sessions_dir"], "sessions.json")
        try:
            with open(path, encoding="utf-8") as f:
                infos = json.load(f) or []
        except (OSError, ValueError):
            infos = []
        for i in infos:
            cid = str(i.get("id") or "")
            if not cid.startswith("wa-") or not all(ch.isalnum() or ch == "-" for ch in cid) or cid == self.main_id:
                continue
            out.append({"id": cid, "kind": "session", "name": i.get("name") or cid,
                        "store_dir": os.path.join(self.cfg["sessions_dir"], cid), "created_at": i.get("created_at")})
        return out

    def get(self, cid):
        cid = cid or self.main_id
        return next((c for c in self.all() if c["id"] == cid), None)

    def store(self, c):
        with self._lock:
            st = self._stores.get(c["id"])
            if st is None:
                st = self._stores[c["id"]] = Store(c["store_dir"])
            return st

    def private(self, cid):
        return cid in (self.cfg.get("private_connections") or [])

    def clear_caches(self):
        with self._lock:
            for st in self._stores.values():
                st.clear_cache()


def log(msg):
    print("%s %s" % (time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), msg), flush=True)


def now_ms():
    return int(time.time() * 1000)


def load_config(path):
    cfg = dict(DEFAULTS)
    if path and os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            cfg.update(json.load(f))
    cfg["keys_file"] = os.path.expanduser(cfg["keys_file"])
    return cfg


# ---------- API keys ----------

class Keys:
    """Keys are stored only as SHA-256 hashes; the plain key is shown once."""

    def __init__(self, path):
        self.path = path
        self.data = {"keys": [], "media_secret": None}
        if os.path.exists(path):
            with open(path, encoding="utf-8") as f:
                self.data.update(json.load(f))
        if not self.data.get("media_secret"):
            self.data["media_secret"] = secrets.token_hex(32)
            self.save()

    def save(self):
        os.makedirs(os.path.dirname(self.path), mode=0o700, exist_ok=True)
        tmp = self.path + ".tmp"
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(self.data, f, indent=1)
        os.replace(tmp, self.path)

    def create(self, name, scopes):
        key = "wag_" + secrets.token_urlsafe(32)
        self.data["keys"] = [k for k in self.data["keys"] if k["name"] != name]
        self.data["keys"].append({"name": name, "scopes": sorted(scopes),
                                  "key_sha256": hashlib.sha256(key.encode()).hexdigest(),
                                  "created_at": iso(now_ms())})
        self.save()
        return key

    def reload_if_changed(self):
        try:
            mtime = os.path.getmtime(self.path)
        except OSError:
            return
        if mtime != getattr(self, "_mtime", None):
            with open(self.path, encoding="utf-8") as f:
                self.data.update(json.load(f))
            self._mtime = mtime

    def check(self, key):
        if not key:
            return None
        self.reload_if_changed()  # a key made with --new-key works without a restart
        h = hashlib.sha256(key.encode()).hexdigest()
        for k in self.data["keys"]:
            if hmac.compare_digest(k["key_sha256"], h):
                return k
        return None

    def sign_media(self, chat_id, message_id, exp, conn=None):
        if conn:
            msg = ("%s|%s|%s|%d" % (conn, chat_id, message_id, exp)).encode()
        else:  # main number: same signature as before, old links stay valid
            msg = ("%s|%s|%d" % (chat_id, message_id, exp)).encode()
        return hmac.new(self.data["media_secret"].encode(), msg, hashlib.sha256).hexdigest()[:32]

    def connect_token(self, conn):
        """Secret of the public QR link of one number (like Radist's connect_url)."""
        msg = ("connect|%s" % conn).encode()
        return hmac.new(self.data["media_secret"].encode(), msg, hashlib.sha256).hexdigest()[:40]


# ---------- gateway database ----------

SCHEMA = """
CREATE TABLE IF NOT EXISTS state (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS webhooks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    url TEXT NOT NULL,
    secret TEXT NOT NULL,
    events TEXT NOT NULL,
    filter TEXT NOT NULL DEFAULT '{}',
    active INTEGER NOT NULL DEFAULT 1,
    owner TEXT,
    created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS outbox (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    webhook_id INTEGER NOT NULL,
    event_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    payload TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    next_at INTEGER NOT NULL,
    last_status INTEGER,
    last_error TEXT,
    created_at INTEGER NOT NULL,
    delivered_at INTEGER,
    UNIQUE (webhook_id, event_id)
);
CREATE INDEX IF NOT EXISTS idx_outbox_due ON outbox(status, next_at);
"""


class DB:
    def __init__(self, path):
        self.path = path
        self.lock = threading.Lock()
        con = self.connect()
        con.executescript(SCHEMA)
        con.close()

    def connect(self):
        con = sqlite3.connect(self.path, timeout=15, isolation_level=None)
        con.row_factory = sqlite3.Row
        con.execute("PRAGMA journal_mode=WAL")
        con.execute("PRAGMA busy_timeout=15000")
        return con

    def get_state(self, con, key, default=None):
        r = con.execute("SELECT value FROM state WHERE key=?", (key,)).fetchone()
        return json.loads(r[0]) if r else default

    def set_state(self, con, key, value):
        con.execute("INSERT INTO state (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    (key, json.dumps(value)))


def webhook_public(r):
    return {"id": r["id"], "name": r["name"], "url": r["url"], "events": json.loads(r["events"]),
            "filter": json.loads(r["filter"]), "active": bool(r["active"]), "created_at": iso(r["created_at"])}


def connection_matches(flt, conn_id, private):
    """filter.connection_ids: only these numbers. Without it: every number that is not private."""
    ids = (flt or {}).get("connection_ids")
    if ids:
        return conn_id in ids
    return not private


def chat_matches(flt, chat_id):
    """Filter: {"chat_ids": [...], "exclude_chat_ids": [...], "groups": bool, "direct": bool}."""
    if not flt:
        return True
    if chat_id in (flt.get("exclude_chat_ids") or []):
        return False
    if flt.get("chat_ids"):
        return chat_id in flt["chat_ids"]
    is_group = chat_id.endswith("@g.us")
    if is_group and flt.get("groups") is False:
        return False
    if not is_group and flt.get("direct") is False:
        return False
    return True


# ---------- dispatcher ----------

class Dispatcher:
    def __init__(self, cfg, db, conns, keys):
        self.cfg, self.db, self.conns, self.keys = cfg, db, conns, keys
        self.pool = concurrent.futures.ThreadPoolExecutor(max_workers=cfg["delivery_workers"])
        self.inflight = set()
        self.inflight_lock = threading.Lock()

    def media_url(self, chat_id, message_id, conn=None):
        conn = None if conn in (None, self.conns.main_id) else conn
        exp = int(time.time()) + self.cfg["media_url_ttl_seconds"]
        sig = self.keys.sign_media(chat_id, message_id, exp, conn)
        url = "%s/v1/media/%s/%s?exp=%d&sig=%s" % (
            self.cfg["public_base_url"].rstrip("/"), urllib.parse.quote(chat_id, safe=""),
            urllib.parse.quote(message_id, safe=""), exp, sig)
        return url + ("&c=" + urllib.parse.quote(conn, safe="") if conn else "")

    def media_url_fn(self, conn):
        return lambda chat_id, message_id: self.media_url(chat_id, message_id, conn)

    def envelope(self, event_type, event_id, event):
        return {"company_id": self.cfg["account_id"], "event_type": event_type, "event_id": event_id,
                "sent_at": iso(now_ms()), "event": event}

    def message_event(self, row, chat_names, c, store):
        chat = store.chat_obj(row["chat_jid"], chat_names.get(row["chat_jid"]))
        msg = store.message_obj(row, media_url_fn=self.media_url_fn(c["id"]))
        key = "%s|%s" % (row["chat_jid"], row["id"])
        if c["kind"] != "main":  # main keeps its old event ids
            key = c["id"] + "|" + key
        event_id = hashlib.sha256(key.encode()).hexdigest()[:32]
        return event_id, self.envelope("messages.create", event_id, {
            "connection_id": c["id"],
            "contact_id": chat["phone"] or row["chat_jid"],
            "chat_id": row["chat_jid"],
            "chat": chat,
            "message": msg,
        })

    def enqueue(self, con, event_type, event_id, payload, conn_id, chat_id=None):
        hooks = con.execute("SELECT id, events, filter FROM webhooks WHERE active=1").fetchall()
        body = json.dumps(payload, ensure_ascii=False)
        private = self.conns.private(conn_id)
        n = 0
        for h in hooks:
            if event_type not in json.loads(h["events"]):
                continue
            flt = json.loads(h["filter"])
            if not connection_matches(flt, conn_id, private):
                continue
            if chat_id and not chat_matches(flt, chat_id):
                continue
            con.execute("INSERT OR IGNORE INTO outbox (webhook_id, event_id, event_type, payload, next_at, created_at) "
                        "VALUES (?, ?, ?, ?, ?, ?)", (h["id"], event_id, event_type, body, now_ms(), now_ms()))
            n += 1
        return n

    def state_key(self, c, name):
        return name if c["kind"] == "main" else "%s:%s" % (name, c["id"])

    def collect(self):
        con = self.db.connect()
        try:
            for c in self.conns.all():
                try:
                    self.collect_one(con, c)
                except sqlite3.Error as e:
                    # A new number has no messages.db until the manager makes it.
                    if c["kind"] == "main":
                        raise
                    if "no such table" not in str(e) and "unable to open" not in str(e):
                        log("connection %s: %s" % (c["id"], e))
        finally:
            con.close()

    def collect_one(self, con, c):
        store = self.conns.store(c)
        ckey = self.state_key(c, "cursor")
        cursor = self.db.get_state(con, ckey)
        if cursor is None:
            cursor = store.max_received_at() or now_ms()
            self.db.set_state(con, ckey, cursor)
            log("%s: events begin from now (cursor %s)" % (c["id"], cursor))
            return
        rows = store.new_messages(cursor)
        if rows:
            chat_names = store.chat_names()
            max_age = self.cfg["max_message_age_hours"] * 3600 * 1000
            con.execute("BEGIN IMMEDIATE")
            queued = 0
            try:
                for r in rows:
                    cursor = max(cursor, r["received_at"])
                    ts = parse_ts(r["timestamp"]) or r["received_at"]
                    if r["received_at"] - ts > max_age:
                        continue  # old history from a sync, not a new message
                    event_id, payload = self.message_event(r, chat_names, c, store)
                    queued += self.enqueue(con, "messages.create", event_id, payload, c["id"], r["chat_jid"])
                self.db.set_state(con, ckey, cursor)
                con.execute("COMMIT")
            except Exception:
                con.execute("ROLLBACK")
                raise
            if queued:
                log("%s: queued %d delivery(ies) for %d message(s)" % (c["id"], queued, len(rows)))
        self.health(con, c, store)

    def health(self, con, c, store):
        st = store.bridge_status()
        state = (st.get("state") or {}).get("value", "unknown")
        hb = (st.get("heartbeat") or {}).get("updated_at") or 0
        if now_ms() - hb > 3 * 60 * 1000:
            state = "bridge_down"
        skey = self.state_key(c, "bridge_state")
        prev = self.db.get_state(con, skey)
        if prev == state:
            return
        self.db.set_state(con, skey, state)
        if prev is None:
            return
        event_id = uuid.uuid4().hex
        stype, ssub = status_fields(state)
        payload = self.envelope("connection.status", event_id, {
            "connection_id": c["id"], "state": state, "previous_state": prev,
            "status_type": stype, "status_subtype": ssub,
            "problem": state in PROBLEM_STATES or state == "bridge_down", "at": iso(now_ms())})
        self.enqueue(con, "connection.status", event_id, payload, c["id"])
        log("%s: connection.status %s -> %s" % (c["id"], prev, state))

    def deliver_due(self):
        con = self.db.connect()
        try:
            rows = con.execute(
                "SELECT o.id, o.event_id, o.event_type, o.payload, o.attempts, w.url, w.secret, w.id AS wid "
                "FROM outbox o JOIN webhooks w ON w.id = o.webhook_id "
                "WHERE o.status='pending' AND o.next_at <= ? AND w.active=1 ORDER BY o.id LIMIT 100",
                (now_ms(),)).fetchall()
        finally:
            con.close()
        for r in rows:
            with self.inflight_lock:
                if r["id"] in self.inflight:
                    continue
                self.inflight.add(r["id"])
            self.pool.submit(self.deliver_one, dict(r))

    def deliver_one(self, r):
        status, error = None, None
        try:
            body = r["payload"].encode("utf-8")
            ts = str(int(time.time()))
            sig = hmac.new(r["secret"].encode(), (ts + ".").encode() + body, hashlib.sha256).hexdigest()
            req = urllib.request.Request(r["url"], data=body, method="POST", headers={
                "Content-Type": "application/json", "User-Agent": "wa-gateway/1",
                "X-Event-Id": r["event_id"], "X-Event-Type": r["event_type"], "X-Webhook-Id": str(r["wid"]),
                "X-Timestamp": ts, "X-Signature": "sha256=" + sig})
            try:
                with urllib.request.urlopen(req, timeout=self.cfg["timeout_seconds"]) as resp:
                    status = resp.status
            except urllib.error.HTTPError as e:
                status = e.code
                error = e.read(300).decode("utf-8", "replace")
        except Exception as e:  # network error, timeout
            error = str(e)[:300]
        finally:
            self.finish(r, status, error)

    def finish(self, r, status, error):
        attempts = r["attempts"] + 1
        con = self.db.connect()
        try:
            if status and 200 <= status < 300:
                con.execute("UPDATE outbox SET status='done', attempts=?, last_status=?, delivered_at=?, last_error=NULL "
                            "WHERE id=?", (attempts, status, now_ms(), r["id"]))
            elif status and 400 <= status < 500 and status not in (408, 429):
                con.execute("UPDATE outbox SET status='dead', attempts=?, last_status=?, last_error=? WHERE id=?",
                            (attempts, status, error, r["id"]))
                log("webhook %s rejected event %s with %s; not retried" % (r["wid"], r["event_id"], status))
            elif attempts >= self.cfg["max_attempts"]:
                con.execute("UPDATE outbox SET status='dead', attempts=?, last_status=?, last_error=? WHERE id=?",
                            (attempts, status, error, r["id"]))
                log("webhook %s gave up on event %s after %d attempts" % (r["wid"], r["event_id"], attempts))
            else:
                con.execute("UPDATE outbox SET attempts=?, last_status=?, last_error=?, next_at=? WHERE id=?",
                            (attempts, status, error, now_ms() + self.cfg["retry_seconds"] * 1000, r["id"]))
        finally:
            con.close()
            with self.inflight_lock:
                self.inflight.discard(r["id"])

    def cleanup(self):
        con = self.db.connect()
        try:
            cutoff = now_ms() - self.cfg["keep_delivered_days"] * 86400 * 1000
            con.execute("DELETE FROM outbox WHERE status='done' AND delivered_at < ?", (cutoff,))
        finally:
            con.close()

    def run(self):
        last_cleanup = 0
        while True:
            try:
                self.collect()
                self.deliver_due()
                if time.time() - last_cleanup > 3600:
                    self.cleanup()
                    self.conns.clear_caches()
                    last_cleanup = time.time()
            except Exception as e:
                log("dispatcher error: %s" % e)
            time.sleep(self.cfg["poll_seconds"])


# ---------- REST API ----------

class ApiError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status, self.message = status, message


class App:
    def __init__(self, cfg, db, conns, keys, dispatcher):
        self.cfg, self.db, self.conns, self.keys, self.dispatcher = cfg, db, conns, keys, dispatcher
        self.send_times = []
        self.send_lock = threading.Lock()

    # helpers
    def need(self, key, scope):
        if not key:
            raise ApiError(401, "missing or invalid X-Api-Key")
        if scope not in key["scopes"] and "admin" not in key["scopes"]:
            raise ApiError(403, "this key lacks the '%s' scope" % scope)

    def bridge(self, path, payload=None):
        url = self.cfg["bridge_url"].rstrip("/") + path
        data = json.dumps(payload).encode() if payload is not None else None
        req = urllib.request.Request(url, data=data, method="POST" if data else "GET",
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                return resp.status, json.loads(resp.read().decode() or "{}")
        except urllib.error.HTTPError as e:
            try:
                return e.code, json.loads(e.read().decode() or "{}")
            except ValueError:
                return e.code, {}
        except Exception as e:
            raise ApiError(502, "bridge unreachable: %s" % e)

    def manager(self, method, path, payload=None, raw=False):
        """Call the sessions manager (extra numbers). raw=True returns bytes."""
        url = self.cfg["sessions_url"].rstrip("/") + path
        data = json.dumps(payload).encode() if payload is not None else None
        req = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=30) as resp:
                body = resp.read()
                return resp.status, (body if raw else json.loads(body.decode() or "{}"))
        except urllib.error.HTTPError as e:
            try:
                return e.code, json.loads(e.read().decode() or "{}")
            except ValueError:
                return e.code, {}
        except Exception as e:
            raise ApiError(502, "numbers manager unreachable: %s" % e)

    def live_sessions(self):
        try:
            status, data = self.manager("GET", "/sessions")
        except ApiError:
            return None
        if status != 200 or not isinstance(data, list):
            return None
        return {d.get("connection_id"): d for d in data}

    def conn_or_404(self, cid):
        c = self.conns.get(cid)
        if not c:
            raise ApiError(404, "no such connection")
        return c

    def session_or_400(self, cid):
        c = self.conn_or_404(cid)
        if c["kind"] != "session":
            raise ApiError(400, "the main number is managed by its own bridge, not here")
        return c

    def conn_view(self, c, live, with_secret):
        st = {}
        try:
            st = self.conns.store(c).bridge_status()
        except sqlite3.Error:
            pass
        state = (st.get("state") or {}).get("value", "unknown")
        hb = (st.get("heartbeat") or {}).get("updated_at") or 0
        out = {"connection_id": c["id"], "name": c["name"], "kind": c["kind"], "type": "whatsapp_web",
               "private": self.conns.private(c["id"]), "created_at": c["created_at"],
               "state_detail": (st.get("state_detail") or {}).get("value") if state != "connected" else None,
               "phone": (st.get("phone") or {}).get("value"), "push_name": None,
               "qr_available": False, "logged_in": None, "heartbeat": (st.get("heartbeat") or {}).get("value"),
               "send_enabled": bool(self.cfg["allow_send"])}
        if c["kind"] == "session":
            d = (live or {}).get(c["id"])
            if d:
                state = d.get("state") or state
                out.update(state_detail=d.get("state_detail") or None, phone=d.get("phone") or out["phone"],
                           push_name=d.get("push_name"), qr_available=bool(d.get("qr_available")),
                           logged_in=bool(d.get("logged_in")))
            elif live is None or now_ms() - hb > 3 * 60 * 1000:
                state = "bridge_down"
            if with_secret:
                out["connect_url"] = "%s/connect/%s?t=%s" % (self.cfg["public_base_url"].rstrip("/"),
                                                             urllib.parse.quote(c["id"]), self.keys.connect_token(c["id"]))
        elif now_ms() - hb > 3 * 60 * 1000:
            state = "bridge_down"
        out["state"] = state
        out["status_type"], out["status_subtype"] = status_fields(state)
        return out

    def is_admin(self, key):
        return bool(key) and "admin" in key["scopes"]

    def connections(self, method, p, body, key):
        if not p and method == "GET":
            self.need(key, "read")
            live = self.live_sessions()
            return 200, [self.conn_view(c, live, self.is_admin(key)) for c in self.conns.all()]
        if not p and method == "POST":
            self.need(key, "admin")
            name = str((body or {}).get("name") or "").strip()
            if not name or len(name) > 60:
                raise ApiError(400, "name is required (up to 60 characters)")
            status, res = self.manager("POST", "/sessions", {"name": name})
            if status != 201:
                raise ApiError(502, "numbers manager: %s" % res.get("message", status))
            c = self.conn_or_404(res.get("connection_id"))
            log("connection %s added by key %s" % (c["id"], key["name"]))
            return 201, self.conn_view(c, {c["id"]: res}, True)
        cid = p[0]
        if len(p) == 1 and method == "GET":
            self.need(key, "read")
            return 200, self.conn_view(self.conn_or_404(cid), self.live_sessions(), self.is_admin(key))
        if len(p) == 1 and method == "DELETE":
            self.need(key, "admin")
            c = self.session_or_400(cid)
            if (body or {}).get("confirm") is not True:
                raise ApiError(400, 'send {"confirm": true}: the number is logged out of WhatsApp and removed')
            status, res = self.manager("DELETE", "/sessions/" + urllib.parse.quote(c["id"]))
            if status != 200:
                raise ApiError(502, "numbers manager: %s" % res.get("message", status))
            log("connection %s removed by key %s" % (c["id"], key["name"]))
            return 200, {"deleted": c["id"]}
        if p[1:] == ["qr.png"] and method == "GET":
            self.need(key, "admin")
            c = self.session_or_400(cid)
            status, data = self.manager("GET", "/sessions/%s/qr.png" % urllib.parse.quote(c["id"]), raw=True)
            if status != 200:
                raise ApiError(404, "no QR code right now")
            return 200, ("image/png", data)
        if p[1:] == ["qr"] and method == "POST":
            self.need(key, "admin")
            c = self.session_or_400(cid)
            status, res = self.manager("POST", "/sessions/%s/pair" % urllib.parse.quote(c["id"]))
            if status != 200:
                raise ApiError(502, "numbers manager: %s" % res.get("message", status))
            return 200, self.conn_view(c, {c["id"]: res}, True)
        if p[1:] == ["passkey-confirm"] and method == "POST":
            self.need(key, "admin")
            c = self.session_or_400(cid)
            status, res = self.manager("POST", "/sessions/%s/passkey-confirm" % urllib.parse.quote(c["id"]))
            if status != 200:
                raise ApiError(400, res.get("message", "could not confirm"))
            return 200, {"confirmed": True}
        raise ApiError(404, "not found")

    def connect_page_api(self, method, path, query):
        """Public QR link of one number: /connect/<id>/{state,qr.png,qr,passkey-confirm}?t=..."""
        parts = [urllib.parse.unquote(x) for x in path.strip("/").split("/")]
        c = self.conns.get(parts[1]) if len(parts) >= 2 else None
        token = (query.get("t") or [""])[0]
        if not c or c["kind"] != "session" or not hmac.compare_digest(token, self.keys.connect_token(c["id"])):
            raise ApiError(403, "invalid link")
        sub = parts[2:]
        qid = urllib.parse.quote(c["id"])
        if sub == ["state"] and method == "GET":
            v = self.conn_view(c, self.live_sessions(), False)
            return 200, {k: v[k] for k in ("name", "state", "phone", "qr_available", "status_type", "status_subtype")}
        if sub == ["qr.png"] and method == "GET":
            status, data = self.manager("GET", "/sessions/%s/qr.png" % qid, raw=True)
            if status != 200:
                raise ApiError(404, "no QR code right now")
            return 200, ("image/png", data)
        if sub == ["qr"] and method == "POST":
            v = self.conn_view(c, self.live_sessions(), False)
            if v["state"] not in ("qr_timeout", "pair_error", "logged_out"):
                raise ApiError(409, "a new QR code is not needed now")
            self.manager("POST", "/sessions/%s/pair" % qid)
            return 200, {"ok": True}
        if sub == ["passkey-confirm"] and method == "POST":
            status, res = self.manager("POST", "/sessions/%s/passkey-confirm" % qid)
            if status != 200:
                raise ApiError(400, res.get("message", "could not confirm"))
            return 200, {"ok": True}
        raise ApiError(404, "not found")

    # routes
    def handle(self, method, path, query, body, key):
        parts = [urllib.parse.unquote(p) for p in path.strip("/").split("/")]
        if parts[:1] != ["v1"]:
            raise ApiError(404, "not found")
        p = parts[1:]
        q = lambda name, default=None: (query.get(name) or [default])[0]  # noqa: E731

        if p == ["health"] and method == "GET":
            self.need(key, "read")
            con = self.db.connect()
            try:
                counts = {r[0]: r[1] for r in con.execute("SELECT status, COUNT(*) FROM outbox GROUP BY status")}
                state = self.db.get_state(con, "bridge_state")
            finally:
                con.close()
            main = self.conns.get(None)
            live = self.live_sessions()
            return 200, {"bridge_state": state,
                         "bridge": {k: v["value"] for k, v in self.conns.store(main).bridge_status().items()},
                         "connections": {c["id"]: self.conn_view(c, live, False)["state"] for c in self.conns.all()},
                         "numbers_manager": "ok" if live is not None else "unreachable",
                         "queue": counts}

        if p and p[0] == "connections":
            return self.connections(method, p[1:], body, key)

        if p == ["chats"] and method == "GET":
            self.need(key, "read")
            store = self.conns.store(self.conn_or_404(q("connection_id")))
            limit = min(int(q("limit", 50)), 200)
            return 200, store.list_chats(q("query"), limit, int(q("offset", 0)))

        if len(p) == 3 and p[0] == "chats" and p[2] == "messages" and method == "GET":
            self.need(key, "read")
            c = self.conn_or_404(q("connection_id"))
            store = self.conns.store(c)
            limit = min(int(q("limit", 50)), 200)
            before = q("before")
            before_ms = parse_ts(before) if before and not before.isdigit() else (int(before) if before else None)
            rows = store.chat_messages(p[1], limit, before_ms)
            return 200, [store.message_obj(r, media_url_fn=self.dispatcher.media_url_fn(c["id"])) for r in rows]

        if p == ["contacts"] and method == "GET":
            self.need(key, "read")
            store = self.conns.store(self.conn_or_404(q("connection_id")))
            return 200, store.contacts(q("query"), min(int(q("limit", 50)), 200))

        if p == ["messages"] and method == "POST":
            self.need(key, "send")
            return self.send(body)

        if p and p[0] == "webhooks":
            self.need(key, "webhooks")
            return self.webhooks(method, p[1:], body, key)

        raise ApiError(404, "not found")

    def send(self, body):
        if not self.cfg["allow_send"]:
            raise ApiError(403, "sending is turned off on this gateway (allow_send=false)")
        text = (body or {}).get("text", "")
        target = (body or {}).get("chat_id") or (body or {}).get("phone")
        if not target or not text:
            raise ApiError(400, "chat_id or phone, and text are required")
        if "@" not in target:
            target = "".join(ch for ch in target if ch.isdigit())
        with self.send_lock:
            t = time.time()
            self.send_times = [x for x in self.send_times if x > t - 60]
            if len(self.send_times) >= self.cfg["send_per_minute"]:
                raise ApiError(429, "send limit reached (%d per minute)" % self.cfg["send_per_minute"])
            self.send_times.append(t)
        c = self.conn_or_404((body or {}).get("connection_id"))
        if c["kind"] == "main":
            status, res = self.bridge("/api/send", {"recipient": target, "message": text})
        else:
            status, res = self.manager("POST", "/sessions/%s/send" % urllib.parse.quote(c["id"]),
                                       {"recipient": target, "message": text})
        if status != 200 or not res.get("success"):
            raise ApiError(502, "bridge could not send: %s" % res.get("message", status))
        return 200, {"sent": True, "detail": res.get("message")}

    def check_filter(self, flt):
        if flt is None:
            return
        if not isinstance(flt, dict):
            raise ApiError(400, "filter must be an object")
        ids = flt.get("connection_ids")
        if ids is not None and (not isinstance(ids, list) or not all(isinstance(x, str) for x in ids)):
            raise ApiError(400, "filter.connection_ids must be a list of connection ids")

    def webhooks(self, method, p, body, key):
        con = self.db.connect()
        try:
            if not p and method == "GET":
                return 200, [webhook_public(r) for r in con.execute("SELECT * FROM webhooks ORDER BY id")]
            if not p and method == "POST":
                b = body or {}
                url = b.get("url", "")
                parsed = urllib.parse.urlparse(url)
                if parsed.scheme not in ("https", "http") or not parsed.netloc:
                    raise ApiError(400, "url must be an http(s) address")
                local = parsed.hostname in ("127.0.0.1", "localhost", "::1")
                if parsed.scheme == "http" and not local and not self.cfg["allow_http_webhooks"]:
                    raise ApiError(400, "url must use https (set allow_http_webhooks to allow http)")
                events = b.get("events") or ["messages.create"]
                bad = [e for e in events if e not in EVENT_TYPES]
                if bad:
                    raise ApiError(400, "unknown events: %s" % ", ".join(bad))
                self.check_filter(b.get("filter"))
                secret = secrets.token_hex(24)
                cur = con.execute("INSERT INTO webhooks (name, url, secret, events, filter, owner, created_at) "
                                  "VALUES (?, ?, ?, ?, ?, ?, ?)",
                                  (b.get("name") or parsed.netloc, url, secret, json.dumps(events),
                                   json.dumps(b.get("filter") or {}), key["name"], now_ms()))
                row = con.execute("SELECT * FROM webhooks WHERE id=?", (cur.lastrowid,)).fetchone()
                out = webhook_public(row)
                out["secret"] = secret  # shown once: used to verify X-Signature
                return 201, out
            if len(p) >= 1 and p[0].isdigit():
                wid = int(p[0])
                row = con.execute("SELECT * FROM webhooks WHERE id=?", (wid,)).fetchone()
                if not row:
                    raise ApiError(404, "webhook not found")
                if len(p) == 1 and method == "GET":
                    return 200, webhook_public(row)
                if len(p) == 1 and method == "DELETE":
                    con.execute("DELETE FROM outbox WHERE webhook_id=?", (wid,))
                    con.execute("DELETE FROM webhooks WHERE id=?", (wid,))
                    return 200, {"deleted": wid}
                if len(p) == 1 and method == "PATCH":
                    b = body or {}
                    if "active" in b:
                        con.execute("UPDATE webhooks SET active=? WHERE id=?", (1 if b["active"] else 0, wid))
                    if "filter" in b:
                        self.check_filter(b["filter"])
                        con.execute("UPDATE webhooks SET filter=? WHERE id=?", (json.dumps(b["filter"] or {}), wid))
                    if "events" in b:
                        if any(e not in EVENT_TYPES for e in b["events"]):
                            raise ApiError(400, "unknown event type")
                        con.execute("UPDATE webhooks SET events=? WHERE id=?", (json.dumps(b["events"]), wid))
                    return 200, webhook_public(con.execute("SELECT * FROM webhooks WHERE id=?", (wid,)).fetchone())
                if p[1:] == ["test"] and method == "POST":
                    event_id = uuid.uuid4().hex
                    payload = self.dispatcher.envelope("webhook.test", event_id, {
                        "connection_id": self.cfg["connection_id"], "webhook_id": wid, "at": iso(now_ms())})
                    con.execute("INSERT INTO outbox (webhook_id, event_id, event_type, payload, next_at, created_at) "
                                "VALUES (?, ?, 'webhook.test', ?, ?, ?)",
                                (wid, event_id, json.dumps(payload), now_ms(), now_ms()))
                    return 202, {"queued": event_id}
                if p[1:] == ["deliveries"] and method == "GET":
                    rows = con.execute("SELECT id, event_id, event_type, status, attempts, last_status, last_error, "
                                       "created_at, delivered_at FROM outbox WHERE webhook_id=? ORDER BY id DESC LIMIT 100",
                                       (wid,)).fetchall()
                    return 200, [dict(r, created_at=iso(r["created_at"]), delivered_at=iso(r["delivered_at"]))
                                 for r in rows]
                if p[1:] == ["replay"] and method == "POST":
                    n = con.execute("UPDATE outbox SET status='pending', attempts=0, next_at=? "
                                    "WHERE webhook_id=? AND status='dead'", (now_ms(), wid)).rowcount
                    return 200, {"requeued": n}
            raise ApiError(404, "not found")
        finally:
            con.close()

    def media(self, path, query):
        parts = [urllib.parse.unquote(p) for p in path.strip("/").split("/")]
        if len(parts) != 4:
            raise ApiError(404, "not found")
        chat_id, message_id = parts[2], parts[3]
        try:
            exp = int((query.get("exp") or ["0"])[0])
        except ValueError:
            exp = 0
        sig = (query.get("sig") or [""])[0]
        conn = (query.get("c") or [None])[0]
        if exp < time.time() or not hmac.compare_digest(sig, self.keys.sign_media(chat_id, message_id, exp, conn)):
            raise ApiError(403, "link expired or invalid")
        c = self.conn_or_404(conn)
        payload = {"message_id": message_id, "chat_jid": chat_id}
        if c["kind"] == "main":
            status, res = self.bridge("/api/download", payload)
        else:
            status, res = self.manager("POST", "/sessions/%s/download" % urllib.parse.quote(c["id"]), payload)
        file_path = res.get("path") if status == 200 else None
        store_root = os.path.realpath(c["store_dir"])
        if not file_path or not os.path.realpath(file_path).startswith(store_root + os.sep):
            raise ApiError(404, "media not available")
        return file_path


def make_handler(app):
    class Handler(BaseHTTPRequestHandler):
        server_version = "wa-gateway/1"

        def log_message(self, fmt, *args):
            log("%s %s" % (self.address_string(), fmt % args))

        def _send(self, status, obj):
            body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _raw(self, status, content_type, body, extra=None):
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            for k, v in (extra or {}).items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)

        def _do(self, method):
            u = urllib.parse.urlparse(self.path)
            query = urllib.parse.parse_qs(u.query)
            try:
                if method == "GET" and u.path == "/healthz":
                    # No key needed: tells an outside monitor only that the gateway answers.
                    self._send(200, {"ok": True})
                    return
                if method == "GET" and u.path in ("/panel", "/panel/"):
                    self._raw(200, "text/html; charset=utf-8", PANEL_HTML.encode("utf-8"), PAGE_HEADERS)
                    return
                if u.path.startswith("/connect/"):
                    if method == "GET" and u.path.count("/") == 2:
                        self._raw(200, "text/html; charset=utf-8", CONNECT_HTML.encode("utf-8"), PAGE_HEADERS)
                        return
                    status, obj = app.connect_page_api(method, u.path, query)
                    if isinstance(obj, tuple):
                        self._raw(status, obj[0], obj[1], {"Cache-Control": "no-store"})
                    else:
                        self._send(status, obj)
                    return
                if method == "GET" and u.path.startswith("/v1/media/"):
                    file_path = app.media(u.path, query)
                    import mimetypes
                    mime = mimetypes.guess_type(file_path)[0] or "application/octet-stream"
                    size = os.path.getsize(file_path)
                    self.send_response(200)
                    self.send_header("Content-Type", mime)
                    self.send_header("Content-Length", str(size))
                    self.end_headers()
                    with open(file_path, "rb") as f:
                        while True:
                            chunk = f.read(65536)
                            if not chunk:
                                break
                            self.wfile.write(chunk)
                    return
                body = None
                length = int(self.headers.get("Content-Length") or 0)
                if length:
                    if length > 1_000_000:
                        raise ApiError(413, "body too large")
                    try:
                        body = json.loads(self.rfile.read(length).decode("utf-8"))
                    except ValueError:
                        raise ApiError(400, "body must be JSON")
                key = app.keys.check(self.headers.get("X-Api-Key"))
                status, obj = app.handle(method, u.path, query, body, key)
                if isinstance(obj, tuple):  # (content type, bytes), e.g. a QR picture
                    self._raw(status, obj[0], obj[1], {"Cache-Control": "no-store"})
                else:
                    self._send(status, obj)
            except ApiError as e:
                self._send(e.status, {"type": "error", "error": {"message": e.message}})
            except Exception as e:
                log("api error: %s" % e)
                self._send(500, {"type": "error", "error": {"message": "internal error"}})

        def do_GET(self):
            self._do("GET")

        def do_POST(self):
            self._do("POST")

        def do_DELETE(self):
            self._do("DELETE")

        def do_PATCH(self):
            self._do("PATCH")

    return Handler


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default=os.path.join(HERE, "gateway.json"))
    ap.add_argument("--new-key", metavar="NAME")
    ap.add_argument("--scopes", default="read")
    ap.add_argument("--list-keys", action="store_true")
    args = ap.parse_args()
    cfg = load_config(args.config)
    keys = Keys(cfg["keys_file"])
    if args.new_key:
        scopes = {s.strip() for s in args.scopes.split(",") if s.strip()}
        if scopes - SCOPES:
            sys.exit("unknown scopes: %s (allowed: %s)" % (", ".join(scopes - SCOPES), ", ".join(sorted(SCOPES))))
        print(keys.create(args.new_key, scopes))
        print("Save this key now; it is not stored and cannot be shown again.", file=sys.stderr)
        return
    if args.list_keys:
        for k in keys.data["keys"]:
            print("%-20s %-30s %s" % (k["name"], ",".join(k["scopes"]), k.get("created_at", "")))
        return
    db = DB(cfg["db_file"])
    conns = Connections(cfg)
    dispatcher = Dispatcher(cfg, db, conns, keys)
    threading.Thread(target=dispatcher.run, daemon=True).start()
    app = App(cfg, db, conns, keys, dispatcher)
    server = ThreadingHTTPServer((cfg["listen_host"], cfg["listen_port"]), make_handler(app))
    log("gateway listening on %s:%d, send %s" % (cfg["listen_host"], cfg["listen_port"],
                                                   "ON" if cfg["allow_send"] else "off"))
    server.serve_forever()


if __name__ == "__main__":
    main()
