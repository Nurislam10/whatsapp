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
}

EVENT_TYPES = {"messages.create", "connection.status"}
SCOPES = {"read", "webhooks", "send", "admin"}
PROBLEM_STATES = {"logged_out", "stream_replaced", "temporary_ban", "connect_failure", "client_outdated", "needs_qr"}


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

    def sign_media(self, chat_id, message_id, exp):
        msg = ("%s|%s|%d" % (chat_id, message_id, exp)).encode()
        return hmac.new(self.data["media_secret"].encode(), msg, hashlib.sha256).hexdigest()[:32]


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
    def __init__(self, cfg, db, store, keys):
        self.cfg, self.db, self.store, self.keys = cfg, db, store, keys
        self.pool = concurrent.futures.ThreadPoolExecutor(max_workers=cfg["delivery_workers"])
        self.inflight = set()
        self.inflight_lock = threading.Lock()

    def media_url(self, chat_id, message_id):
        exp = int(time.time()) + self.cfg["media_url_ttl_seconds"]
        sig = self.keys.sign_media(chat_id, message_id, exp)
        return "%s/v1/media/%s/%s?exp=%d&sig=%s" % (
            self.cfg["public_base_url"].rstrip("/"), urllib.parse.quote(chat_id, safe=""),
            urllib.parse.quote(message_id, safe=""), exp, sig)

    def envelope(self, event_type, event_id, event):
        return {"company_id": self.cfg["account_id"], "event_type": event_type, "event_id": event_id,
                "sent_at": iso(now_ms()), "event": event}

    def message_event(self, row, chat_names):
        chat = self.store.chat_obj(row["chat_jid"], chat_names.get(row["chat_jid"]))
        msg = self.store.message_obj(row, media_url_fn=self.media_url)
        event_id = hashlib.sha256(("%s|%s" % (row["chat_jid"], row["id"])).encode()).hexdigest()[:32]
        return event_id, self.envelope("messages.create", event_id, {
            "connection_id": self.cfg["connection_id"],
            "contact_id": chat["phone"] or row["chat_jid"],
            "chat_id": row["chat_jid"],
            "chat": chat,
            "message": msg,
        })

    def enqueue(self, con, event_type, event_id, payload, chat_id=None):
        hooks = con.execute("SELECT id, events, filter FROM webhooks WHERE active=1").fetchall()
        body = json.dumps(payload, ensure_ascii=False)
        n = 0
        for h in hooks:
            if event_type not in json.loads(h["events"]):
                continue
            if chat_id and not chat_matches(json.loads(h["filter"]), chat_id):
                continue
            con.execute("INSERT OR IGNORE INTO outbox (webhook_id, event_id, event_type, payload, next_at, created_at) "
                        "VALUES (?, ?, ?, ?, ?, ?)", (h["id"], event_id, event_type, body, now_ms(), now_ms()))
            n += 1
        return n

    def collect(self):
        con = self.db.connect()
        try:
            cursor = self.db.get_state(con, "cursor")
            if cursor is None:
                cursor = self.store.max_received_at() or now_ms()
                self.db.set_state(con, "cursor", cursor)
                log("first start: events begin from now (cursor %s)" % cursor)
                return
            rows = self.store.new_messages(cursor)
            if rows:
                chat_names = self.store.chat_names()
                max_age = self.cfg["max_message_age_hours"] * 3600 * 1000
                con.execute("BEGIN IMMEDIATE")
                queued = 0
                for r in rows:
                    cursor = max(cursor, r["received_at"])
                    ts = parse_ts(r["timestamp"]) or r["received_at"]
                    if r["received_at"] - ts > max_age:
                        continue  # old history from a sync, not a new message
                    event_id, payload = self.message_event(r, chat_names)
                    queued += self.enqueue(con, "messages.create", event_id, payload, r["chat_jid"])
                self.db.set_state(con, "cursor", cursor)
                con.execute("COMMIT")
                if queued:
                    log("queued %d delivery(ies) for %d message(s)" % (queued, len(rows)))
            self.health(con)
        finally:
            con.close()

    def health(self, con):
        st = self.store.bridge_status()
        state = (st.get("state") or {}).get("value", "unknown")
        hb = (st.get("heartbeat") or {}).get("updated_at") or 0
        if now_ms() - hb > 3 * 60 * 1000:
            state = "bridge_down"
        prev = self.db.get_state(con, "bridge_state")
        if prev == state:
            return
        self.db.set_state(con, "bridge_state", state)
        if prev is None:
            return
        event_id = uuid.uuid4().hex
        payload = self.envelope("connection.status", event_id, {
            "connection_id": self.cfg["connection_id"], "state": state, "previous_state": prev,
            "problem": state in PROBLEM_STATES or state == "bridge_down", "at": iso(now_ms())})
        self.enqueue(con, "connection.status", event_id, payload)
        log("connection.status %s -> %s" % (prev, state))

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
                    self.store.clear_cache()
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
    def __init__(self, cfg, db, store, keys, dispatcher):
        self.cfg, self.db, self.store, self.keys, self.dispatcher = cfg, db, store, keys, dispatcher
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
            return 200, {"bridge_state": state, "bridge": {k: v["value"] for k, v in self.store.bridge_status().items()},
                         "queue": counts}

        if p == ["connections"] and method == "GET":
            self.need(key, "read")
            st = self.store.bridge_status()
            return 200, [{"connection_id": self.cfg["connection_id"], "type": "whatsapp_web",
                          "state": (st.get("state") or {}).get("value", "unknown"),
                          "heartbeat": (st.get("heartbeat") or {}).get("value"),
                          "send_enabled": bool(self.cfg["allow_send"])}]

        if p == ["chats"] and method == "GET":
            self.need(key, "read")
            limit = min(int(q("limit", 50)), 200)
            return 200, self.store.list_chats(q("query"), limit, int(q("offset", 0)))

        if len(p) == 3 and p[0] == "chats" and p[2] == "messages" and method == "GET":
            self.need(key, "read")
            limit = min(int(q("limit", 50)), 200)
            before = q("before")
            before_ms = parse_ts(before) if before and not before.isdigit() else (int(before) if before else None)
            rows = self.store.chat_messages(p[1], limit, before_ms)
            return 200, [self.store.message_obj(r, media_url_fn=self.dispatcher.media_url) for r in rows]

        if p == ["contacts"] and method == "GET":
            self.need(key, "read")
            return 200, self.store.contacts(q("query"), min(int(q("limit", 50)), 200))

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
        status, res = self.bridge("/api/send", {"recipient": target, "message": text})
        if status != 200 or not res.get("success"):
            raise ApiError(502, "bridge could not send: %s" % res.get("message", status))
        return 200, {"sent": True, "detail": res.get("message")}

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
        if exp < time.time() or not hmac.compare_digest(sig, self.keys.sign_media(chat_id, message_id, exp)):
            raise ApiError(403, "link expired or invalid")
        status, res = self.bridge("/api/download", {"message_id": message_id, "chat_jid": chat_id})
        file_path = res.get("path") if status == 200 else None
        store_root = os.path.realpath(self.cfg["store_dir"])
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

        def _do(self, method):
            u = urllib.parse.urlparse(self.path)
            query = urllib.parse.parse_qs(u.query)
            try:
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
    store = Store(cfg["store_dir"])
    dispatcher = Dispatcher(cfg, db, store, keys)
    threading.Thread(target=dispatcher.run, daemon=True).start()
    app = App(cfg, db, store, keys, dispatcher)
    server = ThreadingHTTPServer((cfg["listen_host"], cfg["listen_port"]), make_handler(app))
    log("gateway listening on %s:%d, send %s" % (cfg["listen_host"], cfg["listen_port"],
                                                   "ON" if cfg["allow_send"] else "off"))
    server.serve_forever()


if __name__ == "__main__":
    main()
