#!/usr/bin/env python3
"""WhatsApp watcher: AI-free event trigger for the WhatsApp bridge.

Reads new rows from the bridge's messages.db, keeps only the important chats,
waits ~1 minute to batch them, then fires ONE Claude scheduled task (routine)
through its API trigger with the new messages as the run's text. Every message
is sent for analysis at most once (state file), nothing is fired during quiet
hours (night messages go out in one batch when quiet hours end), and the
bridge's health (heartbeat, logged out, ban, undecryptable messages) is
reported once per problem.

Standard library only. Run:  python3 -I watcher.py [--config PATH]
Check chat routing:          python3 -I watcher.py --list-chats
Delay stats from the log:    python3 -I watcher.py --stats
"""

import argparse
import datetime as dt
import json
import os
import re
import sqlite3
import sys
import time
import urllib.error
import urllib.request
import uuid

HERE = os.path.dirname(os.path.abspath(__file__))

DEFAULTS = {
    "store_dir": os.path.join(HERE, "..", "whatsapp-bridge", "store"),
    "state_file": os.path.join(HERE, "state.json"),
    "log_file": os.path.join(HERE, "fires.log"),
    "fire_url": "",
    "token_file": os.path.expanduser("~/.config/wa-watcher/token"),
    "anthropic_version": "2023-06-01",
    "anthropic_beta": "experimental-cc-routine-2026-04-01",
    "poll_seconds": 5,
    "batch_seconds": 60,
    "min_seconds_between_fires": 150,
    "max_fires_per_hour": 24,
    "tz_offset_hours": 5,
    "quiet_start_hour": 0,
    "quiet_end_hour": 8,
    "max_message_age_hours": 24,
    "context_messages": 4,
    "max_payload_chars": 60000,
    # Chat routing. Patterns match a chat's name (case-insensitive substring)
    # or its exact JID.
    "family_chats": ["отбасы"],
    "spiritual_chats": ["Сапарластар"],
    "work_group_name_contains": ["314"],
    "work_group_active_days": 30,
    "extra_work_chats": [],
    "include_direct_chats": True,
    "ignore_chats": [],
    "health_heartbeat_stale_minutes": 3,
    "health_disconnected_minutes": 5,
}

TRIVIAL = {
    "ок", "окей", "ok", "okay", "жарайды", "жақсы", "рахмет", "рақмет", "спасибо",
    "спс", "мерси", "+", "++", "ия", "иә", "да", "ага", "аха", "хорошо", "понял",
    "поняла", "түсіндім", "түсінікті", "👍", "🙏", "❤️", "👌", "🔥", "😂", "🤝",
}

PROBLEM_STATES = {"logged_out", "stream_replaced", "temporary_ban", "connect_failure",
                  "client_outdated", "needs_qr"}


def now_ms():
    return int(time.time() * 1000)


def log(msg):
    print("%s %s" % (dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), msg), flush=True)


def load_config(path):
    cfg = dict(DEFAULTS)
    if path and os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            cfg.update(json.load(f))
    return cfg


class State:
    def __init__(self, path):
        self.path = path
        self.data = {
            "cursor": None,          # max received_at already queued
            "pending": [],           # messages waiting to be fired
            "fired_keys": [],        # chat_jid|id already sent (dedupe)
            "fire_times": [],        # unix seconds of recent fires
            "health": {},            # last reported health problems
            "pending_health": [],    # health notes waiting to be fired
            "auth_failed_until": 0,
        }
        if os.path.exists(path):
            with open(path, encoding="utf-8") as f:
                self.data.update(json.load(f))

    def save(self):
        tmp = self.path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(self.data, f, ensure_ascii=False)
        os.replace(tmp, self.path)


# ---------- databases ----------

def connect_ro(path):
    con = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=10)
    con.row_factory = sqlite3.Row
    return con


class Names:
    """Resolves LID / phone senders to 'Name (+phone)' like whatsapp.py."""

    def __init__(self, store_dir):
        self.wa_db = os.path.join(store_dir, "whatsapp.db")
        self.msg_db = os.path.join(store_dir, "messages.db")
        self.cache = {}

    def resolve(self, sender):
        if not sender:
            return "?"
        if sender in self.cache:
            return self.cache[sender]
        user = sender.split("@")[0].split(":")[0]
        server = sender.split("@")[1] if "@" in sender else ""
        pn, name = None, None
        try:
            w = connect_ro(self.wa_db)
            try:
                if server != "s.whatsapp.net":
                    for key in (user, user + "@lid"):
                        r = w.execute("SELECT pn FROM whatsmeow_lid_map WHERE lid=?", (key,)).fetchone()
                        if r:
                            pn = r[0].split("@")[0]
                            break
                if pn is None and server in ("", "s.whatsapp.net") and user.isdigit() and len(user) <= 13:
                    pn = user
                keys = [user + "@lid", sender]
                if pn:
                    keys.insert(0, pn + "@s.whatsapp.net")
                for k in keys:
                    r = w.execute("SELECT full_name, first_name, push_name, business_name FROM whatsmeow_contacts "
                                  "WHERE their_jid=? LIMIT 1", (k,)).fetchone()
                    if r:
                        name = next((x for x in tuple(r) if x and x.strip()), None)
                        if name:
                            break
            finally:
                w.close()
        except Exception as e:
            log("name lookup error: %s" % e)
        if name and pn:
            out = "%s (+%s)" % (name, pn)
        elif name:
            out = name
        elif pn:
            out = "+" + pn
        else:
            out = sender
        self.cache[sender] = out
        return out


def chat_names(store_dir):
    con = connect_ro(os.path.join(store_dir, "messages.db"))
    try:
        return {r["jid"]: (r["name"] or "", r["last_message_time"]) for r in con.execute(
            "SELECT jid, name, last_message_time FROM chats")}
    finally:
        con.close()


def _match(patterns, jid, name):
    low = (name or "").lower()
    for p in patterns:
        if p == jid or (p and p.lower() in low):
            return True
    return False


def classify(cfg, jid, name, last_msg_ms):
    """Return category for a chat or None if it is not watched."""
    if not jid or jid.endswith("@broadcast") or jid.endswith("@newsletter") or jid == "status@broadcast":
        return None
    if _match(cfg["ignore_chats"], jid, name):
        return None
    if _match(cfg["family_chats"], jid, name):
        return "FAMILY"
    if _match(cfg["spiritual_chats"], jid, name):
        return "SAPARLASTAR"
    if _match(cfg["extra_work_chats"], jid, name):
        return "WORK_GROUP"
    is_group = jid.endswith("@g.us")
    if is_group:
        if _match(cfg["work_group_name_contains"], "", name):
            active_after = now_ms() - cfg["work_group_active_days"] * 86400 * 1000
            if last_msg_ms is None or last_msg_ms >= active_after:
                return "WORK_GROUP"
        return None
    return "DIRECT" if cfg["include_direct_chats"] else None


def display_chat_name(jid, name, names_cache):
    """Direct chats keyed by a hidden LID are often stored with no name or a
    bare number: resolve them through the contact book like senders."""
    if not jid.endswith("@g.us") and (not name or name.isdigit() or name == jid):
        return names_cache.resolve(jid)
    return name or jid


def parse_ts(value):
    """messages.timestamp as written by go-sqlite3 -> unix ms."""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return int(value if value > 1e12 else value * 1000)
    s = str(value).strip()
    m = re.match(r"(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2})(\.\d+)?\s*([+-]\d{2}:?\d{2}|Z)?", s)
    if not m:
        return None
    frac = (m.group(3) or "")[:7]
    tz = m.group(4) or "+00:00"
    if tz == "Z":
        tz = "+00:00"
    if ":" not in tz:
        tz = tz[:3] + ":" + tz[3:]
    try:
        d = dt.datetime.fromisoformat("%sT%s%s%s" % (m.group(1), m.group(2), frac, tz))
    except ValueError:
        return None
    return int(d.timestamp() * 1000)


def local_hm(ms, cfg):
    d = dt.datetime.fromtimestamp(ms / 1000, dt.timezone.utc) + dt.timedelta(hours=cfg["tz_offset_hours"])
    return d.strftime("%d.%m %H:%M")


def in_quiet_hours(cfg, t=None):
    d = dt.datetime.fromtimestamp(t or time.time(), dt.timezone.utc) + dt.timedelta(hours=cfg["tz_offset_hours"])
    a, b = cfg["quiet_start_hour"], cfg["quiet_end_hour"]
    if a == b:
        return False
    return (a <= d.hour < b) if a < b else (d.hour >= a or d.hour < b)


def is_trivial(m):
    if m.get("media_type"):
        return False
    text = (m.get("content") or "").strip().lower().rstrip("!.)")
    return len(text) == 0 or text in TRIVIAL


# ---------- reading new messages ----------

def fetch_new(cfg, state, names_cache):
    con = connect_ro(os.path.join(cfg["store_dir"], "messages.db"))
    try:
        cursor = state.data["cursor"]
        if cursor is None:
            # First start: begin from now, do not analyse old history.
            r = con.execute("SELECT MAX(received_at) FROM messages").fetchone()
            state.data["cursor"] = r[0] or now_ms()
            log("first start, cursor set to %s" % state.data["cursor"])
            return []
        rows = con.execute(
            "SELECT id, chat_jid, sender, content, timestamp, is_from_me, media_type, filename, received_at "
            "FROM messages WHERE received_at > ? ORDER BY received_at LIMIT 2000", (cursor,)).fetchall()
    finally:
        con.close()
    if not rows:
        return []
    chats = chat_names(cfg["store_dir"])
    fired = set(state.data["fired_keys"])
    queued = {m["key"] for m in state.data["pending"]}
    max_age = cfg["max_message_age_hours"] * 3600 * 1000
    out = []
    for r in rows:
        state.data["cursor"] = max(state.data["cursor"], r["received_at"])
        key = "%s|%s" % (r["chat_jid"], r["id"])
        if key in fired or key in queued:
            continue
        name, last = chats.get(r["chat_jid"], ("", None))
        cat = classify(cfg, r["chat_jid"], name, parse_ts(last))
        if not cat:
            continue
        ts = parse_ts(r["timestamp"]) or r["received_at"]
        if r["received_at"] - ts > max_age:
            continue  # old history delivered by a sync, not news
        out.append({
            "key": key, "id": r["id"], "chat_jid": r["chat_jid"], "chat_name": display_chat_name(r["chat_jid"], name, names_cache),
            "category": cat, "sender": "Нұрислам (өзі)" if r["is_from_me"] else names_cache.resolve(r["sender"]),
            "from_me": bool(r["is_from_me"]), "content": r["content"] or "", "media_type": r["media_type"] or "",
            "filename": r["filename"] or "", "ts": ts, "received_at": r["received_at"],
        })
    return out


def context_for(cfg, chat_jid, before_ms, exclude, names_cache):
    n = cfg["context_messages"]
    if n <= 0:
        return []
    con = connect_ro(os.path.join(cfg["store_dir"], "messages.db"))
    try:
        rows = con.execute(
            "SELECT id, sender, content, timestamp, is_from_me, media_type FROM messages "
            "WHERE chat_jid = ? AND received_at IS NOT NULL AND received_at < ? "
            "ORDER BY received_at DESC LIMIT ?", (chat_jid, before_ms, n + len(exclude))).fetchall()
    finally:
        con.close()
    out = []
    for r in reversed(rows):
        if r["id"] in exclude:
            continue
        out.append({"sender": "Нұрислам (өзі)" if r["is_from_me"] else names_cache.resolve(r["sender"]),
                    "content": r["content"] or "", "media_type": r["media_type"] or "",
                    "ts": parse_ts(r["timestamp"]) or 0})
    return out[-n:]


# ---------- payload ----------

CAT_TITLE = {"FAMILY": "ОТБАСЫ", "SAPARLASTAR": "САПАРЛАСТАР", "WORK_GROUP": "314 ЖҰМЫС ТОБЫ",
             "DIRECT": "ЖЕКЕ ЧАТ"}


def fmt_line(m, cfg):
    text = (m.get("content") or "").replace("\n", " ⏎ ")
    mt = m.get("media_type") or ""
    if mt == "audio":
        body = "[аудио хабар — оқылмайды]"
    elif mt:
        body = "[%s%s] %s" % (mt, (": " + m["filename"]) if m.get("filename") else "", text)
    else:
        body = text
    return "%s | %s: %s" % (local_hm(m["ts"], cfg), m["sender"], body.strip())


def build_payload(cfg, batch, health_notes, names_cache):
    first = min(m["received_at"] for m in batch) if batch else now_ms()
    head = ["WA-BATCH v1",
            "batch_id: %s" % uuid.uuid4().hex[:12],
            "sent_at: %s (Қызылорда)" % local_hm(now_ms(), cfg),
            "new_messages: %d" % len(batch)]
    if batch:
        head.append("oldest_message_at: %s" % local_hm(min(m["ts"] for m in batch), cfg))
        head.append("first_received_at: %s" % local_hm(first, cfg))
    for h in health_notes:
        head.append("HEALTH: %s" % h)
    parts = ["\n".join(head)]
    by_chat = {}
    for m in batch:
        by_chat.setdefault(m["chat_jid"], []).append(m)
    order = {"FAMILY": 0, "SAPARLASTAR": 1, "DIRECT": 2, "WORK_GROUP": 3}
    for jid, msgs in sorted(by_chat.items(), key=lambda kv: (order.get(kv[1][0]["category"], 9), kv[1][0]["ts"])):
        msgs.sort(key=lambda m: m["ts"])
        first_m = msgs[0]
        sec = ["", "=== [%s] %s | chat_jid=%s ===" % (CAT_TITLE[first_m["category"]], first_m["chat_name"], jid)]
        ctx = context_for(cfg, jid, first_m["received_at"], {m["id"] for m in msgs}, names_cache)
        if ctx:
            sec.append("-- бұрынғы хабарлар (контекст, бұрын талданған) --")
            sec += [fmt_line(c, cfg) for c in ctx]
            sec.append("-- ЖАҢА --")
        for m in msgs:
            line = fmt_line(m, cfg)
            if m.get("media_type") and m["media_type"] != "audio":
                line += "  (message_id=%s)" % m["id"]
            sec.append(line)
        parts.append("\n".join(sec))
    text = "\n".join(parts)
    limit = cfg["max_payload_chars"]
    if len(text) > limit:
        text = text[: limit - 200] + "\n\n[ҚЫСҚАРТЫЛДЫ: хабарлар тым көп, қалғанын WhatsApp-тан оқы]"
    return text


# ---------- firing ----------

def fire(cfg, state, text):
    if not cfg["fire_url"]:
        log("fire_url is not set; dry run. Payload:\n" + text)
        return True, "dry-run"
    with open(cfg["token_file"], encoding="utf-8") as f:
        token = f.read().strip()
    req = urllib.request.Request(
        cfg["fire_url"], data=json.dumps({"text": text}).encode("utf-8"), method="POST",
        headers={"Authorization": "Bearer " + token, "anthropic-version": cfg["anthropic_version"],
                 "anthropic-beta": cfg["anthropic_beta"], "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            body = json.loads(resp.read().decode("utf-8") or "{}")
            return True, body.get("claude_code_session_id", "")
    except urllib.error.HTTPError as e:
        detail = e.read().decode("utf-8", "replace")[:300]
        if e.code == 429:
            wait = int(e.headers.get("Retry-After", "300"))
            state.data["fire_times"].append(time.time() + wait - 3600)  # block until reset
            log("429 rate limited, retry after %ss: %s" % (wait, detail))
        elif e.code in (401, 403):
            state.data["auth_failed_until"] = time.time() + 600
            log("AUTH ERROR %s (token wrong or revoked?): %s" % (e.code, detail))
        else:
            log("fire failed HTTP %s: %s" % (e.code, detail))
        return False, ""
    except Exception as e:
        log("fire failed: %s" % e)
        return False, ""


def can_fire(cfg, state):
    t = time.time()
    if t < state.data.get("auth_failed_until", 0):
        return False
    times = [x for x in state.data["fire_times"] if x > t - 3600]
    state.data["fire_times"] = times
    if len(times) >= cfg["max_fires_per_hour"]:
        return False
    if times and t - max(times) < cfg["min_seconds_between_fires"]:
        return False
    return True


# ---------- health ----------

def check_health(cfg, state):
    notes = []
    try:
        con = connect_ro(os.path.join(cfg["store_dir"], "messages.db"))
        try:
            rows = {r["key"]: (r["value"], r["updated_at"]) for r in con.execute(
                "SELECT key, value, updated_at FROM bridge_status")}
        finally:
            con.close()
    except Exception as e:
        rows = None
        problem = {"db": "messages.db оқылмады: %s" % e}
    if rows is not None:
        problem = {}
        hb = rows.get("heartbeat")
        if not hb or now_ms() - (hb[1] or 0) > cfg["health_heartbeat_stale_minutes"] * 60000:
            problem["heartbeat"] = "bridge процесі жауап бермей тұр (heartbeat жоқ)"
        state_v, state_at = rows.get("state", ("unknown", None))
        if state_v in PROBLEM_STATES:
            problem["state"] = "WhatsApp сессиясы: %s" % state_v
        elif state_v in ("disconnected", "keepalive_timeout") and state_at and \
                now_ms() - state_at > cfg["health_disconnected_minutes"] * 60000:
            problem["state"] = "WhatsApp %d минуттан бері қосылмай тұр (%s)" % (
                (now_ms() - state_at) // 60000, state_v)
        und = rows.get("undecryptable", ("0", None))[0]
        sf = rows.get("store_failures", ("0", None))[0]
        if "_undecryptable_seen" not in state.data["health"]:
            # First run: take today's counters as the baseline, report only growth.
            state.data["health"]["_undecryptable_seen"] = und
            state.data["health"]["_store_failures_seen"] = sf
        prev_und = state.data["health"].get("_undecryptable_seen", "0")
        if und != prev_und and int(und or 0) > int(prev_und or 0):
            notes.append("%s хабар шифры ашылмай жоғалды (соңғысы: %s)" % (
                int(und) - int(prev_und), rows.get("last_undecryptable", ("?",))[0]))
        state.data["health"]["_undecryptable_seen"] = und
        prev_sf = state.data["health"].get("_store_failures_seen", "0")
        if int(sf or 0) > int(prev_sf or 0):
            notes.append("%s хабар базаға сақталмады (%s)" % (
                int(sf) - int(prev_sf), rows.get("last_store_error", ("?",))[0]))
        state.data["health"]["_store_failures_seen"] = sf
    reported = state.data["health"].get("_problems", {})
    for k, v in problem.items():
        if reported.get(k) != v:
            notes.append("🔴 " + v)
    for k in reported:
        if k not in problem:
            notes.append("✅ қалпына келді: " + reported[k])
    state.data["health"]["_problems"] = problem
    if notes:
        log("health: " + " | ".join(notes))
        state.data["pending_health"].extend(notes)


# ---------- main loop ----------

def run(cfg):
    state = State(cfg["state_file"])
    names_cache = Names(cfg["store_dir"])
    last_health = 0
    log("watcher started (fire_url %s)" % ("set" if cfg["fire_url"] else "NOT set: dry run"))
    while True:
        try:
            if time.time() - last_health > 60:
                check_health(cfg, state)
                last_health = time.time()
                names_cache.cache.clear()
            new = fetch_new(cfg, state, names_cache)
            if new:
                state.data["pending"].extend(new)
                log("queued %d new message(s), pending %d" % (len(new), len(state.data["pending"])))
            pending = state.data["pending"]
            triggers = [m for m in pending if not m["from_me"] and not is_trivial(m)]
            health = state.data["pending_health"]
            due = False
            if triggers and now_ms() - min(m["received_at"] for m in triggers) >= cfg["batch_seconds"] * 1000:
                due = True
            if health:
                due = True
            if not triggers and pending and not health:
                # Only own or trivial messages: nothing to analyse. Drop them
                # once they are older than the batch window.
                old = [m for m in pending if now_ms() - m["received_at"] > cfg["batch_seconds"] * 1000]
                if old:
                    state.data["fired_keys"] = (state.data["fired_keys"] + [m["key"] for m in old])[-5000:]
                    state.data["pending"] = [m for m in pending if m not in old]
            if due and not in_quiet_hours(cfg) and can_fire(cfg, state):
                batch = list(pending) if triggers else []
                text = build_payload(cfg, batch, health, names_cache)
                ok, session = fire(cfg, state, text)
                if ok:
                    t = time.time()
                    state.data["fire_times"].append(t)
                    state.data["fired_keys"] = (state.data["fired_keys"] + [m["key"] for m in batch])[-5000:]
                    sent = {m["key"] for m in batch}
                    state.data["pending"] = [m for m in state.data["pending"] if m["key"] not in sent]
                    state.data["pending_health"] = []
                    entry = {"fired_at": int(t * 1000), "messages": len(batch), "health": len(health),
                             "session": session, "chars": len(text)}
                    if batch:
                        entry["oldest_ts"] = min(m["ts"] for m in batch)
                        entry["first_received_at"] = min(m["received_at"] for m in batch)
                        entry["max_bridge_lag_ms"] = max(m["received_at"] - m["ts"] for m in batch)
                    with open(cfg["log_file"], "a", encoding="utf-8") as f:
                        f.write(json.dumps(entry) + "\n")
                    log("fired: %d message(s), %d health note(s), session %s" % (len(batch), len(health), session))
            state.save()
        except Exception as e:
            log("loop error: %s" % e)
        time.sleep(cfg["poll_seconds"])


def list_chats(cfg):
    chats = chat_names(cfg["store_dir"])
    rows = []
    for jid, (name, last) in chats.items():
        cat = classify(cfg, jid, name, parse_ts(last))
        if cat and cat != "DIRECT":
            rows.append((cat, name, jid, last))
    for cat, name, jid, last in sorted(rows):
        print("%-12s %-40s %s  last=%s" % (cat, name[:40], jid, last))
    direct = sum(1 for jid, (n, l) in chats.items() if classify(cfg, jid, n, parse_ts(l)) == "DIRECT")
    print("DIRECT chats watched: %d" % direct)


def stats(cfg):
    if not os.path.exists(cfg["log_file"]):
        print("no fires yet")
        return
    entries = [json.loads(l) for l in open(cfg["log_file"], encoding="utf-8") if l.strip()]
    msg = [e for e in entries if e.get("messages")]
    print("fires: %d (with messages: %d)" % (len(entries), len(msg)))
    if msg:
        waits = [(e["fired_at"] - e["oldest_ts"]) / 1000 for e in msg]
        lags = [e.get("max_bridge_lag_ms", 0) / 1000 for e in msg]
        print("message -> fire: avg %.0fs, max %.0fs" % (sum(waits) / len(waits), max(waits)))
        print("bridge lag (message -> saved): max %.0fs" % max(lags))
        print("messages sent: %d, avg payload %d chars" % (
            sum(e["messages"] for e in msg), sum(e["chars"] for e in msg) / len(msg)))
    day = int(time.time() * 1000) - 86400000
    print("fires in last 24h: %d" % sum(1 for e in entries if e["fired_at"] > day))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default=os.path.join(HERE, "config.json"))
    ap.add_argument("--list-chats", action="store_true")
    ap.add_argument("--stats", action="store_true")
    args = ap.parse_args()
    cfg = load_config(args.config)
    if args.list_chats:
        list_chats(cfg)
    elif args.stats:
        stats(cfg)
    else:
        run(cfg)


if __name__ == "__main__":
    main()
