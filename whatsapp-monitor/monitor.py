#!/usr/bin/env python3
"""WhatsApp server monitor: a Telegram message as soon as something breaks.

Runs on the VPS every minute, without any AI and with the standard library
only. It checks:

- services (wa-bridge, wa-gateway, wa-sessions, wa-mcp, caddy): stopped,
  failed, or crash-looping (restarting again and again);
- the gateway answers on 127.0.0.1, and the public address answers through
  Caddy (DNS, HTTPS certificate);
- the main number: its state and heartbeat in the bridge's messages.db;
- every extra number from the sessions manager: logged out, needs a QR,
  banned, disconnected for long. The message carries the number's secret QR
  link, so it can be rescanned from the phone at once;
- free disk space.

A problem is reported once it has lasted grace_seconds, then reminded every
remind_hours while it lasts, and a "fixed" message follows when it is gone.
Quiet hours (00:00-08:00 at utc_offset_hours): only critical problems (the
whole service down) are sent; everything else waits for one morning summary.

  python3 -I monitor.py --config monitor.json            run
  python3 -I monitor.py --config monitor.json --once     check once, print, send nothing
  python3 -I monitor.py --config monitor.json --setup    ask the bot token (hidden), find the chat, send a test
  python3 -I monitor.py --config monitor.json --find-chat-id
  python3 -I monitor.py --config monitor.json --test     send a test message
"""

import argparse
import datetime as dt
import hashlib
import hmac
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))

DEFAULTS = {
    "services": ["wa-bridge", "wa-gateway", "wa-sessions", "wa-mcp", "caddy"],
    "critical_services": ["wa-bridge", "wa-gateway", "caddy"],
    "gateway_local_url": "http://127.0.0.1:8090/healthz",
    "public_url": "https://wa.314online.kz/healthz",
    "public_base_url": "https://wa.314online.kz",
    "sessions_url": "http://127.0.0.1:8081/sessions",
    "main_store": os.path.join(HERE, "..", "whatsapp-bridge", "store", "messages.db"),
    "gateway_keys_file": "~/.config/wa-gateway/keys.json",
    "secrets_file": "~/.config/wa-monitor/secrets.json",
    "state_file": os.path.join(HERE, "state.json"),
    "server_name": "WhatsApp сервері",
    "interval_seconds": 60,
    "grace_seconds": 120,
    "disconnect_grace_seconds": 300,
    "remind_hours": 3,
    "crash_loop_restarts": 3,
    "crash_loop_window_seconds": 600,
    "utc_offset_hours": 5,
    "quiet_start_hour": 0,
    "quiet_end_hour": 8,
    "critical_in_quiet_hours": True,
    "disk_path": "/",
    "disk_min_free_percent": 10,
}

QR_STATES = {"needs_qr", "qr_timeout", "logged_out", "pair_error", "passkey_confirm", "passkey_request"}
BAN_STATES = {"temporary_ban", "stream_replaced", "client_outdated", "connect_failure"}
TRANSIENT = {"connecting", "paired", "disconnected", "keepalive_timeout"}


def log(msg):
    print("%s %s" % (time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), msg), flush=True)


def load_json(path, default):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return default


def save_json(path, data, mode=0o644):
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    tmp = path + ".tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=1)
    os.replace(tmp, path)


def load_config(path):
    cfg = dict(DEFAULTS)
    if path and os.path.exists(path):
        cfg.update(load_json(path, {}))
    for k in ("gateway_keys_file", "secrets_file"):
        cfg[k] = os.path.expanduser(cfg[k])
    return cfg


def http_get(url, timeout=10):
    """(status, body) for any HTTP answer, (None, error) when nothing answered."""
    req = urllib.request.Request(url, headers={"User-Agent": "wa-monitor/1"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read(65536).decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        return e.code, ""
    except Exception as e:
        return None, str(e)[:200]


def problem(key, title, what, todo, critical=False, grace=None, extra=None):
    return {"key": key, "title": title, "what": what, "todo": todo, "critical": critical,
            "grace": grace, "extra": extra}


# ---------- checks ----------

class Checker:
    def __init__(self, cfg, state):
        self.cfg, self.state = cfg, state

    def run(self):
        out = []
        for fn in (self.services, self.http, self.main_number, self.extra_numbers, self.disk):
            try:
                out.extend(fn())
            except Exception as e:  # a broken check must not stop the others
                log("check %s failed: %s" % (fn.__name__, e))
        return out

    def services(self):
        out = []
        hist = self.state.setdefault("restarts", {})
        now = time.time()
        for svc in self.cfg["services"]:
            r = subprocess.run(["systemctl", "show", svc, "-p", "ActiveState,SubState,NRestarts,LoadState"],
                               capture_output=True, text=True, timeout=15)
            props = dict(line.split("=", 1) for line in r.stdout.splitlines() if "=" in line)
            if props.get("LoadState") == "not-found":
                continue  # service not installed on this server
            active, sub = props.get("ActiveState", "?"), props.get("SubState", "?")
            try:
                restarts = int(props.get("NRestarts") or 0)
            except ValueError:
                restarts = 0
            # Restart history only while the service is up: a crash loop that is
            # already reported as "not working" must not be reported twice.
            if active == "active" and sub != "auto-restart":
                h = [x for x in hist.get(svc, []) if now - x[0] <= self.cfg["crash_loop_window_seconds"]]
                h.append([now, restarts])
            else:
                h = []
            hist[svc] = h
            recent = (h[-1][1] - h[0][1]) if h else 0
            critical = svc in self.cfg["critical_services"]
            todo = ("Осы хабарды Claude-қа жібер, немесе серверде қара: "
                    "journalctl -u %s -n 40 --no-pager" % svc)
            if active != "active" or sub == "auto-restart":
                what = {"failed": "сервис құлап, тоқтап қалды", "inactive": "сервис тоқтап тұр",
                        "activating": "сервис іске қосыла алмай, қайта-қайта құлап жатыр"}.get(
                    active, "сервис күйі: %s/%s" % (active, sub))
                out.append(problem("svc:" + svc, "%s істемей тұр" % svc, what, todo, critical,
                                   extra=self.last_logs(svc)))
            elif recent >= self.cfg["crash_loop_restarts"]:
                out.append(problem("loop:" + svc, "%s қайта-қайта құлап жатыр" % svc,
                                   "соңғы %d минутта %d рет қайта іске қосылды" % (
                                       self.cfg["crash_loop_window_seconds"] // 60, recent),
                                   todo, critical, grace=0, extra=self.last_logs(svc)))
        return out

    def last_logs(self, svc):
        try:
            r = subprocess.run(["journalctl", "-u", svc, "-n", "6", "--no-pager", "-o", "cat"],
                               capture_output=True, text=True, timeout=15)
            text = r.stdout.strip()
        except Exception:
            return None
        if not text:
            return None
        return text[-700:]

    def http(self):
        out = []
        status, err = http_get(self.cfg["gateway_local_url"])
        if status is None:
            out.append(problem("http:local", "Gateway жауап бермейді",
                               "127.0.0.1-дегі gateway сұрауға жауап бермеді (%s)" % err,
                               "CRM-дер мен панель істемейді. Осы хабарды Claude-қа жібер.", critical=True))
            return out  # the public check would only repeat this
        if self.cfg.get("public_url"):
            status, err = http_get(self.cfg["public_url"], timeout=20)
            if status is None or status >= 500:
                out.append(problem("http:public", "Сайт сырттан ашылмайды",
                                   "%s жауап бермеді (%s)" % (self.cfg["public_url"], err or status),
                                   "Caddy, DNS немесе HTTPS сертификаты ақаулы болуы мүмкін. "
                                   "Серверде: systemctl status caddy --no-pager", critical=True))
        return out

    def main_number(self):
        path = self.cfg["main_store"]
        if not os.path.exists(path):
            return []
        con = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=10)
        try:
            st = {r[0]: (r[1], r[2]) for r in con.execute("SELECT key, value, updated_at FROM bridge_status")}
        finally:
            con.close()
        state = (st.get("state") or ("unknown", 0))[0]
        hb = (st.get("heartbeat") or (None, 0))[1] or 0
        out = []
        name = "Негізгі нөмір"
        if time.time() * 1000 - hb > 3 * 60 * 1000:
            out.append(problem("main:heartbeat", "%s: bridge жауап бермейді" % name,
                               "bridge 3 минуттан бері өзі туралы белгі жазбады",
                               "Серверде: systemctl status wa-bridge --no-pager. Осы хабарды Claude-қа жібер.",
                               critical=True))
        elif state in QR_STATES:
            out.append(problem("main:qr", "%s WhatsApp-тан шығарылды" % name,
                               "телефонда байланыстырылған құрылғы өшірілген (күйі: %s)" % state,
                               "Жаңа QR керек. Claude-қа жаз, QR шығаратын командаларды береді.", critical=True))
        elif state in BAN_STATES:
            out.append(problem("main:ban", "%s: WhatsApp байланысы бұзылды" % name,
                               "күйі: %s" % state,
                               "Нөмірді басқа жерде (WhatsApp Web) ашпа. Осы хабарды Claude-қа жібер.",
                               critical=True))
        elif state in TRANSIENT:
            out.append(problem("main:disconnected", "%s: байланыс үзілді" % name,
                               "bridge WhatsApp-қа қайта қосыла алмай тұр (күйі: %s)" % state,
                               "Телефонда интернет пен WhatsApp бар екенін тексер.",
                               critical=False, grace=self.cfg["disconnect_grace_seconds"]))
        return out

    def connect_link(self, cid):
        keys = load_json(self.cfg["gateway_keys_file"], {})
        secret = keys.get("media_secret")
        if not secret:
            return self.cfg["public_base_url"].rstrip("/") + "/panel"
        token = hmac.new(secret.encode(), ("connect|%s" % cid).encode(), hashlib.sha256).hexdigest()[:40]
        return "%s/connect/%s?t=%s" % (self.cfg["public_base_url"].rstrip("/"), urllib.parse.quote(cid), token)

    def extra_numbers(self):
        status, body = http_get(self.cfg["sessions_url"])
        if status is None:
            return []  # the wa-sessions service check reports this
        try:
            sessions = json.loads(body)
        except ValueError:
            return []
        seen = set(self.state.setdefault("ever_connected", []))
        out = []
        for s in sessions:
            cid = s.get("connection_id")
            if not cid:
                continue
            st = s.get("state") or "unknown"
            label = "«%s»" % (s.get("name") or cid)
            if s.get("phone"):
                label += " (+%s)" % s["phone"]
            if st == "connected":
                seen.add(cid)
                continue
            if cid not in seen:
                continue  # a new number that was never linked: nothing broke yet
            if st in QR_STATES:
                out.append(problem("num:%s:qr" % cid, "%s WhatsApp-тан ажырады" % label,
                                   "нөмірді қайта байланыстыру керек (күйі: %s)" % st,
                                   "QR-ды қайта сканерле: %s\nТелефонда: Настройки → Связанные устройства → "
                                   "Привязка устройства. Бетте «Жаңа QR алу» шықса, оны бас." % self.connect_link(cid)))
            elif st in BAN_STATES:
                out.append(problem("num:%s:ban" % cid, "%s: WhatsApp байланысы бұзылды" % label,
                                   "күйі: %s. %s" % (st, s.get("state_detail") or ""),
                                   "Нөмірді басқа сервиске немесе WhatsApp Web-ке қатар қоспа. "
                                   "Осы хабарды Claude-қа жібер."))
            else:
                out.append(problem("num:%s:down" % cid, "%s: байланыс үзілді" % label,
                                   "нөмір WhatsApp-қа қосыла алмай тұр (күйі: %s)" % st,
                                   "Телефонда интернет пен WhatsApp бар екенін тексер. Панель: %s/panel" %
                                   self.cfg["public_base_url"].rstrip("/"),
                                   grace=self.cfg["disconnect_grace_seconds"]))
        self.state["ever_connected"] = sorted(seen)
        return out

    def disk(self):
        u = shutil.disk_usage(self.cfg["disk_path"])
        free = 100.0 * u.free / u.total
        if free < self.cfg["disk_min_free_percent"]:
            return [problem("disk", "Серверде орын аз қалды",
                            "бос орын %.0f%% (%.1f ГБ)" % (free, u.free / 1e9),
                            "Хабарлар сақталмай қалуы мүмкін. Осы хабарды Claude-қа жібер.", critical=True)]
        return []


# ---------- alerts ----------

class Telegram:
    def __init__(self, cfg):
        self.cfg = cfg

    def secrets(self):
        return load_json(self.cfg["secrets_file"], {})

    def send(self, text):
        s = self.secrets()
        token, chat = s.get("telegram_bot_token"), s.get("telegram_chat_id")
        if not token or not chat:
            log("telegram not set up; message kept: %s" % text.splitlines()[0])
            return False
        data = urllib.parse.urlencode({"chat_id": chat, "text": text[:4000],
                                       "disable_web_page_preview": "true"}).encode()
        req = urllib.request.Request("https://api.telegram.org/bot%s/sendMessage" % token, data=data)
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                return resp.status == 200
        except Exception as e:
            log("telegram send failed: %s" % str(e).replace(token, "***")[:200])
            return False


def local_now(cfg):
    return dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=cfg["utc_offset_hours"])


def in_quiet(cfg):
    h = local_now(cfg).hour
    a, b = cfg["quiet_start_hour"], cfg["quiet_end_hour"]
    return (a <= h < b) if a < b else (h >= a or h < b)


def minutes(sec):
    m = int(sec // 60)
    return "%d мин" % m if m < 120 else "%.1f сағ" % (m / 60)


def alert_text(cfg, p, reminder=False, since=None):
    icon = "🆘" if p["critical"] else "⚠️"
    head = "%s %s: %s" % (icon, cfg["server_name"], p["title"])
    if reminder and since:
        head += " (әлі түзелмеді, %s)" % minutes(time.time() - since)
    lines = [head, "", "Не болды: " + p["what"], "Не істеу керек: " + p["todo"]]
    if p.get("extra"):
        lines += ["", "Соңғы лог:", p["extra"]]
    return "\n".join(lines)


class Monitor:
    def __init__(self, cfg):
        self.cfg = cfg
        self.state = load_json(cfg["state_file"], {})
        self.tg = Telegram(cfg)

    def save(self):
        save_json(self.cfg["state_file"], self.state)

    def step(self):
        now = time.time()
        quiet = in_quiet(self.cfg)
        open_ = self.state.setdefault("problems", {})
        digest = self.state.setdefault("digest", [])
        current = {p["key"]: p for p in Checker(self.cfg, self.state).run()}

        for key, p in current.items():
            rec = open_.setdefault(key, {"first_seen": now, "alerted_at": None, "reminded_at": None})
            rec["title"], rec["critical"] = p["title"], p["critical"]
            grace = self.cfg["grace_seconds"] if p["grace"] is None else p["grace"]
            if now - rec["first_seen"] < grace:
                continue
            can_send = not quiet or (p["critical"] and self.cfg["critical_in_quiet_hours"])
            if rec["alerted_at"] is None:
                if can_send:
                    if self.tg.send(alert_text(self.cfg, p)):
                        rec["alerted_at"] = rec["reminded_at"] = now
                        log("alert sent: %s" % key)
                else:
                    rec["held"] = True
            elif can_send and now - (rec["reminded_at"] or now) >= self.cfg["remind_hours"] * 3600:
                if self.tg.send(alert_text(self.cfg, p, reminder=True, since=rec["first_seen"])):
                    rec["reminded_at"] = now

        for key in [k for k in open_ if k not in current]:
            rec = open_.pop(key)
            took = minutes(now - rec["first_seen"])
            if rec.get("alerted_at"):
                text = "✅ %s: түзелді — %s (%s созылды)" % (self.cfg["server_name"], rec.get("title", key), took)
                if quiet and not rec.get("critical"):
                    digest.append("✅ %s (%s)" % (rec.get("title", key), took))
                elif not self.tg.send(text):
                    digest.append("✅ %s (%s)" % (rec.get("title", key), took))
            elif rec.get("held"):
                digest.append("Түнде болып, өзі түзелді: %s (%s)" % (rec.get("title", key), took))

        if not quiet and digest:
            text = "🌅 %s: түнгі қысқаша есеп\n\n%s" % (self.cfg["server_name"], "\n".join(digest[-30:]))
            if self.tg.send(text):
                self.state["digest"] = []
        self.save()
        return current

    def run(self):
        log("monitor started: %d service(s), every %ds" % (len(self.cfg["services"]), self.cfg["interval_seconds"]))
        while True:
            try:
                self.step()
            except Exception as e:
                log("monitor error: %s" % e)
            time.sleep(self.cfg["interval_seconds"])


def setup(cfg):
    import getpass
    token = getpass.getpass("Telegram bot token (input is hidden): ").strip()
    if ":" not in token:
        sys.exit("this does not look like a bot token (it has the form 123456:ABC...)")
    chats = get_chats(token)
    if len(chats) != 1:
        for cid, name in chats.items():
            print("%s  %s" % (cid, name))
        sys.exit("Expected exactly one chat. Write 'salem' to your bot only from your own Telegram, then run --setup again.")
    chat_id = next(iter(chats))
    os.makedirs(os.path.dirname(cfg["secrets_file"]), mode=0o700, exist_ok=True)
    save_json(cfg["secrets_file"], {"telegram_bot_token": token, "telegram_chat_id": chat_id}, mode=0o600)
    print("saved to %s (chat %s: %s)" % (cfg["secrets_file"], chat_id, chats[chat_id]))
    ok = Telegram(cfg).send("✅ %s: бақылау Telegram-ға қосылды. Ақау болса, осы жерге жазамын." % cfg["server_name"])
    print("test message sent" if ok else "test message was NOT sent")


def get_chats(token):
    try:
        with urllib.request.urlopen("https://api.telegram.org/bot%s/getUpdates" % token, timeout=20) as resp:
            upd = json.loads(resp.read().decode())
    except Exception as e:
        sys.exit("Telegram did not answer: %s" % str(e).replace(token, "***"))
    chats = {}
    for u in upd.get("result", []):
        msg = u.get("message") or u.get("channel_post") or {}
        c = msg.get("chat") or {}
        if c.get("id"):
            chats[c["id"]] = c.get("title") or " ".join(x for x in (c.get("first_name"), c.get("last_name")) if x)
    if not chats:
        sys.exit("No messages yet: open your bot in Telegram, press Start, write 'salem', then run this again.")
    return chats


def find_chat_id(cfg):
    token = Telegram(cfg).secrets().get("telegram_bot_token")
    if not token:
        sys.exit("telegram_bot_token is empty in %s" % cfg["secrets_file"])
    for cid, name in get_chats(token).items():
        print("%s  %s" % (cid, name))
    return


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default=os.path.join(HERE, "monitor.json"))
    ap.add_argument("--once", action="store_true")
    ap.add_argument("--test", action="store_true")
    ap.add_argument("--find-chat-id", action="store_true")
    ap.add_argument("--setup", action="store_true")
    args = ap.parse_args()
    cfg = load_config(args.config)
    if args.setup:
        return setup(cfg)
    if args.find_chat_id:
        return find_chat_id(cfg)
    if args.test:
        ok = Telegram(cfg).send("✅ %s: бақылау Telegram-ға қосылды. Ақау болса, осы жерге жазамын." % cfg["server_name"])
        sys.exit(0 if ok else "test message was not sent (see the line above)")
    if args.once:
        state = load_json(cfg["state_file"], {})
        problems = Checker(cfg, state).run()
        if not problems:
            print("OK: no problems found")
        for p in problems:
            print(alert_text(cfg, p))
            print("-" * 40)
        return
    Monitor(cfg).run()


if __name__ == "__main__":
    main()
