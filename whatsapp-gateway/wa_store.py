"""Read-only access to the bridge's SQLite stores (messages.db, whatsapp.db).

Shared by the gateway's dispatcher and REST API. Every connection is opened
read-only, so the gateway can never damage the bridge's data.
"""

import datetime as dt
import mimetypes
import os
import re
import sqlite3


def connect_ro(path):
    con = sqlite3.connect("file:%s?mode=ro" % path, uri=True, timeout=10)
    con.row_factory = sqlite3.Row
    return con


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


def iso(ms):
    if ms is None:
        return None
    return dt.datetime.fromtimestamp(ms / 1000, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


MEDIA_TYPES = {"image": "image", "video": "video", "audio": "audio", "document": "file", "sticker": "image"}


def guess_mime(media_type, filename):
    mime = mimetypes.guess_type(filename or "")[0]
    if mime:
        return mime
    return {"image": "image/jpeg", "video": "video/mp4", "audio": "audio/ogg"}.get(media_type, "application/octet-stream")


class Store:
    def __init__(self, store_dir):
        self.store_dir = store_dir
        self.messages_db = os.path.join(store_dir, "messages.db")
        self.wa_db = os.path.join(store_dir, "whatsapp.db")
        self._cache = {}

    # ---------- identities ----------

    def identity(self, jid):
        """(phone digits or None, display name or None) for a user/chat JID or bare user id."""
        if not jid:
            return None, None
        if jid in self._cache:
            return self._cache[jid]
        user = jid.split("@")[0].split(":")[0]
        server = jid.split("@")[1] if "@" in jid else ""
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
                keys = [user + "@lid", jid]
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
        except sqlite3.Error:
            pass
        self._cache[jid] = (pn, name)
        return pn, name

    def clear_cache(self):
        self._cache.clear()

    def jids_matching(self, query):
        """Chat JIDs (phone and LID forms) whose contact name or number matches."""
        if not query:
            return []
        out = set()
        q = "%" + query.lower() + "%"
        digits = "".join(ch for ch in query if ch.isdigit())
        try:
            w = connect_ro(self.wa_db)
            try:
                jids = {r[0] for r in w.execute(
                    "SELECT DISTINCT their_jid FROM whatsmeow_contacts WHERE "
                    "LOWER(COALESCE(full_name,'')) LIKE ? OR LOWER(COALESCE(first_name,'')) LIKE ? "
                    "OR LOWER(COALESCE(push_name,'')) LIKE ? OR LOWER(COALESCE(business_name,'')) LIKE ?",
                    (q, q, q, q)) if r[0]}
                if len(digits) >= 5:
                    for r in w.execute("SELECT lid FROM whatsmeow_lid_map WHERE pn LIKE ?", ("%" + digits + "%",)):
                        jids.add(r[0] if "@" in r[0] else r[0] + "@lid")
                    for r in w.execute("SELECT DISTINCT their_jid FROM whatsmeow_contacts WHERE their_jid LIKE ?",
                                       ("%" + digits + "%",)):
                        jids.add(r[0])
                for j in list(jids):
                    out.add(j)
                    user = j.split("@")[0]
                    if j.endswith("@s.whatsapp.net"):
                        for r in w.execute("SELECT lid FROM whatsmeow_lid_map WHERE pn IN (?, ?)", (user, j)):
                            out.add(r[0] if "@" in r[0] else r[0] + "@lid")
                    elif j.endswith("@lid"):
                        for r in w.execute("SELECT pn FROM whatsmeow_lid_map WHERE lid IN (?, ?)", (user, j)):
                            out.add(r[0] if "@" in r[0] else r[0] + "@s.whatsapp.net")
            finally:
                w.close()
        except sqlite3.Error:
            pass
        return sorted(out)

    # ---------- chats ----------

    def chat_obj(self, jid, stored_name):
        is_group = jid.endswith("@g.us")
        phone, name = (None, None) if is_group else self.identity(jid)
        if is_group or (stored_name and not stored_name.isdigit() and stored_name != jid):
            name = stored_name or name
        return {"id": jid, "name": name or (("+" + phone) if phone else jid), "is_group": is_group,
                "phone": phone}

    def list_chats(self, query=None, limit=50, offset=0):
        con = connect_ro(self.messages_db)
        try:
            sql = "SELECT jid, name, last_message_time FROM chats"
            params = []
            if query:
                extra = self.jids_matching(query)
                sql += " WHERE (LOWER(COALESCE(name,'')) LIKE LOWER(?) OR jid LIKE ?"
                params += ["%" + query + "%", "%" + query + "%"]
                if extra:
                    sql += " OR jid IN (%s)" % ",".join("?" * len(extra))
                    params += extra
                sql += ")"
            sql += " ORDER BY last_message_time DESC LIMIT ? OFFSET ?"
            params += [limit, offset]
            rows = con.execute(sql, params).fetchall()
        finally:
            con.close()
        out = []
        for r in rows:
            c = self.chat_obj(r["jid"], r["name"])
            c["last_message_at"] = iso(parse_ts(r["last_message_time"]))
            out.append(c)
        return out

    def chat_names(self):
        con = connect_ro(self.messages_db)
        try:
            return {r["jid"]: r["name"] for r in con.execute("SELECT jid, name FROM chats")}
        finally:
            con.close()

    def contacts(self, query=None, limit=50):
        out, seen = [], set()
        jids = self.jids_matching(query) if query else []
        if not query:
            try:
                w = connect_ro(self.wa_db)
                try:
                    jids = [r[0] for r in w.execute(
                        "SELECT DISTINCT their_jid FROM whatsmeow_contacts WHERE their_jid LIKE '%@s.whatsapp.net' "
                        "LIMIT ?", (limit,))]
                finally:
                    w.close()
            except sqlite3.Error:
                jids = []
        for j in jids:
            phone, name = self.identity(j)
            key = phone or j
            if key in seen:
                continue
            seen.add(key)
            out.append({"id": j, "phone": phone, "name": name})
            if len(out) >= limit:
                break
        return out

    # ---------- messages ----------

    def message_obj(self, row, chat_name=None, media_url_fn=None):
        """A message in the Radist-compatible shape."""
        chat_jid = row["chat_jid"]
        ts = parse_ts(row["timestamp"]) or row["received_at"]
        mt = row["media_type"] or ""
        direction = "outbound" if row["is_from_me"] else "inbound"
        a_phone, a_name = self.identity(row["sender"]) if row["sender"] else (None, None)
        msg = {
            "message_id": row["id"],
            "source_message_id": row["id"],
            "chat_id": chat_jid,
            "direction": direction,
            "message_type": MEDIA_TYPES.get(mt, mt) if mt else "text",
            "author": {"id": row["sender"], "name": a_name, "phone": a_phone, "external_id": None},
            "created_at": iso(ts),
            "received_at": iso(row["received_at"]) if row["received_at"] else None,
            "delivered_at": None, "read_at": None, "error_at": None,
        }
        text = row["content"] or ""
        if mt:
            key = MEDIA_TYPES.get(mt, "file")
            media = {"caption": text or None, "filename": row["filename"] or None,
                     "mime_type": guess_mime(mt, row["filename"])}
            if media_url_fn:
                media["url"] = media_url_fn(chat_jid, row["id"])
            msg[key] = media
        else:
            msg["text"] = {"text": text}
        return msg

    def new_messages(self, after_received_at, limit=500):
        con = connect_ro(self.messages_db)
        try:
            return con.execute(
                "SELECT id, chat_jid, sender, content, timestamp, is_from_me, media_type, filename, received_at "
                "FROM messages WHERE received_at > ? ORDER BY received_at LIMIT ?",
                (after_received_at, limit)).fetchall()
        finally:
            con.close()

    def max_received_at(self):
        con = connect_ro(self.messages_db)
        try:
            return con.execute("SELECT MAX(received_at) FROM messages").fetchone()[0]
        finally:
            con.close()

    def chat_messages(self, chat_jid, limit=50, before_ms=None):
        con = connect_ro(self.messages_db)
        try:
            rows = con.execute(
                "SELECT id, chat_jid, sender, content, timestamp, is_from_me, media_type, filename, received_at "
                "FROM messages WHERE chat_jid = ? ORDER BY timestamp DESC LIMIT ?",
                (chat_jid, limit * 4 if before_ms else limit)).fetchall()
        finally:
            con.close()
        if before_ms:
            rows = [r for r in rows if (parse_ts(r["timestamp"]) or 0) < before_ms][:limit]
        return list(reversed(rows))

    def bridge_status(self):
        con = connect_ro(self.messages_db)
        try:
            return {r["key"]: {"value": r["value"], "updated_at": r["updated_at"]}
                    for r in con.execute("SELECT key, value, updated_at FROM bridge_status")}
        except sqlite3.Error:
            return {}
        finally:
            con.close()
