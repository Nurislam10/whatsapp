"""Speech-to-text for WhatsApp voice messages, with a local cache.

Each voice message is sent to the OpenAI transcription API at most once:
the text is stored in whatsapp-bridge/store/transcripts.db keyed by
(chat_jid, message_id), and every later request is answered from there.

The API key is read from the OPENAI_API_KEY environment variable or from
~/.config/wa-transcribe/openai.key (a file with only the key in it).

CLI (no money is spent by these):
    python3 transcribe.py --check-key   # checks the key with a free API call
    python3 transcribe.py --stats       # how many voice messages are cached
"""
import os
import sqlite3
import sys
import threading
import time
from typing import Any, Dict, Optional

import requests

STORE_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "whatsapp-bridge", "store")
CACHE_DB_PATH = os.environ.get("WA_TRANSCRIPTS_DB", os.path.join(STORE_DIR, "transcripts.db"))
KEY_FILE = os.path.expanduser(os.environ.get("WA_OPENAI_KEY_FILE", "~/.config/wa-transcribe/openai.key"))

OPENAI_URL = "https://api.openai.com/v1/audio/transcriptions"
MODEL = os.environ.get("STT_MODEL", "gpt-4o-transcribe")
FALLBACK_MODEL = "whisper-1"  # used only when the main model refuses a long recording
MAX_BYTES = int(24.5 * 1024 * 1024)  # OpenAI accepts files up to 25 MB

PROMPT = (
    "WhatsApp voice message from Kazakhstan. Speech is Kazakh, Russian or mixed. "
    "Terms: НИШ, БИЛ, NIS, BIL, 314, 314online, рассрочка, Kaspi, сынып, пробный тест, "
    "куратор, тариф, ментор, РОП, amoCRM."
)

_locks: Dict[str, threading.Lock] = {}
_locks_guard = threading.Lock()


def _lock_for(key: str) -> threading.Lock:
    with _locks_guard:
        if key not in _locks:
            _locks[key] = threading.Lock()
        return _locks[key]


def _db() -> sqlite3.Connection:
    os.makedirs(os.path.dirname(CACHE_DB_PATH), exist_ok=True)
    conn = sqlite3.connect(CACHE_DB_PATH, timeout=10)
    conn.execute(
        """CREATE TABLE IF NOT EXISTS transcripts (
            chat_jid   TEXT NOT NULL,
            message_id TEXT NOT NULL,
            text       TEXT NOT NULL,
            model      TEXT NOT NULL,
            size_bytes INTEGER,
            created_at TEXT NOT NULL,
            PRIMARY KEY (chat_jid, message_id)
        )"""
    )
    return conn


def get_cached(chat_jid: str, message_id: str) -> Optional[str]:
    """Return the stored transcript, or None. Never calls the API."""
    if not os.path.exists(CACHE_DB_PATH):
        return None
    try:
        conn = sqlite3.connect(CACHE_DB_PATH, timeout=5)
        try:
            row = conn.execute(
                "SELECT text FROM transcripts WHERE chat_jid = ? AND message_id = ?",
                (chat_jid, message_id),
            ).fetchone()
        finally:
            conn.close()
        return row[0] if row else None
    except sqlite3.Error:
        return None


def _api_key() -> Optional[str]:
    key = os.environ.get("OPENAI_API_KEY", "").strip()
    if key:
        return key
    try:
        with open(KEY_FILE, "r", encoding="utf-8") as f:
            key = f.read().strip()
        return key or None
    except OSError:
        return None


def _mime_for(path: str) -> str:
    ext = os.path.splitext(path)[1].lower()
    return {
        ".ogg": "audio/ogg", ".oga": "audio/ogg", ".opus": "audio/ogg",
        ".mp3": "audio/mpeg", ".m4a": "audio/mp4", ".mp4": "audio/mp4",
        ".aac": "audio/aac", ".wav": "audio/wav", ".webm": "audio/webm",
    }.get(ext, "audio/ogg")


def _call_openai(key: str, path: str, model: str) -> str:
    with open(path, "rb") as f:
        resp = requests.post(
            OPENAI_URL,
            headers={"Authorization": f"Bearer {key}"},
            files={"file": (os.path.basename(path), f, _mime_for(path))},
            data={"model": model, "prompt": PROMPT, "response_format": "json"},
            timeout=180,
        )
    try:
        body = resp.json()
    except ValueError:
        body = {}
    if resp.status_code != 200:
        msg = (body.get("error") or {}).get("message", "") if isinstance(body, dict) else ""
        raise RuntimeError(f"OpenAI {resp.status_code}: {msg}"[:300])
    return str(body.get("text", "")).strip()


def transcribe_file(chat_jid: str, message_id: str, path: str) -> Dict[str, Any]:
    """Transcribe an audio file once and cache the text.

    Returns {"success", "text", "cached", "model"} or {"success": False, "message"}.
    """
    cached = get_cached(chat_jid, message_id)
    if cached is not None:
        return {"success": True, "text": cached, "cached": True}

    with _lock_for(f"{chat_jid}|{message_id}"):
        # Another call may have finished while this one waited.
        cached = get_cached(chat_jid, message_id)
        if cached is not None:
            return {"success": True, "text": cached, "cached": True}

        key = _api_key()
        if not key:
            return {"success": False, "message": f"No OpenAI key: set OPENAI_API_KEY or put the key in {KEY_FILE}"}
        try:
            size = os.path.getsize(path)
        except OSError:
            return {"success": False, "message": "Audio file not found on the server"}
        if size < 500:
            return {"success": False, "message": f"Audio file is empty or not downloaded ({size} bytes)"}
        if size > MAX_BYTES:
            return {"success": False, "message": "Audio file is larger than 25 MB"}

        model = MODEL
        try:
            text = _call_openai(key, path, model)
        except RuntimeError as e:
            if any(w in str(e).lower() for w in ("duration", "too long", "maximum")):
                model = FALLBACK_MODEL
                try:
                    text = _call_openai(key, path, model)
                except RuntimeError as e2:
                    return {"success": False, "message": str(e2)}
            else:
                return {"success": False, "message": str(e)}
        except requests.RequestException as e:
            return {"success": False, "message": f"Network error: {e}"[:300]}

        conn = _db()
        try:
            conn.execute(
                "INSERT OR REPLACE INTO transcripts (chat_jid, message_id, text, model, size_bytes, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (chat_jid, message_id, text, model, size, time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())),
            )
            conn.commit()
        finally:
            conn.close()
        return {"success": True, "text": text, "cached": False, "model": model}


def _check_key() -> int:
    key = _api_key()
    if not key:
        print(f"No key found. Put it in {KEY_FILE}")
        return 1
    r = requests.get("https://api.openai.com/v1/models/" + MODEL,
                     headers={"Authorization": f"Bearer {key}"}, timeout=30)
    if r.status_code == 200:
        print(f"OK: key works and {MODEL} is available (nothing was charged)")
        return 0
    print(f"Key check failed: HTTP {r.status_code}")
    return 1


def _stats() -> int:
    if not os.path.exists(CACHE_DB_PATH):
        print("No voice messages transcribed yet")
        return 0
    conn = sqlite3.connect(CACHE_DB_PATH)
    n, size = conn.execute("SELECT COUNT(*), COALESCE(SUM(size_bytes), 0) FROM transcripts").fetchone()
    by_day = conn.execute(
        "SELECT substr(created_at, 1, 10), COUNT(*) FROM transcripts GROUP BY 1 ORDER BY 1 DESC LIMIT 7"
    ).fetchall()
    conn.close()
    print(f"Transcribed voice messages: {n} ({size / 1024 / 1024:.1f} MB of audio)")
    for day, count in by_day:
        print(f"  {day}: {count}")
    return 0


if __name__ == "__main__":
    if "--check-key" in sys.argv:
        sys.exit(_check_key())
    if "--stats" in sys.argv:
        sys.exit(_stats())
    print(__doc__)
