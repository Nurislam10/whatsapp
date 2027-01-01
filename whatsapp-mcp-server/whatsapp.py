import sqlite3
from datetime import datetime
from dataclasses import dataclass
from typing import Optional, List, Tuple
import os.path
import requests
import json
import audio
import transcribe
import documents

MESSAGES_DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'whatsapp-bridge', 'store', 'messages.db')
WHATSAPP_API_BASE_URL = "http://localhost:8080/api"

@dataclass
class Message:
    timestamp: datetime
    sender: str
    content: str
    is_from_me: bool
    chat_jid: str
    id: str
    chat_name: Optional[str] = None
    media_type: Optional[str] = None

@dataclass
class Chat:
    jid: str
    name: Optional[str]
    last_message_time: Optional[datetime]
    last_message: Optional[str] = None
    last_sender: Optional[str] = None
    last_is_from_me: Optional[bool] = None

    @property
    def is_group(self) -> bool:
        """Determine if chat is a group based on JID pattern."""
        return self.jid.endswith("@g.us")

@dataclass
class Contact:
    phone_number: str
    name: Optional[str]
    jid: str

@dataclass
class MessageContext:
    message: Message
    before: List[Message]
    after: List[Message]

import sqlite3 as _sq3, sys as _sys
_STORE = '/home/ubuntu/whatsapp-mcp-app/whatsapp-bridge/store/'
_name_cache = {}

def resolve_name(jid):
    if not jid:
        return jid
    if jid in _name_cache:
        return _name_cache[jid]
    user = jid.split('@')[0].split(':')[0]
    server = jid.split('@')[1] if '@' in jid else ''
    pn, name = None, None
    try:
        w = _sq3.connect('file:' + _STORE + 'whatsapp.db?mode=ro', uri=True, timeout=5)
        try:
            if server != 's.whatsapp.net':
                for key in (user, user + '@lid'):
                    r = w.execute('SELECT pn FROM whatsmeow_lid_map WHERE lid=?', (key,)).fetchone()
                    if r:
                        pn = r[0].split('@')[0]
                        break
            if pn is None and server in ('', 's.whatsapp.net') and user.isdigit() and len(user) <= 13:
                pn = user
            keys = [user + '@lid', jid]
            if pn:
                keys.insert(0, pn + '@s.whatsapp.net')
            for k in keys:
                r = w.execute('SELECT full_name, first_name, push_name, business_name FROM whatsmeow_contacts WHERE their_jid=? LIMIT 1', (k,)).fetchone()
                if r:
                    name = next((x for x in r if x and x.strip()), None)
                    if name:
                        break
        finally:
            w.close()
    except Exception as e:
        print('resolve_name error: %s' % e, file=_sys.stderr)
    if not name:
        try:
            m = _sq3.connect('file:' + _STORE + 'messages.db?mode=ro', uri=True, timeout=5)
            try:
                for k in ([pn + '@s.whatsapp.net'] if pn else []) + [jid]:
                    r = m.execute('SELECT name FROM chats WHERE jid=?', (k,)).fetchone()
                    if r and r[0] and not r[0].isdigit():
                        name = r[0]
                        break
            finally:
                m.close()
        except Exception as e:
            print('resolve_name chats error: %s' % e, file=_sys.stderr)
    if name and pn:
        out = '%s (+%s)' % (name, pn)
    elif name:
        out = name
    elif pn:
        out = '+' + pn
    else:
        out = jid
    _name_cache[jid] = out
    return out

def _jids_matching_name(query):
    """Chat JIDs (phone and LID forms) whose saved contact name or number
    matches the query. LID chats are often stored without a name, so a name
    search on the chats table alone misses them."""
    if not query:
        return []
    out = set()
    q = '%' + query.lower() + '%'
    digits = ''.join(ch for ch in query if ch.isdigit())
    try:
        w = _sq3.connect('file:' + _STORE + 'whatsapp.db?mode=ro', uri=True, timeout=5)
        try:
            rows = w.execute(
                "SELECT DISTINCT their_jid FROM whatsmeow_contacts WHERE "
                "LOWER(COALESCE(full_name,'')) LIKE ? OR LOWER(COALESCE(first_name,'')) LIKE ? "
                "OR LOWER(COALESCE(push_name,'')) LIKE ? OR LOWER(COALESCE(business_name,'')) LIKE ?",
                (q, q, q, q)).fetchall()
            jids = {r[0] for r in rows if r[0]}
            if len(digits) >= 5:
                for (lid, pn) in w.execute('SELECT lid, pn FROM whatsmeow_lid_map WHERE pn LIKE ?', ('%' + digits + '%',)).fetchall():
                    jids.add(lid if '@' in lid else lid + '@lid')
                for (j,) in w.execute('SELECT DISTINCT their_jid FROM whatsmeow_contacts WHERE their_jid LIKE ?', ('%' + digits + '%',)).fetchall():
                    jids.add(j)
            for j in list(jids):
                out.add(j)
                user = j.split('@')[0]
                if j.endswith('@s.whatsapp.net'):
                    for (lid,) in w.execute('SELECT lid FROM whatsmeow_lid_map WHERE pn IN (?, ?)', (user, j)).fetchall():
                        out.add(lid if '@' in lid else lid + '@lid')
                elif j.endswith('@lid'):
                    for (pn,) in w.execute('SELECT pn FROM whatsmeow_lid_map WHERE lid IN (?, ?)', (user, j)).fetchall():
                        out.add(pn if '@' in pn else pn + '@s.whatsapp.net')
        finally:
            w.close()
    except Exception as e:
        print('name search error: %s' % e, file=_sys.stderr)
    return sorted(out)

def get_sender_name(sender_jid: str) -> str:
    return resolve_name(sender_jid)

def _phone_of(jid):
    """Phone number for a chat JID; LID chats are mapped through the LID map."""
    user = jid.split('@')[0]
    if jid.endswith('@lid'):
        out = resolve_name(jid)
        if '(+' in out:
            return out.rsplit('(+', 1)[1].rstrip(')')
        if out.startswith('+'):
            return out[1:]
    return user

def _fix_chat_name(jid, name):
    if jid and jid.endswith('@g.us'):
        return name
    if not name or name.isdigit() or name == jid:
        return resolve_name(jid)
    return name

def format_message(message: Message, show_chat_info: bool = True) -> None:
    """Print a single message with consistent formatting."""
    output = ""
    
    if show_chat_info and message.chat_name:
        output += f"[{message.timestamp:%Y-%m-%d %H:%M:%S}] Chat: {message.chat_name} "
    else:
        output += f"[{message.timestamp:%Y-%m-%d %H:%M:%S}] "
        
    content_prefix = ""
    if hasattr(message, 'media_type') and message.media_type:
        content_prefix = f"[{message.media_type} - Message ID: {message.id} - Chat JID: {message.chat_jid}] "
        if message.media_type == "audio":
            text = transcribe.get_cached(message.chat_jid, message.id)
            if text is not None:
                content_prefix += f"(transcript: {text}) "
        elif message.media_type == "document":
            n = documents.cached_length(message.chat_jid, message.id)
            if n:
                content_prefix += f"(text read: {n} chars, use read_document) "
            elif n == 0:
                content_prefix += "(no text layer) "
    
    try:
        sender_name = get_sender_name(message.sender) if not message.is_from_me else "Me"
        # Text messages carry their ID too, so send_message can reply to them.
        id_tag = "" if content_prefix else f"[Message ID: {message.id}] "
        output += f"From: {sender_name}: {id_tag}{content_prefix}{message.content}\n"
    except Exception as e:
        print(f"Error formatting message: {e}")
    return output

def format_messages_list(messages: List[Message], show_chat_info: bool = True) -> None:
    output = ""
    if not messages:
        output += "No messages to display."
        return output
    
    for message in messages:
        output += format_message(message, show_chat_info)
    return output

def list_messages(
    after: Optional[str] = None,
    before: Optional[str] = None,
    sender_phone_number: Optional[str] = None,
    chat_jid: Optional[str] = None,
    query: Optional[str] = None,
    limit: int = 20,
    page: int = 0,
    include_context: bool = True,
    context_before: int = 1,
    context_after: int = 1
) -> List[Message]:
    """Get messages matching the specified criteria with optional context."""
    try:
        conn = sqlite3.connect(MESSAGES_DB_PATH)
        cursor = conn.cursor()
        
        # Build base query
        query_parts = ["SELECT messages.timestamp, messages.sender, chats.name, messages.content, messages.is_from_me, chats.jid, messages.id, messages.media_type FROM messages"]
        query_parts.append("JOIN chats ON messages.chat_jid = chats.jid")
        where_clauses = []
        params = []
        
        # Add filters
        if after:
            try:
                after = datetime.fromisoformat(after)
            except ValueError:
                raise ValueError(f"Invalid date format for 'after': {after}. Please use ISO-8601 format.")
            
            where_clauses.append("messages.timestamp > ?")
            params.append(after)

        if before:
            try:
                before = datetime.fromisoformat(before)
            except ValueError:
                raise ValueError(f"Invalid date format for 'before': {before}. Please use ISO-8601 format.")
            
            where_clauses.append("messages.timestamp < ?")
            params.append(before)

        if sender_phone_number:
            where_clauses.append("messages.sender = ?")
            params.append(sender_phone_number)
            
        if chat_jid:
            where_clauses.append("messages.chat_jid = ?")
            params.append(chat_jid)
            
        if query:
            where_clauses.append("LOWER(messages.content) LIKE LOWER(?)")
            params.append(f"%{query}%")
            
        if where_clauses:
            query_parts.append("WHERE " + " AND ".join(where_clauses))
            
        # Add pagination
        offset = page * limit
        query_parts.append("ORDER BY messages.timestamp DESC")
        query_parts.append("LIMIT ? OFFSET ?")
        params.extend([limit, offset])
        
        cursor.execute(" ".join(query_parts), tuple(params))
        messages = cursor.fetchall()
        
        result = []
        for msg in messages:
            message = Message(
                timestamp=datetime.fromisoformat(msg[0]),
                sender=msg[1],
                chat_name=msg[2],
                content=msg[3],
                is_from_me=msg[4],
                chat_jid=msg[5],
                id=msg[6],
                media_type=msg[7]
            )
            result.append(message)
            
        if include_context and result:
            # Add context for each message
            messages_with_context = []
            for msg in result:
                context = get_message_context(msg.id, context_before, context_after)
                messages_with_context.extend(context.before)
                messages_with_context.append(context.message)
                messages_with_context.extend(context.after)
            
            return format_messages_list(messages_with_context, show_chat_info=True)
            
        # Format and display messages without context
        return format_messages_list(result, show_chat_info=True)    
        
    except sqlite3.Error as e:
        print(f"Database error: {e}")
        return []
    finally:
        if 'conn' in locals():
            conn.close()


def get_message_context(
    message_id: str,
    before: int = 5,
    after: int = 5
) -> MessageContext:
    """Get context around a specific message."""
    try:
        conn = sqlite3.connect(MESSAGES_DB_PATH)
        cursor = conn.cursor()
        
        # Get the target message first
        cursor.execute("""
            SELECT messages.timestamp, messages.sender, chats.name, messages.content, messages.is_from_me, chats.jid, messages.id, messages.chat_jid, messages.media_type
            FROM messages
            JOIN chats ON messages.chat_jid = chats.jid
            WHERE messages.id = ?
        """, (message_id,))
        msg_data = cursor.fetchone()
        
        if not msg_data:
            raise ValueError(f"Message with ID {message_id} not found")
            
        target_message = Message(
            timestamp=datetime.fromisoformat(msg_data[0]),
            sender=msg_data[1],
            chat_name=msg_data[2],
            content=msg_data[3],
            is_from_me=msg_data[4],
            chat_jid=msg_data[5],
            id=msg_data[6],
            media_type=msg_data[8]
        )
        
        # Get messages before
        cursor.execute("""
            SELECT messages.timestamp, messages.sender, chats.name, messages.content, messages.is_from_me, chats.jid, messages.id, messages.media_type
            FROM messages
            JOIN chats ON messages.chat_jid = chats.jid
            WHERE messages.chat_jid = ? AND messages.timestamp < ?
            ORDER BY messages.timestamp DESC
            LIMIT ?
        """, (msg_data[7], msg_data[0], before))
        
        before_messages = []
        for msg in cursor.fetchall():
            before_messages.append(Message(
                timestamp=datetime.fromisoformat(msg[0]),
                sender=msg[1],
                chat_name=msg[2],
                content=msg[3],
                is_from_me=msg[4],
                chat_jid=msg[5],
                id=msg[6],
                media_type=msg[7]
            ))
        
        # Get messages after
        cursor.execute("""
            SELECT messages.timestamp, messages.sender, chats.name, messages.content, messages.is_from_me, chats.jid, messages.id, messages.media_type
            FROM messages
            JOIN chats ON messages.chat_jid = chats.jid
            WHERE messages.chat_jid = ? AND messages.timestamp > ?
            ORDER BY messages.timestamp ASC
            LIMIT ?
        """, (msg_data[7], msg_data[0], after))
        
        after_messages = []
        for msg in cursor.fetchall():
            after_messages.append(Message(
                timestamp=datetime.fromisoformat(msg[0]),
                sender=msg[1],
                chat_name=msg[2],
                content=msg[3],
                is_from_me=msg[4],
                chat_jid=msg[5],
                id=msg[6],
                media_type=msg[7]
            ))
        
        return MessageContext(
            message=target_message,
            before=before_messages,
            after=after_messages
        )
        
    except sqlite3.Error as e:
        print(f"Database error: {e}")
        raise
    finally:
        if 'conn' in locals():
            conn.close()


def list_chats(
    query: Optional[str] = None,
    limit: int = 20,
    page: int = 0,
    include_last_message: bool = True,
    sort_by: str = "last_active"
) -> List[Chat]:
    """Get chats matching the specified criteria."""
    try:
        conn = sqlite3.connect(MESSAGES_DB_PATH)
        cursor = conn.cursor()
        
        # Build base query
        last_cols = ("messages.content as last_message, messages.sender as last_sender, "
                     "messages.is_from_me as last_is_from_me") if include_last_message else \
                    "NULL as last_message, NULL as last_sender, NULL as last_is_from_me"
        query_parts = ["""
            SELECT
                chats.jid,
                chats.name,
                chats.last_message_time,
                """ + last_cols + """
            FROM chats
        """]
        
        if include_last_message:
            query_parts.append("""
                LEFT JOIN messages ON chats.jid = messages.chat_jid 
                AND chats.last_message_time = messages.timestamp
            """)
            
        where_clauses = []
        params = []
        
        if query:
            extra = _jids_matching_name(query)
            clause = "(LOWER(chats.name) LIKE LOWER(?) OR chats.jid LIKE ?"
            if extra:
                clause += " OR chats.jid IN (%s)" % ",".join("?" * len(extra))
            where_clauses.append(clause + ")")
            params.extend([f"%{query}%", f"%{query}%"] + extra)
            
        if where_clauses:
            query_parts.append("WHERE " + " AND ".join(where_clauses))
            
        # Add sorting
        order_by = "chats.last_message_time DESC" if sort_by == "last_active" else "chats.name"
        query_parts.append(f"ORDER BY {order_by}")
        
        # Add pagination
        offset = (page ) * limit
        query_parts.append("LIMIT ? OFFSET ?")
        params.extend([limit, offset])
        
        cursor.execute(" ".join(query_parts), tuple(params))
        chats = cursor.fetchall()
        
        result = []
        for chat_data in chats:
            chat = Chat(
                jid=chat_data[0],
                name=_fix_chat_name(chat_data[0], chat_data[1]),
                last_message_time=datetime.fromisoformat(chat_data[2]) if chat_data[2] else None,
                last_message=chat_data[3],
                last_sender=(get_sender_name(chat_data[4]) if chat_data[4] else chat_data[4]),
                last_is_from_me=chat_data[5]
            )
            result.append(chat)
            
        return result
        
    except sqlite3.Error as e:
        print(f"Database error: {e}")
        return []
    finally:
        if 'conn' in locals():
            conn.close()


def search_contacts(query: str) -> List[Contact]:
    """Search contacts by name or phone number."""
    try:
        conn = sqlite3.connect(MESSAGES_DB_PATH)
        cursor = conn.cursor()
        
        # Split query into characters to support partial matching
        search_pattern = '%' +query + '%'
        
        extra = _jids_matching_name(query)
        in_extra = (" OR jid IN (%s)" % ",".join("?" * len(extra))) if extra else ""
        cursor.execute("""
            SELECT DISTINCT
                jid,
                name
            FROM chats
            WHERE
                (LOWER(name) LIKE LOWER(?) OR LOWER(jid) LIKE LOWER(?)""" + in_extra + """)
                AND jid NOT LIKE '%@g.us'
            ORDER BY name, jid
            LIMIT 50
        """, (search_pattern, search_pattern, *extra))

        contacts = cursor.fetchall()
        seen = set()
        result = []
        for jid, name in contacts:
            seen.add(jid)
            resolved = _fix_chat_name(jid, name)
            result.append(Contact(phone_number=_phone_of(jid), name=resolved, jid=jid))
        # Saved contacts that match but have no chat row yet
        phones_seen = {c.phone_number for c in result}
        for jid in extra:
            if jid not in seen and jid.endswith('@s.whatsapp.net') and _phone_of(jid) not in phones_seen and len(result) < 50:
                result.append(Contact(phone_number=_phone_of(jid), name=resolve_name(jid), jid=jid))
        return result
        
    except sqlite3.Error as e:
        print(f"Database error: {e}")
        return []
    finally:
        if 'conn' in locals():
            conn.close()


def get_contact_chats(jid: str, limit: int = 20, page: int = 0) -> List[Chat]:
    """Get all chats involving the contact.
    
    Args:
        jid: The contact's JID to search for
        limit: Maximum number of chats to return (default 20)
        page: Page number for pagination (default 0)
    """
    try:
        conn = sqlite3.connect(MESSAGES_DB_PATH)
        cursor = conn.cursor()
        
        cursor.execute("""
            SELECT DISTINCT
                c.jid,
                c.name,
                c.last_message_time,
                m.content as last_message,
                m.sender as last_sender,
                m.is_from_me as last_is_from_me
            FROM chats c
            JOIN messages m ON c.jid = m.chat_jid
            WHERE m.sender = ? OR c.jid = ?
            ORDER BY c.last_message_time DESC
            LIMIT ? OFFSET ?
        """, (jid, jid, limit, page * limit))
        
        chats = cursor.fetchall()
        
        result = []
        for chat_data in chats:
            chat = Chat(
                jid=chat_data[0],
                name=_fix_chat_name(chat_data[0], chat_data[1]),
                last_message_time=datetime.fromisoformat(chat_data[2]) if chat_data[2] else None,
                last_message=chat_data[3],
                last_sender=(get_sender_name(chat_data[4]) if chat_data[4] else chat_data[4]),
                last_is_from_me=chat_data[5]
            )
            result.append(chat)
            
        return result
        
    except sqlite3.Error as e:
        print(f"Database error: {e}")
        return []
    finally:
        if 'conn' in locals():
            conn.close()


def get_last_interaction(jid: str) -> str:
    """Get most recent message involving the contact."""
    try:
        conn = sqlite3.connect(MESSAGES_DB_PATH)
        cursor = conn.cursor()
        
        cursor.execute("""
            SELECT 
                m.timestamp,
                m.sender,
                c.name,
                m.content,
                m.is_from_me,
                c.jid,
                m.id,
                m.media_type
            FROM messages m
            JOIN chats c ON m.chat_jid = c.jid
            WHERE m.sender = ? OR c.jid = ?
            ORDER BY m.timestamp DESC
            LIMIT 1
        """, (jid, jid))
        
        msg_data = cursor.fetchone()
        
        if not msg_data:
            return None
            
        message = Message(
            timestamp=datetime.fromisoformat(msg_data[0]),
            sender=msg_data[1],
            chat_name=msg_data[2],
            content=msg_data[3],
            is_from_me=msg_data[4],
            chat_jid=msg_data[5],
            id=msg_data[6],
            media_type=msg_data[7]
        )
        
        return format_message(message)
        
    except sqlite3.Error as e:
        print(f"Database error: {e}")
        return None
    finally:
        if 'conn' in locals():
            conn.close()


def get_chat(chat_jid: str, include_last_message: bool = True) -> Optional[Chat]:
    """Get chat metadata by JID."""
    try:
        conn = sqlite3.connect(MESSAGES_DB_PATH)
        cursor = conn.cursor()
        
        query = """
            SELECT 
                c.jid,
                c.name,
                c.last_message_time,
                m.content as last_message,
                m.sender as last_sender,
                m.is_from_me as last_is_from_me
            FROM chats c
        """
        
        if include_last_message:
            query += """
                LEFT JOIN messages m ON c.jid = m.chat_jid 
                AND c.last_message_time = m.timestamp
            """
            
        query += " WHERE c.jid = ?"
        
        cursor.execute(query, (chat_jid,))
        chat_data = cursor.fetchone()
        
        if not chat_data:
            return None
            
        return Chat(
            jid=chat_data[0],
            name=_fix_chat_name(chat_data[0], chat_data[1]),
            last_message_time=datetime.fromisoformat(chat_data[2]) if chat_data[2] else None,
            last_message=chat_data[3],
            last_sender=(get_sender_name(chat_data[4]) if chat_data[4] else chat_data[4]),
            last_is_from_me=chat_data[5]
        )
        
    except sqlite3.Error as e:
        print(f"Database error: {e}")
        return None
    finally:
        if 'conn' in locals():
            conn.close()


def get_direct_chat_by_contact(sender_phone_number: str) -> Optional[Chat]:
    """Get chat metadata by sender phone number."""
    try:
        conn = sqlite3.connect(MESSAGES_DB_PATH)
        cursor = conn.cursor()
        
        cursor.execute("""
            SELECT 
                c.jid,
                c.name,
                c.last_message_time,
                m.content as last_message,
                m.sender as last_sender,
                m.is_from_me as last_is_from_me
            FROM chats c
            LEFT JOIN messages m ON c.jid = m.chat_jid 
                AND c.last_message_time = m.timestamp
            WHERE c.jid LIKE ? AND c.jid NOT LIKE '%@g.us'
            LIMIT 1
        """, (f"%{sender_phone_number}%",))
        
        chat_data = cursor.fetchone()
        
        if not chat_data:
            return None
            
        return Chat(
            jid=chat_data[0],
            name=_fix_chat_name(chat_data[0], chat_data[1]),
            last_message_time=datetime.fromisoformat(chat_data[2]) if chat_data[2] else None,
            last_message=chat_data[3],
            last_sender=(get_sender_name(chat_data[4]) if chat_data[4] else chat_data[4]),
            last_is_from_me=chat_data[5]
        )
        
    except sqlite3.Error as e:
        print(f"Database error: {e}")
        return None
    finally:
        if 'conn' in locals():
            conn.close()

def send_message(recipient: str, message: str, reply_to: str = "", reply_to_sender: str = "") -> Tuple[bool, str]:
    try:
        # Validate input
        if not recipient:
            return False, "Recipient must be provided"
        
        url = f"{WHATSAPP_API_BASE_URL}/send"
        payload = {
            "recipient": recipient,
            "message": message,
        }
        if reply_to:
            payload["reply_to"] = reply_to
            if reply_to_sender:
                payload["reply_to_sender"] = reply_to_sender
        
        response = requests.post(url, json=payload)
        
        # Check if the request was successful
        if response.status_code == 200:
            result = response.json()
            return result.get("success", False), result.get("message", "Unknown response")
        else:
            return False, f"Error: HTTP {response.status_code} - {response.text}"
            
    except requests.RequestException as e:
        return False, f"Request error: {str(e)}"
    except json.JSONDecodeError:
        return False, f"Error parsing response: {response.text}"
    except Exception as e:
        return False, f"Unexpected error: {str(e)}"

def send_file(recipient: str, media_path: str) -> Tuple[bool, str]:
    try:
        # Validate input
        if not recipient:
            return False, "Recipient must be provided"
        
        if not media_path:
            return False, "Media path must be provided"
        
        if not os.path.isfile(media_path):
            return False, f"Media file not found: {media_path}"
        
        url = f"{WHATSAPP_API_BASE_URL}/send"
        payload = {
            "recipient": recipient,
            "media_path": media_path
        }
        
        response = requests.post(url, json=payload)
        
        # Check if the request was successful
        if response.status_code == 200:
            result = response.json()
            return result.get("success", False), result.get("message", "Unknown response")
        else:
            return False, f"Error: HTTP {response.status_code} - {response.text}"
            
    except requests.RequestException as e:
        return False, f"Request error: {str(e)}"
    except json.JSONDecodeError:
        return False, f"Error parsing response: {response.text}"
    except Exception as e:
        return False, f"Unexpected error: {str(e)}"

def send_audio_message(recipient: str, media_path: str) -> Tuple[bool, str]:
    try:
        # Validate input
        if not recipient:
            return False, "Recipient must be provided"
        
        if not media_path:
            return False, "Media path must be provided"
        
        if not os.path.isfile(media_path):
            return False, f"Media file not found: {media_path}"

        if not media_path.endswith(".ogg"):
            try:
                media_path = audio.convert_to_opus_ogg_temp(media_path)
            except Exception as e:
                return False, f"Error converting file to opus ogg. You likely need to install ffmpeg: {str(e)}"
        
        url = f"{WHATSAPP_API_BASE_URL}/send"
        payload = {
            "recipient": recipient,
            "media_path": media_path
        }
        
        response = requests.post(url, json=payload)
        
        # Check if the request was successful
        if response.status_code == 200:
            result = response.json()
            return result.get("success", False), result.get("message", "Unknown response")
        else:
            return False, f"Error: HTTP {response.status_code} - {response.text}"
            
    except requests.RequestException as e:
        return False, f"Request error: {str(e)}"
    except json.JSONDecodeError:
        return False, f"Error parsing response: {response.text}"
    except Exception as e:
        return False, f"Unexpected error: {str(e)}"

def download_media(message_id: str, chat_jid: str) -> Optional[str]:
    """Download media from a message and return the local file path.
    
    Args:
        message_id: The ID of the message containing the media
        chat_jid: The JID of the chat containing the message
    
    Returns:
        The local file path if download was successful, None otherwise
    """
    try:
        url = f"{WHATSAPP_API_BASE_URL}/download"
        payload = {
            "message_id": message_id,
            "chat_jid": chat_jid
        }
        
        response = requests.post(url, json=payload)
        
        if response.status_code == 200:
            result = response.json()
            if result.get("success", False):
                path = result.get("path")
                print(f"Media downloaded successfully: {path}")
                return path
            else:
                print(f"Download failed: {result.get('message', 'Unknown error')}")
                return None
        else:
            print(f"Error: HTTP {response.status_code} - {response.text}")
            return None
            
    except requests.RequestException as e:
        print(f"Request error: {str(e)}")
        return None
    except json.JSONDecodeError:
        print(f"Error parsing response: {response.text}")
        return None
    except Exception as e:
        print(f"Unexpected error: {str(e)}")
        return None


def get_media_type(message_id: str, chat_jid: str) -> Optional[str]:
    """Return the stored media type of a message ('' if it has none, None if not found)."""
    conn = sqlite3.connect(MESSAGES_DB_PATH)
    try:
        row = conn.execute(
            "SELECT media_type FROM messages WHERE id = ? AND chat_jid = ?",
            (message_id, chat_jid),
        ).fetchone()
    finally:
        conn.close()
    if row is None:
        return None
    return row[0] or ""


def get_media_filename(message_id: str, chat_jid: str) -> str:
    """Return the stored file name of a media message ('' if none)."""
    conn = sqlite3.connect(MESSAGES_DB_PATH)
    try:
        row = conn.execute(
            "SELECT filename FROM messages WHERE id = ? AND chat_jid = ?",
            (message_id, chat_jid),
        ).fetchone()
    finally:
        conn.close()
    return (row[0] or "") if row else ""
