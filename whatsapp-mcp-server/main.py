import json
from dataclasses import asdict
from typing import List, Dict, Any, Optional
import os
from mcp.server.fastmcp import FastMCP, Image
from whatsapp import (
    search_contacts as whatsapp_search_contacts,
    list_messages as whatsapp_list_messages,
    list_chats as whatsapp_list_chats,
    get_chat as whatsapp_get_chat,
    get_direct_chat_by_contact as whatsapp_get_direct_chat_by_contact,
    get_contact_chats as whatsapp_get_contact_chats,
    get_last_interaction as whatsapp_get_last_interaction,
    get_message_context as whatsapp_get_message_context,
    send_message as whatsapp_send_message,
    send_file as whatsapp_send_file,
    send_audio_message as whatsapp_audio_voice_message,
    download_media as whatsapp_download_media
)

# Initialize FastMCP server
mcp = FastMCP("whatsapp")

@mcp.tool(structured_output=False)
def search_contacts(query: str) -> str:
    """Search WhatsApp contacts by name or phone number.
    
    Args:
        query: Search term to match against contact names or phone numbers
    """
    contacts = whatsapp_search_contacts(query)
    return json.dumps([asdict(c) for c in contacts], ensure_ascii=False, default=str)

@mcp.tool(structured_output=False)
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
) -> List[Dict[str, Any]]:
    """Get WhatsApp messages matching specified criteria with optional context.
    
    Args:
        after: Optional ISO-8601 formatted string to only return messages after this date
        before: Optional ISO-8601 formatted string to only return messages before this date
        sender_phone_number: Optional phone number to filter messages by sender
        chat_jid: Optional chat JID to filter messages by chat
        query: Optional search term to filter messages by content
        limit: Maximum number of messages to return (default 20)
        page: Page number for pagination (default 0)
        include_context: Whether to include messages before and after matches (default True)
        context_before: Number of messages to include before each match (default 1)
        context_after: Number of messages to include after each match (default 1)
    """
    messages = whatsapp_list_messages(
        after=after,
        before=before,
        sender_phone_number=sender_phone_number,
        chat_jid=chat_jid,
        query=query,
        limit=limit,
        page=page,
        include_context=include_context,
        context_before=context_before,
        context_after=context_after
    )
    return messages

@mcp.tool(structured_output=False)
def list_chats(
    query: Optional[str] = None,
    limit: int = 20,
    page: int = 0,
    include_last_message: bool = True,
    sort_by: str = "last_active"
) -> str:
    """Get WhatsApp chats matching specified criteria.
    
    Args:
        query: Optional search term to filter chats by name or JID
        limit: Maximum number of chats to return (default 20)
        page: Page number for pagination (default 0)
        include_last_message: Whether to include the last message in each chat (default True)
        sort_by: Field to sort results by, either "last_active" or "name" (default "last_active")
    """
    chats = whatsapp_list_chats(
        query=query,
        limit=limit,
        page=page,
        include_last_message=include_last_message,
        sort_by=sort_by
    )
    return json.dumps([asdict(c) for c in chats], ensure_ascii=False, default=str)

@mcp.tool(structured_output=False)
def get_chat(chat_jid: str, include_last_message: bool = True) -> str:
    """Get WhatsApp chat metadata by JID.
    
    Args:
        chat_jid: The JID of the chat to retrieve
        include_last_message: Whether to include the last message (default True)
    """
    chat = whatsapp_get_chat(chat_jid, include_last_message)
    return json.dumps(asdict(chat), ensure_ascii=False, default=str) if chat else "null"

@mcp.tool(structured_output=False)
def get_direct_chat_by_contact(sender_phone_number: str) -> str:
    """Get WhatsApp chat metadata by sender phone number.
    
    Args:
        sender_phone_number: The phone number to search for
    """
    chat = whatsapp_get_direct_chat_by_contact(sender_phone_number)
    return json.dumps(asdict(chat), ensure_ascii=False, default=str) if chat else "null"

@mcp.tool(structured_output=False)
def get_contact_chats(jid: str, limit: int = 20, page: int = 0) -> str:
    """Get all WhatsApp chats involving the contact.
    
    Args:
        jid: The contact's JID to search for
        limit: Maximum number of chats to return (default 20)
        page: Page number for pagination (default 0)
    """
    chats = whatsapp_get_contact_chats(jid, limit, page)
    return json.dumps([asdict(c) for c in chats], ensure_ascii=False, default=str)

@mcp.tool(structured_output=False)
def get_last_interaction(jid: str) -> str:
    """Get most recent WhatsApp message involving the contact.
    
    Args:
        jid: The JID of the contact to search for
    """
    message = whatsapp_get_last_interaction(jid)
    return message

@mcp.tool(structured_output=False)
def get_message_context(
    message_id: str,
    before: int = 5,
    after: int = 5
) -> Dict[str, Any]:
    """Get context around a specific WhatsApp message.
    
    Args:
        message_id: The ID of the message to get context for
        before: Number of messages to include before the target message (default 5)
        after: Number of messages to include after the target message (default 5)
    """
    context = whatsapp_get_message_context(message_id, before, after)
    return context

@mcp.tool(structured_output=False)
def send_message(
    recipient: str,
    message: str
) -> Dict[str, Any]:
    """Send a WhatsApp message to a person or group. For group chats use the JID.

    Args:
        recipient: The recipient - either a phone number with country code but no + or other symbols,
                 or a JID (e.g., "123456789@s.whatsapp.net" or a group JID like "123456789@g.us")
        message: The message text to send
    
    Returns:
        A dictionary containing success status and a status message
    """
    # Validate input
    if not recipient:
        return {
            "success": False,
            "message": "Recipient must be provided"
        }
    
    # Call the whatsapp_send_message function with the unified recipient parameter
    success, status_message = whatsapp_send_message(recipient, message)
    return {
        "success": success,
        "message": status_message
    }

@mcp.tool(structured_output=False)
def send_file(recipient: str, media_path: str) -> Dict[str, Any]:
    """Send a file such as a picture, raw audio, video or document via WhatsApp to the specified recipient. For group messages use the JID.
    
    Args:
        recipient: The recipient - either a phone number with country code but no + or other symbols,
                 or a JID (e.g., "123456789@s.whatsapp.net" or a group JID like "123456789@g.us")
        media_path: The absolute path to the media file to send (image, video, document)
    
    Returns:
        A dictionary containing success status and a status message
    """
    
    # Call the whatsapp_send_file function
    success, status_message = whatsapp_send_file(recipient, media_path)
    return {
        "success": success,
        "message": status_message
    }

@mcp.tool(structured_output=False)
def send_audio_message(recipient: str, media_path: str) -> Dict[str, Any]:
    """Send any audio file as a WhatsApp audio message to the specified recipient. For group messages use the JID. If it errors due to ffmpeg not being installed, use send_file instead.
    
    Args:
        recipient: The recipient - either a phone number with country code but no + or other symbols,
                 or a JID (e.g., "123456789@s.whatsapp.net" or a group JID like "123456789@g.us")
        media_path: The absolute path to the audio file to send (will be converted to Opus .ogg if it's not a .ogg file)
    
    Returns:
        A dictionary containing success status and a status message
    """
    success, status_message = whatsapp_audio_voice_message(recipient, media_path)
    return {
        "success": success,
        "message": status_message
    }

# Media types that are returned inline (as the picture itself) by download_media.
INLINE_IMAGE_EXTENSIONS = {".jpg", ".jpeg", ".png", ".gif", ".webp"}
# Larger files are not inlined; only their path is returned.
MAX_INLINE_IMAGE_BYTES = 5 * 1024 * 1024
# For PDFs the text layer is returned (receipts, invoices), limited in size.
MAX_PDF_PAGES = 20
MAX_PDF_TEXT_CHARS = 20000


def _pdf_text(file_path: str) -> str:
    """Return the text of a PDF (first MAX_PDF_PAGES pages), or raise."""
    from pypdf import PdfReader  # imported here so the server starts even without pypdf

    reader = PdfReader(file_path)
    parts = []
    for i, page in enumerate(reader.pages):
        if i >= MAX_PDF_PAGES:
            parts.append(f"[... {len(reader.pages) - MAX_PDF_PAGES} more pages not read]")
            break
        parts.append(page.extract_text() or "")
    text = "\n\n".join(p.strip() for p in parts).strip()
    if len(text) > MAX_PDF_TEXT_CHARS:
        text = text[:MAX_PDF_TEXT_CHARS] + "\n[... text cut]"
    return text

@mcp.tool(structured_output=False)
def download_media(message_id: str, chat_jid: str, include_image: bool = True) -> List[Any]:
    """Download media from a WhatsApp message.

    For an image (jpg, png, gif, webp up to 5 MB) the picture itself is returned
    after a short JSON status, so the caller can look at it directly. For a PDF
    its text is returned (first 20 pages, up to 20 000 characters). For any
    other file (or when include_image is False) only the status and the local
    file path on the server are returned.

    Args:
        message_id: The ID of the message containing the media
        chat_jid: The JID of the chat containing the message
        include_image: Return the picture (images) or the text (PDFs) (default True)

    Returns:
        A JSON status (success, message, file_path, size_bytes) and, for images, the image; for PDFs, the text
    """
    file_path = whatsapp_download_media(message_id, chat_jid)

    if not file_path:
        return [json.dumps({
            "success": False,
            "message": "Failed to download media"
        }, ensure_ascii=False)]

    status: Dict[str, Any] = {
        "success": True,
        "message": "Media downloaded successfully",
        "file_path": file_path,
    }
    try:
        size = os.path.getsize(file_path)
        status["size_bytes"] = size
    except OSError:
        size = None

    ext = os.path.splitext(file_path)[1].lower()
    if include_image and ext in INLINE_IMAGE_EXTENSIONS:
        if size is not None and size <= MAX_INLINE_IMAGE_BYTES:
            status["message"] = "Media downloaded successfully; the image follows"
            return [json.dumps(status, ensure_ascii=False), Image(path=file_path)]
        status["message"] = "Media downloaded successfully; image too large or unreadable to return inline"

    if include_image and ext == ".pdf":
        try:
            text = _pdf_text(file_path)
            status["message"] = (
                "Media downloaded successfully; the PDF text follows"
                if text else "Media downloaded successfully; the PDF has no text layer (scanned image)"
            )
            if text:
                return [json.dumps(status, ensure_ascii=False), "PDF text:\n" + text]
        except ImportError:
            status["message"] = "Media downloaded successfully; pypdf is not installed, so the PDF text could not be read"
        except Exception as e:
            status["message"] = f"Media downloaded successfully; the PDF text could not be read: {e}"

    return [json.dumps(status, ensure_ascii=False)]

if __name__ == "__main__":
    # Initialize and run the server
    mcp.settings.host = "127.0.0.1"
    mcp.settings.port = 8000
    mcp.run(transport="streamable-http")