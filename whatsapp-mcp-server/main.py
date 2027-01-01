import json
from dataclasses import asdict
from typing import List, Dict, Any, Optional
import os
from mcp.server.fastmcp import FastMCP, Image
import transcribe
import documents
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
    download_media as whatsapp_download_media,
    get_media_type as whatsapp_get_media_type,
    get_media_filename as whatsapp_get_media_filename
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
    message: str,
    reply_to: str = "",
    reply_to_sender: str = ""
) -> Dict[str, Any]:
    """Send a WhatsApp message to a person or group. For group chats use the JID.
    To answer a specific message with a quote (WhatsApp "Reply"), pass its ID as reply_to.

    Args:
        recipient: The recipient - either a phone number with country code but no + or other symbols,
                 or a JID (e.g., "123456789@s.whatsapp.net" or a group JID like "123456789@g.us")
        message: The message text to send
        reply_to: Optional ID of a message in the same chat (the "id" from list_messages) to quote.
                 The message is then sent as a reply to it.
        reply_to_sender: Optional full JID of the quoted message's author; normally leave empty,
                 the bridge finds it.
    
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
    success, status_message = whatsapp_send_message(recipient, message, reply_to, reply_to_sender)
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

@mcp.tool()
def transcribe_audio(message_id: str, chat_jid: str) -> Dict[str, Any]:
    """Turn a WhatsApp voice message into text.

    Each voice message is sent to the speech-to-text service only once; the
    text is saved on the server and later calls (and list_messages) return the
    saved text at no cost. Use the Message ID and Chat JID shown in
    list_messages for an "[audio - ...]" message.

    Args:
        message_id: The ID of the voice message
        chat_jid: The JID of the chat containing the message

    Returns:
        success, text, cached (true when the saved text was returned), or an error message
    """
    cached = transcribe.get_cached(chat_jid, message_id)
    if cached is not None:
        return {"success": True, "text": cached, "cached": True}
    media_type = whatsapp_get_media_type(message_id, chat_jid)
    if media_type is None:
        return {"success": False, "message": "Message not found in this chat"}
    if media_type != "audio":
        return {"success": False, "message": f"Message is not a voice message (media type: {media_type or 'none'})"}
    file_path = whatsapp_download_media(message_id, chat_jid)
    if not file_path:
        return {"success": False, "message": "Failed to download the audio"}
    return transcribe.transcribe_file(chat_jid, message_id, file_path)

DEFAULT_DOC_CHARS = 20000
MAX_DOC_CHARS = 60000

@mcp.tool(structured_output=False)
def read_document(message_id: str, chat_jid: str, offset: int = 0, max_chars: int = DEFAULT_DOC_CHARS) -> List[Any]:
    """Read the text of a document sent on WhatsApp: PDF, Word (.docx),
    Excel (.xlsx), PowerPoint (.pptx) or a text file (.txt, .csv, ...).

    The file is processed on the server once, for free, and the text is saved;
    later calls return the saved text. Long documents come in parts: pass the
    returned next_offset as offset to read on. Pages, slides and sheets are
    marked "--- page N ---", "--- slide N ---", "--- sheet: NAME ---".
    A scanned PDF, or slides made of pictures, have no text: use
    view_document_pages to see them.

    Args:
        message_id: The ID of the document message (from list_messages)
        chat_jid: The JID of the chat containing the message
        offset: Character to start from (default 0)
        max_chars: How many characters to return (default 20000, at most 60000)

    Returns:
        A JSON status (filename, kind, units, total_chars, offset, next_offset,
        cached) followed by the text part
    """
    offset = max(0, int(offset or 0))
    max_chars = max(1000, min(int(max_chars or DEFAULT_DOC_CHARS), MAX_DOC_CHARS))

    record = documents.get_cached(chat_jid, message_id)
    if record is not None:
        record["cached"] = True
    else:
        media_type = whatsapp_get_media_type(message_id, chat_jid)
        if media_type is None:
            return [json.dumps({"success": False, "message": "Message not found in this chat"}, ensure_ascii=False)]
        if media_type not in ("document", "text"):
            hint = " (use download_media to see a picture)" if media_type == "image" else ""
            if media_type == "audio":
                hint = " (use transcribe_audio)"
            return [json.dumps({"success": False,
                                "message": f"Message is not a document (media type: {media_type or 'none'}){hint}"},
                               ensure_ascii=False)]
        file_path = whatsapp_download_media(message_id, chat_jid)
        if not file_path:
            return [json.dumps({"success": False, "message": "Failed to download the file"}, ensure_ascii=False)]
        record = documents.read_file(chat_jid, message_id, file_path, whatsapp_get_media_filename(message_id, chat_jid))
        if "error" in record:
            return [json.dumps({"success": False, "message": record["error"]}, ensure_ascii=False)]

    text = record.get("text") or ""
    total = len(text)
    part = text[offset:offset + max_chars]
    end = offset + len(part)
    status: Dict[str, Any] = {
        "success": True,
        "filename": record.get("filename"),
        "kind": record.get("kind"),
        "units": record.get("units"),
        "total_chars": total,
        "offset": offset,
        "next_offset": end if end < total else None,
        "cached": record.get("cached", False),
    }
    picture_slides = text.count("pictures only: see view_document_pages")
    if record.get("status") == "no_text":
        status["message"] = ("No text layer in this file (probably a scan or pictures only). "
                             + ("Use view_document_pages to look at the pages." if record.get("kind") in ("pdf", "pptx") else ""))
    elif record.get("kind") == "pptx" and picture_slides:
        status["message"] = (f"{picture_slides} of {record.get('units')} slides are pictures without text; "
                             "use view_document_pages to look at them.")
    elif offset >= total and total:
        status["message"] = "offset is past the end of the text"
    return [json.dumps(status, ensure_ascii=False), part]

MAX_PAGE_IMAGES = 5

@mcp.tool(structured_output=False)
def view_document_pages(message_id: str, chat_jid: str, first_page: int = 1, count: int = 3) -> List[Any]:
    """Show pages of a PDF, or slides of a PowerPoint, sent on WhatsApp as
    pictures. Use it for scanned PDFs, slides made of pictures, or pages with
    charts, tables or handwriting that read_document can't get as text.
    Done on the server for free.

    Args:
        message_id: The ID of the PDF or .pptx message (from list_messages)
        chat_jid: The JID of the chat containing the message
        first_page: First page or slide to show, starting at 1 (default 1)
        count: How many to show (default 3, at most 5)

    Returns:
        A JSON status (filename, page_count, pages shown, next_page) followed by the pictures
    """
    first_page = max(1, int(first_page or 1))
    count = max(1, min(int(count or 3), MAX_PAGE_IMAGES))
    if whatsapp_get_media_type(message_id, chat_jid) is None:
        return [json.dumps({"success": False, "message": "Message not found in this chat"}, ensure_ascii=False)]
    file_path = whatsapp_download_media(message_id, chat_jid)
    if not file_path:
        return [json.dumps({"success": False, "message": "Failed to download the file"}, ensure_ascii=False)]
    ext = os.path.splitext(file_path)[1].lower()
    status: Dict[str, Any] = {"success": True, "filename": os.path.basename(file_path)}
    images: List[Any] = []
    try:
        if ext == ".pdf":
            total = documents.pdf_page_count(file_path)
            if first_page > total:
                return [json.dumps({"success": False, "message": f"The PDF has only {total} pages"}, ensure_ascii=False)]
            images = [Image(data=b, format="jpeg") for b in documents.render_pdf_pages(file_path, first_page, count)]
            last = first_page + len(images) - 1
        elif ext in (".pptx", ".pptm"):
            total = documents.pptx_slide_count(file_path)
            if first_page > total:
                return [json.dumps({"success": False, "message": f"The presentation has only {total} slides"}, ensure_ascii=False)]
            slides = documents.render_pptx_slides(file_path, first_page, count)
            missing = [n for n, b in slides if b is None]
            images = [Image(data=b, format="jpeg") for n, b in slides if b is not None]
            last = slides[-1][0] if slides else first_page - 1
            if missing:
                status["no_picture_on_slides"] = missing
        else:
            return [json.dumps({"success": False, "message": "Only PDF and .pptx files can be shown as pictures"}, ensure_ascii=False)]
    except ImportError as e:
        return [json.dumps({"success": False, "message": f"library missing on the server: {e.name or e}"}, ensure_ascii=False)]
    except Exception as e:
        return [json.dumps({"success": False, "message": f"Could not render the file: {e}"[:300]}, ensure_ascii=False)]
    status.update({"page_count": total, "pages": f"{first_page}-{last}", "next_page": last + 1 if last < total else None})
    return [json.dumps(status, ensure_ascii=False)] + images

if __name__ == "__main__":
    # Initialize and run the server
    mcp.settings.host = "127.0.0.1"
    mcp.settings.port = 8000
    mcp.run(transport="streamable-http")