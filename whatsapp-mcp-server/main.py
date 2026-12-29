import base64
import json
import mimetypes
import os
import shutil
import sqlite3
import subprocess
from typing import List, Dict, Any, Optional, Union
import requests
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import AudioContent, ImageContent, TextContent
from whatsapp import (
    MESSAGES_DB_PATH,
    WHATSAPP_API_BASE_URL,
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
    get_group_participants as whatsapp_get_group_participants,
    edit_message as whatsapp_edit_message,
    get_profile_picture as whatsapp_get_profile_picture,
    get_poll_results as whatsapp_get_poll_results,
)

# Initialize FastMCP server
def _build_transport_security() -> Optional[TransportSecuritySettings]:
    allowed_hosts_raw = os.environ.get("MCP_ALLOWED_HOSTS", "").strip()
    if allowed_hosts_raw:
        allowed_hosts = [h.strip() for h in allowed_hosts_raw.split(",") if h.strip()]
        return TransportSecuritySettings(enable_dns_rebinding_protection=True, allowed_hosts=allowed_hosts)
    if os.environ.get("MCP_DISABLE_DNS_REBINDING_PROTECTION", "").lower() in ("1", "true", "yes"):
        return TransportSecuritySettings(enable_dns_rebinding_protection=False)
    return None

mcp = FastMCP(
    "whatsapp",
    host=os.environ.get("MCP_HOST", "127.0.0.1"),
    port=int(os.environ.get("MCP_PORT", "8000")),
    transport_security=_build_transport_security(),
)

@mcp.tool(structured_output=False)
def search_contacts(query: str) -> List[Dict[str, Any]]:
    """Search WhatsApp contacts by name or phone number.
    
    Args:
        query: Search term to match against contact names or phone numbers
    """
    contacts = whatsapp_search_contacts(query)
    return contacts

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
    sort_by: str = "last_active",
    unread_only: bool = False,
    min_unread: Optional[int] = None,
) -> List[Dict[str, Any]]:
    """Get WhatsApp chats matching specified criteria.
    
    Args:
        query: Optional search term to filter chats by name or JID
        limit: Maximum number of chats to return (default 20)
        page: Page number for pagination (default 0)
        include_last_message: Whether to include the last message in each chat (default True)
        sort_by: Field to sort results by, either "last_active" or "name" (default "last_active")
        unread_only: If True, only return chats with unread_count > 0 (default False)
        min_unread: Optional minimum unread_count filter
    """
    chats = whatsapp_list_chats(
        query=query,
        limit=limit,
        page=page,
        include_last_message=include_last_message,
        sort_by=sort_by,
        unread_only=unread_only,
        min_unread=min_unread,
    )
    return chats

@mcp.tool(structured_output=False)
def get_chat(chat_jid: str, include_last_message: bool = True) -> Dict[str, Any]:
    """Get WhatsApp chat metadata by JID.
    
    Args:
        chat_jid: The JID of the chat to retrieve
        include_last_message: Whether to include the last message (default True)
    """
    chat = whatsapp_get_chat(chat_jid, include_last_message)
    return chat

@mcp.tool(structured_output=False)
def get_direct_chat_by_contact(sender_phone_number: str) -> Dict[str, Any]:
    """Get WhatsApp chat metadata by sender phone number.
    
    Args:
        sender_phone_number: The phone number to search for
    """
    chat = whatsapp_get_direct_chat_by_contact(sender_phone_number)
    return chat

@mcp.tool(structured_output=False)
def get_contact_chats(jid: str, limit: int = 20, page: int = 0) -> List[Dict[str, Any]]:
    """Get all WhatsApp chats involving the contact.
    
    Args:
        jid: The contact's JID to search for
        limit: Maximum number of chats to return (default 20)
        page: Page number for pagination (default 0)
    """
    chats = whatsapp_get_contact_chats(jid, limit, page)
    return chats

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
    reply_to: Optional[str] = None,
) -> Dict[str, Any]:
    """Send a WhatsApp message to a person or group. For group chats use the JID.

    Args:
        recipient: The recipient - either a phone number with country code but no + or other symbols,
                 or a JID (e.g., "123456789@s.whatsapp.net" or a group JID like "123456789@g.us")
        message: The message text to send
        reply_to: Optional WhatsApp message ID in this chat to quote/reply to
    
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
    success, status_message = whatsapp_send_message(recipient, message, reply_to=reply_to)
    return {
        "success": success,
        "message": status_message
    }

@mcp.tool(structured_output=False)
def send_file(
    recipient: str,
    media_path: Optional[str] = None,
    media_base64: Optional[str] = None,
    filename: Optional[str] = None,
    mime_type: Optional[str] = None,
    media_url: Optional[str] = None,
    caption: Optional[str] = None,
    reply_to: Optional[str] = None,
) -> Dict[str, Any]:
    """Send a file such as a picture, raw audio, video or document via WhatsApp to the specified recipient. For group messages use the JID.
    Provide exactly one of `media_path` (file already on the bridge host), `media_base64` (recommended for remote clients), or `media_url`.
    
    Args:
        recipient: The recipient - either a phone number with country code but no + or other symbols,
                 or a JID (e.g., "123456789@s.whatsapp.net" or a group JID like "123456789@g.us")
        media_path: Optional absolute path to a media file already on the WhatsApp bridge host
        media_base64: Optional raw base64 string or `data:<mime>;base64,...` URI (use this from remote clients)
        filename: Optional filename preserving extension (e.g. "photo.jpg")
        mime_type: Optional MIME type override (e.g. "image/jpeg", "image/png", "image/webp")
        media_url: Optional public HTTP/HTTPS URL to fetch the media from
        caption: Optional caption text to attach to the image, video, or document
        reply_to: Optional WhatsApp message ID in this chat to quote/reply to
    
    Returns:
        A dictionary containing success status and a status message
    """
    
    # Call the whatsapp_send_file function
    success, status_message = whatsapp_send_file(
        recipient,
        media_path=media_path,
        media_base64=media_base64,
        filename=filename,
        mime_type=mime_type,
        media_url=media_url,
        caption=caption,
        reply_to=reply_to,
    )
    return {
        "success": success,
        "message": status_message
    }

@mcp.tool(structured_output=False)
def send_audio_message(
    recipient: str,
    media_path: Optional[str] = None,
    media_base64: Optional[str] = None,
    filename: Optional[str] = None,
    mime_type: Optional[str] = None,
    media_url: Optional[str] = None,
    reply_to: Optional[str] = None,
) -> Dict[str, Any]:
    """Send any audio file as a WhatsApp voice message to the specified recipient. For group messages use the JID. If it errors due to ffmpeg not being installed, use send_file instead.
    Provide exactly one of `media_path`, `media_base64` (recommended for remote clients), or `media_url`.
    
    Args:
        recipient: The recipient - either a phone number with country code but no + or other symbols,
                 or a JID (e.g., "123456789@s.whatsapp.net" or a group JID like "123456789@g.us")
        media_path: Optional absolute path to an audio file on the bridge host (converted to Opus .ogg if needed)
        media_base64: Optional raw base64 string or `data:<mime>;base64,...` URI (converted to Opus .ogg if needed)
        filename: Optional filename preserving extension (e.g. "voice.mp3" or "voice.ogg")
        mime_type: Optional MIME type override (e.g. "audio/ogg", "audio/mpeg")
        media_url: Optional public HTTP/HTTPS URL to an Opus .ogg audio file
        reply_to: Optional WhatsApp message ID in this chat to quote/reply to
    
    Returns:
        A dictionary containing success status and a status message
    """
    success, status_message = whatsapp_audio_voice_message(
        recipient,
        media_path=media_path,
        media_base64=media_base64,
        filename=filename,
        mime_type=mime_type,
        media_url=media_url,
        reply_to=reply_to,
    )
    return {
        "success": success,
        "message": status_message
    }

STORE_DIR = os.path.realpath(
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "whatsapp-bridge", "store")
)
MAX_INLINE_IMAGE_BYTES = 750 * 1024
MAX_INLINE_AUDIO_BYTES = 5 * 1024 * 1024
MAX_RESOURCE_BYTES = 10 * 1024 * 1024


def _validate_identifier(value: str, field_name: str) -> str:
    """Reject empty or path-traversal-like identifiers."""
    if not value or not isinstance(value, str):
        raise ValueError(f"{field_name} must be a non-empty string")
    if "\x00" in value or "/" in value or "\\" in value or ".." in value:
        raise ValueError(f"Invalid {field_name}: path traversal characters are not allowed")
    return value


def _resolve_store_path(file_path: Optional[str]) -> Optional[str]:
    """Resolve file_path and ensure it stays inside STORE_DIR."""
    if not file_path:
        return None
    real_path = os.path.realpath(file_path)
    try:
        if os.path.commonpath([real_path, STORE_DIR]) != STORE_DIR:
            return None
    except ValueError:
        return None
    if not os.path.isfile(real_path):
        return None
    return real_path


def _guess_mime_type(file_path: str) -> str:
    ext = os.path.splitext(file_path)[1].lower()
    overrides = {
        ".jpg": "image/jpeg",
        ".jpeg": "image/jpeg",
        ".png": "image/png",
        ".webp": "image/webp",
        ".gif": "image/gif",
        ".mp4": "video/mp4",
        ".mov": "video/quicktime",
        ".ogg": "audio/ogg",
        ".opus": "audio/opus",
        ".mp3": "audio/mpeg",
        ".pdf": "application/pdf",
    }
    if ext in overrides:
        return overrides[ext]
    guessed, _ = mimetypes.guess_type(file_path)
    return guessed or "application/octet-stream"


def _run_ffmpeg_to_bytes(args: List[str]) -> Optional[bytes]:
    ffmpeg_bin = shutil.which("ffmpeg")
    if not ffmpeg_bin:
        return None
    try:
        proc = subprocess.run(
            [ffmpeg_bin, *args],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=15,
            check=False,
        )
        if proc.returncode == 0 and proc.stdout:
            return proc.stdout
    except Exception:
        return None
    return None


def _image_to_content(file_path: str, mime_type: str) -> Optional[ImageContent]:
    """Read an image file (resizing/compressing via ffmpeg if oversized) as ImageContent."""
    try:
        size = os.path.getsize(file_path)
        if size <= MAX_INLINE_IMAGE_BYTES and mime_type in (
            "image/jpeg",
            "image/png",
            "image/webp",
            "image/gif",
        ):
            with open(file_path, "rb") as f:
                data = f.read()
            out_mime = mime_type
        else:
            compressed = _run_ffmpeg_to_bytes(
                [
                    "-y",
                    "-i",
                    file_path,
                    "-vf",
                    "scale='min(1600,iw)':-2",
                    "-q:v",
                    "4",
                    "-f",
                    "image2",
                    "-vcodec",
                    "mjpeg",
                    "pipe:1",
                ]
            )
            if compressed:
                data = compressed
                out_mime = "image/jpeg"
            elif size <= MAX_RESOURCE_BYTES:
                with open(file_path, "rb") as f:
                    data = f.read()
                out_mime = mime_type
            else:
                return None

        return ImageContent(
            type="image",
            data=base64.b64encode(data).decode("ascii"),
            mimeType=out_mime,
        )
    except Exception:
        return None


def _video_thumbnail_content(file_path: str) -> Optional[ImageContent]:
    """Extract a representative JPEG frame from a video file using ffmpeg."""
    for seek in ("00:00:01", "00:00:00"):
        frame = _run_ffmpeg_to_bytes(
            [
                "-y",
                "-ss",
                seek,
                "-i",
                file_path,
                "-frames:v",
                "1",
                "-vf",
                "scale='min(1280,iw)':-2",
                "-q:v",
                "4",
                "-f",
                "image2",
                "-vcodec",
                "mjpeg",
                "pipe:1",
            ]
        )
        if frame:
            return ImageContent(
                type="image",
                data=base64.b64encode(frame).decode("ascii"),
                mimeType="image/jpeg",
            )
    return None


def _audio_to_content(file_path: str, mime_type: str) -> Optional[AudioContent]:
    """Read an audio file (within size limits) as MCP AudioContent."""
    try:
        if os.path.getsize(file_path) > MAX_INLINE_AUDIO_BYTES:
            return None
        with open(file_path, "rb") as f:
            data = f.read()
        return AudioContent(
            type="audio",
            data=base64.b64encode(data).decode("ascii"),
            mimeType=mime_type,
        )
    except Exception:
        return None


def _get_existing_transcript(message_id: str, chat_jid: str) -> Optional[str]:
    """Check if messages.db already contains a [Transcript]: entry for this message."""
    try:
        conn = sqlite3.connect(f"file:{MESSAGES_DB_PATH}?mode=ro", uri=True)
        try:
            row = conn.execute(
                "SELECT content FROM messages WHERE id = ? AND chat_jid = ?",
                (message_id, chat_jid),
            ).fetchone()
        finally:
            conn.close()
        if row and row[0]:
            text = row[0]
            marker = "[Transcript]:"
            if marker in text:
                return text.split(marker, 1)[1].strip()
    except Exception:
        return None
    return None


def _transcribe_audio_via_bridge(message_id: str, chat_jid: str) -> tuple[Optional[str], Optional[str]]:
    """Return cached transcript from DB or request transcription from the bridge REST API."""
    cached = _get_existing_transcript(message_id, chat_jid)
    if cached:
        return cached, None
    try:
        resp = requests.post(
            f"{WHATSAPP_API_BASE_URL}/transcribe",
            json={"message_id": message_id, "chat_jid": chat_jid},
            timeout=50,
        )
        data = resp.json()
        if resp.status_code == 200 and data.get("success") and data.get("transcript"):
            return data["transcript"], None
        return None, data.get("message", f"HTTP {resp.status_code}")
    except Exception as e:
        return None, str(e)


@mcp.resource("whatsapp://media/{chat_jid}/{message_id}")
def read_media_resource(chat_jid: str, message_id: str) -> bytes:
    """Read downloaded WhatsApp media bytes for a message via MCP resources."""
    _validate_identifier(chat_jid, "chat_jid")
    _validate_identifier(message_id, "message_id")
    file_path = whatsapp_download_media(message_id, chat_jid)
    safe_path = _resolve_store_path(file_path)
    if not safe_path:
        raise ValueError("Media not found or outside allowed store directory")
    size = os.path.getsize(safe_path)
    if size > MAX_RESOURCE_BYTES:
        raise ValueError(f"Media file exceeds {MAX_RESOURCE_BYTES} byte limit ({size} bytes)")
    with open(safe_path, "rb") as f:
        return f.read()


@mcp.tool(structured_output=False)
def download_media(
    message_id: str,
    chat_jid: str,
    inline: bool = True,
    transcribe: bool = True,
    return_base64: bool = False,
) -> Union[Dict[str, Any], List[Union[TextContent, ImageContent, AudioContent]]]:
    """Download media from a WhatsApp message and return it for remote or local inspection.

    Args:
        message_id: The ID of the message containing the media
        chat_jid: The JID of the chat containing the message
        inline: If True (default), include MCP ImageContent inline for images,
            AudioContent inline for voice recordings/audio, and a representative
            JPEG keyframe thumbnail for videos when ffmpeg is available.
        transcribe: If True (default) and the media is audio, return a server-side
            `transcript` string directly in the JSON response (and cache it in DB).
        return_base64: If True and the media is audio (up to 5 MiB), include
            `audio_base64` directly in the JSON response.

    Returns:
        Metadata containing success, message, file_path, mime_type, size_bytes,
        resource_uri (`whatsapp://media/{chat_jid}/{message_id}`), plus `transcript`
        for audio (when transcribe=True), `audio_base64` (when return_base64=True),
        and inline ImageContent or AudioContent when inline=True.
    """
    try:
        _validate_identifier(message_id, "message_id")
        _validate_identifier(chat_jid, "chat_jid")
    except ValueError as e:
        return {
            "success": False,
            "message": str(e),
        }

    file_path = whatsapp_download_media(message_id, chat_jid)
    safe_path = _resolve_store_path(file_path)

    if not safe_path:
        return {
            "success": False,
            "message": "Failed to download media",
        }

    mime_type = _guess_mime_type(safe_path)
    size_bytes = os.path.getsize(safe_path)
    meta: Dict[str, Any] = {
        "success": True,
        "message": "Media downloaded successfully",
        "file_path": safe_path,
        "mime_type": mime_type,
        "size_bytes": size_bytes,
        "resource_uri": f"whatsapp://media/{chat_jid}/{message_id}",
    }

    if mime_type.startswith("audio/"):
        if transcribe:
            transcript, err = _transcribe_audio_via_bridge(message_id, chat_jid)
            if transcript:
                meta["transcript"] = transcript
            elif err:
                meta["transcript_error"] = err
        if return_base64:
            if size_bytes <= MAX_INLINE_AUDIO_BYTES:
                with open(safe_path, "rb") as f:
                    meta["audio_base64"] = base64.b64encode(f.read()).decode("ascii")
            else:
                meta["audio_base64_error"] = f"Audio exceeds {MAX_INLINE_AUDIO_BYTES} byte limit"

    if inline:
        if mime_type.startswith("image/"):
            image_content = _image_to_content(safe_path, mime_type)
            if image_content is not None:
                meta["inline_image_included"] = True
                return [TextContent(type="text", text=json.dumps(meta)), image_content]
        elif mime_type.startswith("audio/"):
            audio_content = _audio_to_content(safe_path, mime_type)
            if audio_content is not None:
                meta["inline_audio_included"] = True
                return [TextContent(type="text", text=json.dumps(meta)), audio_content]
        elif mime_type.startswith("video/"):
            thumb_content = _video_thumbnail_content(safe_path)
            if thumb_content is not None:
                meta["thumbnail_included"] = True
                return [TextContent(type="text", text=json.dumps(meta)), thumb_content]

    return meta

@mcp.tool(structured_output=False)
def get_group_participants(chat_jid: str) -> Dict[str, Any]:
    """List all participants of a WhatsApp group with resolved names, phone numbers, roles, and group member tags.
    
    Args:
        chat_jid: The JID of the group chat (must end with "@g.us")
    
    Returns:
        A dictionary containing group metadata and a list of participants with jid, phone_number, lid, name, role, and member_tag
    """
    return whatsapp_get_group_participants(chat_jid)

@mcp.tool(structured_output=False)
def edit_message(chat_jid: str, message_id: str, new_message: str) -> Dict[str, Any]:
    """Edit a previously sent WhatsApp text message (within WhatsApp's edit window).
    
    Args:
        chat_jid: The JID or phone number of the chat containing the message
        message_id: The ID of the sent message to edit
        new_message: The replacement text content
    
    Returns:
        A dictionary containing success status and a status message
    """
    success, status_message = whatsapp_edit_message(chat_jid, message_id, new_message)
    return {
        "success": success,
        "message": status_message,
    }

@mcp.tool(structured_output=False)
def get_profile_picture(
    jid: str,
    preview: bool = False,
    download: bool = True,
    inline: bool = True,
) -> Union[Dict[str, Any], List[Union[TextContent, ImageContent]]]:
    """Get a WhatsApp user's or group's profile picture URL and download it locally.

    Args:
        jid: Phone number (e.g., "972545417509") or JID (e.g., "972545417509@s.whatsapp.net", "@lid", or "@g.us")
        preview: If True, fetch thumbnail preview instead of full-resolution image (default False)
        download: If True, download the image to whatsapp-bridge/store/profile_pictures/ and return file_path (default True)
        inline: If True (default) and download=True, include MCP ImageContent inline for remote inspection.

    Returns:
        Metadata containing success status, jid, id, type, url, and local file_path,
        plus inline ImageContent when download=True and inline=True.
    """
    result = whatsapp_get_profile_picture(jid, preview=preview, download=download)
    if inline and result.get("success") and result.get("file_path"):
        safe_path = _resolve_store_path(result.get("file_path"))
        if safe_path:
            mime_type = _guess_mime_type(safe_path)
            img = _image_to_content(safe_path, mime_type)
            if img is not None:
                return [
                    TextContent(type="text", text=json.dumps(result)),
                    img,
                ]
    return result


@mcp.tool(structured_output=False)
def get_poll_results(
    chat_jid: Optional[str] = None,
    poll_message_id: Optional[str] = None,
    query: Optional[str] = None,
) -> Dict[str, Any]:
    """Get captured WhatsApp poll options, per-option vote counts, and individual decrypted votes.

    Args:
        chat_jid: Optional chat JID to filter polls (e.g. "120363423453218068@g.us")
        poll_message_id: Optional exact WhatsApp message ID of a specific poll
        query: Optional case-insensitive substring match against the poll question

    Returns:
        A dictionary containing success, poll_count, and polls (each with poll_message_id,
        chat_jid, creator_jid, question, options, selectable_count, created_at, total_voters,
        counts, and votes with voter_jid, voter_phone, voter_name, selected_options, updated_at).
    """
    return whatsapp_get_poll_results(
        chat_jid=chat_jid,
        poll_message_id=poll_message_id,
        query=query,
    )


if __name__ == "__main__":
    # Initialize and run the server
    transport = os.environ.get("MCP_TRANSPORT", "stdio")
    mcp.run(transport=transport)
