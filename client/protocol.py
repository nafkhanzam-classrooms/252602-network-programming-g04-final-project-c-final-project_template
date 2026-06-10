"""ClassSync client-side protocol — salinan kompatibel dari server/protocol.py.

Sengaja **tidak** meng-import dari paket ``server`` agar client bisa berdiri
sendiri. Framing & encoding HARUS identik dengan server:

    [4 byte: panjang payload (big-endian uint32)][N byte: payload JSON UTF-8]

Hanya bagian yang dibutuhkan client yang disalin: konstanta framing,
``MessageType``, ``ErrorCode``, ``encode_message``, ``decode_payload``,
``read_message``, dan ``send_message``. Tidak ada message type baru yang
ditambahkan — semua persis seperti di server/protocol.py.
"""

from __future__ import annotations

import asyncio
import json
import struct
from typing import Any, Dict, Optional

# ---------------------------------------------------------------------------
# Konstanta framing (HARUS sama dengan server)
# ---------------------------------------------------------------------------

HEADER_SIZE: int = 4
ENCODING: str = "utf-8"
MAX_PAYLOAD_SIZE: int = 1 * 1024 * 1024  # 1 MiB
_HEADER_STRUCT = struct.Struct(">I")


# ---------------------------------------------------------------------------
# Message Type (cermin dari server/protocol.py — JANGAN tambah type baru)
# ---------------------------------------------------------------------------

class MessageType:
    """Katalog `type` message ClassSync (identik dengan server)."""

    # Client -> Server
    AUTH = "AUTH"
    JOIN_CLASS = "JOIN_CLASS"
    LEAVE_CLASS = "LEAVE_CLASS"
    SLIDE_CMD = "SLIDE_CMD"
    CREATE_CLASS = "CREATE_CLASS"
    QUIZ_LAUNCH = "QUIZ_LAUNCH"
    SUBMIT_ANSWER = "SUBMIT_ANSWER"

    # Server -> Client
    AUTH_OK = "AUTH_OK"
    AUTH_FAIL = "AUTH_FAIL"
    CLASS_JOINED = "CLASS_JOINED"
    SLIDE_UPDATE = "SLIDE_UPDATE"
    ERROR = "ERROR"
    DUPLICATE_LOGIN = "DUPLICATE_LOGIN"
    KICK = "KICK"
    CLASS_CREATED = "CLASS_CREATED"
    PARTICIPANT_UPDATE = "PARTICIPANT_UPDATE"
    QUIZ_START = "QUIZ_START"
    ANSWER_PROGRESS = "ANSWER_PROGRESS"
    QUIZ_END = "QUIZ_END"
    LEADERBOARD = "LEADERBOARD"

    # UDP
    HEARTBEAT = "HEARTBEAT"
    PRESENCE = "PRESENCE"

    # CATATAN: tidak ada GET_LEADERBOARD di protokol. Untuk meminta leaderboard,
    # client mengirim message ber-type LEADERBOARD (server mem-broadcast balik).


# ---------------------------------------------------------------------------
# Error Code (cermin dari server/protocol.py)
# ---------------------------------------------------------------------------

class ErrorCode:
    """Kode error standar ClassSync (identik dengan server)."""

    UNAUTHORIZED = 4001
    DUPLICATE_LOGIN = 4002
    CLASS_NOT_FOUND = 4003
    PERMISSION_DENIED = 4004
    MALFORMED_PACKET = 4005
    ANSWER_TOO_LATE = 4006
    NOT_IN_CLASS = 4007
    INVALID_MESSAGE_TYPE = 4008
    PAYLOAD_TOO_LARGE = 4009
    INTERNAL_SERVER_ERROR = 5000


class ProtocolError(Exception):
    """Error level protokol di sisi client (mis. payload rusak / kebesaran)."""

    def __init__(self, code: int, message: Optional[str] = None):
        self.code = code
        self.message = message or "Protocol error"
        super().__init__(f"[{code}] {self.message}")


# ---------------------------------------------------------------------------
# Encode / Decode / Framing
# ---------------------------------------------------------------------------

def encode_message(msg: Dict[str, Any]) -> bytes:
    """Serialize dict -> bytes ber-frame (4-byte length + JSON UTF-8)."""
    try:
        payload = json.dumps(msg, ensure_ascii=False).encode(ENCODING)
    except (TypeError, ValueError) as exc:
        raise ProtocolError(
            ErrorCode.INTERNAL_SERVER_ERROR, f"Failed to serialize message: {exc}"
        ) from exc

    if len(payload) > MAX_PAYLOAD_SIZE:
        raise ProtocolError(
            ErrorCode.PAYLOAD_TOO_LARGE,
            f"Outgoing payload {len(payload)} bytes exceeds limit {MAX_PAYLOAD_SIZE}",
        )

    return _HEADER_STRUCT.pack(len(payload)) + payload


def decode_payload(payload: bytes) -> Dict[str, Any]:
    """Decode payload bytes (tanpa header) -> message dict tervalidasi."""
    try:
        msg = json.loads(payload.decode(ENCODING))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ProtocolError(
            ErrorCode.MALFORMED_PACKET, f"Invalid JSON payload: {exc}"
        ) from exc

    if not isinstance(msg, dict):
        raise ProtocolError(ErrorCode.MALFORMED_PACKET, "Payload must be a JSON object")
    if "type" not in msg:
        raise ProtocolError(ErrorCode.MALFORMED_PACKET, "Missing required field 'type'")
    return msg


async def read_message(reader: asyncio.StreamReader) -> Dict[str, Any]:
    """Baca tepat satu message ber-frame dari TCP stream.

    Raises:
        asyncio.IncompleteReadError: koneksi tertutup saat membaca header/payload.
        ProtocolError: payload kebesaran / JSON tidak valid.
    """
    header = await reader.readexactly(HEADER_SIZE)
    (length,) = _HEADER_STRUCT.unpack(header)

    if length > MAX_PAYLOAD_SIZE:
        raise ProtocolError(
            ErrorCode.PAYLOAD_TOO_LARGE,
            f"Declared payload {length} bytes exceeds limit {MAX_PAYLOAD_SIZE}",
        )

    payload = await reader.readexactly(length)
    return decode_payload(payload)


async def send_message(writer: asyncio.StreamWriter, msg: Dict[str, Any]) -> None:
    """Encode lalu kirim satu message lewat TCP, tunggu buffer ter-flush."""
    writer.write(encode_message(msg))
    await writer.drain()
