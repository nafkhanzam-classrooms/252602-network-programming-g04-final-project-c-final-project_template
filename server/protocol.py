"""ClassSync — Application-Layer Protocol (Anggota 1: Server Core & Protocol).

Modul ini adalah fondasi seluruh komunikasi ClassSync. Semua message — baik
arah client->server maupun server->client — di-serialize sebagai JSON lalu
dibingkai (framed) untuk transport TCP menggunakan skema:

    [4 byte: panjang payload (big-endian uint32)][N byte: payload JSON UTF-8]

Framing dibutuhkan karena TCP adalah protokol *stream*, bukan *message-based*:
satu panggilan `recv()` bisa mengembalikan setengah message atau beberapa
message sekaligus (TCP fragmentation/coalescing). Dengan length-prefix 4 byte,
penerima selalu tahu persis berapa byte yang membentuk satu message utuh.

Untuk UDP tidak diperlukan framing karena setiap datagram sudah merupakan satu
unit utuh — payload UDP berisi JSON langsung tanpa header panjang.

File ini hanya berisi logika protokol (encode/decode/framing/validasi). Logika
state (session, class, quiz) berada di module lain dan tidak boleh bocor ke
sini.
"""

from __future__ import annotations

import asyncio
import json
import struct
from typing import Any, Dict, Iterable, Optional

# ---------------------------------------------------------------------------
# 1. Konstanta Protocol
# ---------------------------------------------------------------------------

#: Ukuran header panjang dalam byte. uint32 big-endian => 4 byte.
HEADER_SIZE: int = 4

#: Encoding teks yang dipakai untuk seluruh payload JSON.
ENCODING: str = "utf-8"

#: Batas maksimum ukuran payload satu message (byte). uint32 secara teori
#: mendukung ~4 GB, namun kita batasi ke 1 MiB agar server terlindungi dari
#: client jahat/rusak yang mengirim length-prefix sangat besar.
MAX_PAYLOAD_SIZE: int = 1 * 1024 * 1024  # 1 MiB

#: Format struct untuk header: '>' big-endian, 'I' unsigned int (4 byte).
_HEADER_STRUCT = struct.Struct(">I")


# ---------------------------------------------------------------------------
# 2. Message Type
# ---------------------------------------------------------------------------

class MessageType:
    """Katalog seluruh `type` message dalam protokol ClassSync.

    Dipakai sebagai konstanta string agar tidak ada "magic string" yang
    tersebar di seluruh codebase. Semua type terdaftar di :data:`ALL` untuk
    keperluan validasi.
    """

    # --- Dikerjakan / dipakai langsung oleh Anggota 1 ---
    # Client -> Server (TCP)
    AUTH = "AUTH"
    JOIN_CLASS = "JOIN_CLASS"
    LEAVE_CLASS = "LEAVE_CLASS"
    SLIDE_CMD = "SLIDE_CMD"

    # Server -> Client (TCP)
    AUTH_OK = "AUTH_OK"
    AUTH_FAIL = "AUTH_FAIL"
    CLASS_JOINED = "CLASS_JOINED"
    SLIDE_UPDATE = "SLIDE_UPDATE"
    ERROR = "ERROR"
    DUPLICATE_LOGIN = "DUPLICATE_LOGIN"
    KICK = "KICK"

    # --- Disiapkan untuk anggota lain (quiz engine, session, UDP) ---
    # Client -> Server (TCP)
    CREATE_CLASS = "CREATE_CLASS"
    QUIZ_LAUNCH = "QUIZ_LAUNCH"
    SUBMIT_ANSWER = "SUBMIT_ANSWER"

    # Server -> Client (TCP)
    CLASS_CREATED = "CLASS_CREATED"
    PARTICIPANT_UPDATE = "PARTICIPANT_UPDATE"
    QUIZ_START = "QUIZ_START"
    ANSWER_PROGRESS = "ANSWER_PROGRESS"
    QUIZ_END = "QUIZ_END"
    LEADERBOARD = "LEADERBOARD"

    # UDP (heartbeat & presence)
    HEARTBEAT = "HEARTBEAT"
    PRESENCE = "PRESENCE"

    #: Himpunan seluruh type valid — dipakai oleh validate_message_type().
    ALL: frozenset = frozenset(
        {
            AUTH,
            JOIN_CLASS,
            LEAVE_CLASS,
            SLIDE_CMD,
            AUTH_OK,
            AUTH_FAIL,
            CLASS_JOINED,
            SLIDE_UPDATE,
            ERROR,
            DUPLICATE_LOGIN,
            KICK,
            CREATE_CLASS,
            QUIZ_LAUNCH,
            SUBMIT_ANSWER,
            CLASS_CREATED,
            PARTICIPANT_UPDATE,
            QUIZ_START,
            ANSWER_PROGRESS,
            QUIZ_END,
            LEADERBOARD,
            HEARTBEAT,
            PRESENCE,
        }
    )


# ---------------------------------------------------------------------------
# 3. Error Code
# ---------------------------------------------------------------------------

class ErrorCode:
    """Kode error standar protokol ClassSync.

    Range 4xxx untuk kesalahan dari sisi client (request tidak valid /
    melanggar aturan), 5xxx untuk kesalahan internal server.
    """

    UNAUTHORIZED = 4001          # Request dikirim sebelum AUTH berhasil
    DUPLICATE_LOGIN = 4002       # Username sudah punya sesi aktif
    CLASS_NOT_FOUND = 4003       # Kode kelas tidak ditemukan
    PERMISSION_DENIED = 4004     # Aksi host dilakukan non-host
    MALFORMED_PACKET = 4005      # JSON invalid / field wajib hilang
    ANSWER_TOO_LATE = 4006       # Jawaban dikirim setelah timer habis
    NOT_IN_CLASS = 4007          # Aksi butuh status di dalam kelas
    INVALID_MESSAGE_TYPE = 4008  # Field `type` tidak dikenal
    PAYLOAD_TOO_LARGE = 4009     # Payload melebihi MAX_PAYLOAD_SIZE
    INTERNAL_SERVER_ERROR = 5000  # Kesalahan tak terduga di server

    #: Nama simbolik per kode — berguna untuk logging & dokumentasi.
    NAMES: Dict[int, str] = {
        UNAUTHORIZED: "UNAUTHORIZED",
        DUPLICATE_LOGIN: "DUPLICATE_LOGIN",
        CLASS_NOT_FOUND: "CLASS_NOT_FOUND",
        PERMISSION_DENIED: "PERMISSION_DENIED",
        MALFORMED_PACKET: "MALFORMED_PACKET",
        ANSWER_TOO_LATE: "ANSWER_TOO_LATE",
        NOT_IN_CLASS: "NOT_IN_CLASS",
        INVALID_MESSAGE_TYPE: "INVALID_MESSAGE_TYPE",
        PAYLOAD_TOO_LARGE: "PAYLOAD_TOO_LARGE",
        INTERNAL_SERVER_ERROR: "INTERNAL_SERVER_ERROR",
    }

    #: Pesan default per kode — dipakai bila pemanggil tidak memberi pesan.
    DEFAULT_MESSAGES: Dict[int, str] = {
        UNAUTHORIZED: "Unauthorized",
        DUPLICATE_LOGIN: "Duplicate login detected",
        CLASS_NOT_FOUND: "Class not found",
        PERMISSION_DENIED: "Permission denied",
        MALFORMED_PACKET: "Malformed packet",
        ANSWER_TOO_LATE: "Answer rejected: timer expired",
        NOT_IN_CLASS: "You are not in a class",
        INVALID_MESSAGE_TYPE: "Unknown message type",
        PAYLOAD_TOO_LARGE: "Payload too large",
        INTERNAL_SERVER_ERROR: "Internal server error",
    }


# ---------------------------------------------------------------------------
# 4. Exception
# ---------------------------------------------------------------------------

class ProtocolError(Exception):
    """Error level protokol yang membawa kode error ClassSync.

    Handler menangkap exception ini lalu mengubahnya menjadi message
    ``ERROR`` yang dikirim balik ke client via :func:`send_error`.
    """

    def __init__(self, code: int, message: Optional[str] = None):
        self.code = code
        self.message = message or ErrorCode.DEFAULT_MESSAGES.get(code, "Protocol error")
        super().__init__(f"[{code} {ErrorCode.NAMES.get(code, 'UNKNOWN')}] {self.message}")


# ---------------------------------------------------------------------------
# 5. Encode / Decode / Framing
# ---------------------------------------------------------------------------

def encode_message(msg: Dict[str, Any]) -> bytes:
    """Serialize sebuah message dict menjadi bytes ber-frame siap kirim TCP.

    Langkah:
        1. dict -> string JSON.
        2. string JSON -> bytes UTF-8 (payload).
        3. hitung panjang payload, validasi terhadap MAX_PAYLOAD_SIZE.
        4. bungkus panjang ke header 4-byte big-endian.
        5. gabung header + payload.

    Raises:
        ProtocolError: bila message tidak bisa di-serialize ke JSON, atau
            payload melebihi MAX_PAYLOAD_SIZE.
    """
    try:
        payload = json.dumps(msg, ensure_ascii=False).encode(ENCODING)
    except (TypeError, ValueError) as exc:
        raise ProtocolError(
            ErrorCode.INTERNAL_SERVER_ERROR,
            f"Failed to serialize message: {exc}",
        ) from exc

    if len(payload) > MAX_PAYLOAD_SIZE:
        raise ProtocolError(
            ErrorCode.PAYLOAD_TOO_LARGE,
            f"Outgoing payload {len(payload)} bytes exceeds limit {MAX_PAYLOAD_SIZE}",
        )

    header = _HEADER_STRUCT.pack(len(payload))
    return header + payload


def decode_payload(payload: bytes) -> Dict[str, Any]:
    """Decode raw payload bytes (tanpa header) menjadi message dict tervalidasi.

    Validasi yang dilakukan:
        * payload harus JSON valid,
        * hasil decode harus berupa objek/dict (bukan list/angka/str),
        * field ``type`` harus ada.

    Raises:
        ProtocolError(MALFORMED_PACKET): bila salah satu validasi gagal.
    """
    try:
        msg = json.loads(payload.decode(ENCODING))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ProtocolError(
            ErrorCode.MALFORMED_PACKET, f"Invalid JSON payload: {exc}"
        ) from exc

    if not isinstance(msg, dict):
        raise ProtocolError(
            ErrorCode.MALFORMED_PACKET, "Payload must be a JSON object"
        )

    if "type" not in msg:
        raise ProtocolError(
            ErrorCode.MALFORMED_PACKET, "Missing required field 'type'"
        )

    return msg


async def read_message(reader: asyncio.StreamReader) -> Dict[str, Any]:
    """Baca tepat satu message ber-frame dari TCP stream.

    Membaca 4-byte header lebih dulu untuk mengetahui panjang payload, lalu
    membaca payload sebanyak itu. Pemakaian ``readexactly`` memastikan kita
    tidak salah baca akibat fragmentation.

    Raises:
        asyncio.IncompleteReadError: bila koneksi tertutup di tengah pembacaan
            (atau client disconnect bersih). Pemanggil (tcp_handler) yang
            menentukan ini sebagai disconnect — bukan error protokol.
        ProtocolError(PAYLOAD_TOO_LARGE): bila header mengklaim panjang yang
            melebihi MAX_PAYLOAD_SIZE.
        ProtocolError(MALFORMED_PACKET): bila payload bukan JSON valid / tanpa
            field `type` (diteruskan dari decode_payload).
    """
    header = await reader.readexactly(HEADER_SIZE)
    (length,) = _HEADER_STRUCT.unpack(header)

    if length > MAX_PAYLOAD_SIZE:
        # Header mengklaim payload sangat besar. Kita tidak ikut membaca
        # payload-nya (bisa jadi serangan). Pemanggil sebaiknya menutup
        # koneksi setelah menerima error ini karena stream sudah tidak sinkron.
        raise ProtocolError(
            ErrorCode.PAYLOAD_TOO_LARGE,
            f"Declared payload {length} bytes exceeds limit {MAX_PAYLOAD_SIZE}",
        )

    payload = await reader.readexactly(length)
    return decode_payload(payload)


async def send_message(writer: asyncio.StreamWriter, msg: Dict[str, Any]) -> None:
    """Encode lalu kirim satu message lewat TCP, dan tunggu buffer ter-flush."""
    writer.write(encode_message(msg))
    await writer.drain()


async def send_error(
    writer: asyncio.StreamWriter,
    code: int,
    message: Optional[str] = None,
) -> None:
    """Kirim message ``ERROR`` standar ke client.

    Bila ``message`` tidak diberikan, dipakai pesan default untuk kode tsb.
    """
    await send_message(
        writer,
        {
            "type": MessageType.ERROR,
            "code": code,
            "message": message or ErrorCode.DEFAULT_MESSAGES.get(code, "Error"),
        },
    )


# ---------------------------------------------------------------------------
# 6. Validasi Message
# ---------------------------------------------------------------------------

def validate_message_type(msg_type: Any) -> str:
    """Pastikan ``msg_type`` adalah type yang dikenal protokol.

    Returns:
        str: type yang valid (dikembalikan apa adanya agar enak di-chain).

    Raises:
        ProtocolError(INVALID_MESSAGE_TYPE): bila type tidak dikenal.
    """
    if msg_type not in MessageType.ALL:
        raise ProtocolError(
            ErrorCode.INVALID_MESSAGE_TYPE,
            f"Unknown message type: {msg_type!r}",
        )
    return msg_type


def validate_required_fields(msg: Dict[str, Any], required: Iterable[str]) -> None:
    """Pastikan seluruh field wajib ada (dan tidak ``None``) dalam message.

    Raises:
        ProtocolError(MALFORMED_PACKET): pada field wajib pertama yang hilang,
            dengan pesan yang menyebut nama field tersebut.
    """
    for field in required:
        if field not in msg or msg[field] is None:
            raise ProtocolError(
                ErrorCode.MALFORMED_PACKET,
                f"Malformed packet: missing required field '{field}'",
            )
