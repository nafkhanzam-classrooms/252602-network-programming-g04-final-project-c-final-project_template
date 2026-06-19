"""Minimal WebSocket (RFC 6455) server primitives di atas asyncio streams.

Sengaja ditulis tanpa dependency eksternal (tidak pakai aiohttp/websockets)
agar gateway tetap ringan, jalan di Python mana pun (termasuk versi sangat baru
tanpa wheel pihak ketiga), dan konsisten dengan semangat final project yang
"mengimplementasikan jaringan sendiri".

Cakupan yang didukung (cukup untuk demo lokal):
    * Handshake upgrade HTTP/1.1 -> WebSocket (Sec-WebSocket-Accept).
    * Frame teks (opcode 0x1) tak terfragmentasi, dua arah.
    * Unmasking frame dari client (wajib oleh spec), frame server tak di-mask.
    * Kontrol PING/PONG/CLOSE dasar.

Tidak mendukung fragmentasi/continuation frame & ekstensi — tidak diperlukan
untuk pesan JSON kecil dari browser.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import struct
from typing import Optional, Tuple

#: GUID ajaib RFC 6455 untuk menghitung Sec-WebSocket-Accept.
_WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

# Opcode WebSocket.
OP_CONT = 0x0
OP_TEXT = 0x1
OP_BINARY = 0x2
OP_CLOSE = 0x8
OP_PING = 0x9
OP_PONG = 0xA


def compute_accept(key: str) -> str:
    """Hitung nilai header ``Sec-WebSocket-Accept`` dari ``Sec-WebSocket-Key``."""
    digest = hashlib.sha1((key + _WS_GUID).encode("ascii")).digest()
    return base64.b64encode(digest).decode("ascii")


def handshake_response(key: str) -> bytes:
    """Bangun bytes response HTTP 101 Switching Protocols untuk upgrade WS."""
    accept = compute_accept(key)
    return (
        "HTTP/1.1 101 Switching Protocols\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Accept: {accept}\r\n"
        "\r\n"
    ).encode("ascii")


def encode_frame(payload: bytes, opcode: int = OP_TEXT) -> bytes:
    """Encode satu frame WebSocket server->client (FIN=1, tanpa mask)."""
    header = bytearray()
    header.append(0x80 | (opcode & 0x0F))  # FIN + opcode

    length = len(payload)
    if length < 126:
        header.append(length)
    elif length < 65536:
        header.append(126)
        header += struct.pack(">H", length)
    else:
        header.append(127)
        header += struct.pack(">Q", length)

    return bytes(header) + payload


async def read_frame(
    reader: asyncio.StreamReader,
) -> Optional[Tuple[int, bytes]]:
    """Baca satu frame WebSocket dari client. Return ``(opcode, payload)``.

    Return ``None`` bila koneksi tertutup. Frame dari client selalu di-mask
    sesuai spec, jadi payload otomatis di-unmask di sini.
    """
    try:
        b1b2 = await reader.readexactly(2)
    except (asyncio.IncompleteReadError, ConnectionError):
        return None

    b1, b2 = b1b2[0], b1b2[1]
    opcode = b1 & 0x0F
    masked = bool(b2 & 0x80)
    length = b2 & 0x7F

    try:
        if length == 126:
            (length,) = struct.unpack(">H", await reader.readexactly(2))
        elif length == 127:
            (length,) = struct.unpack(">Q", await reader.readexactly(8))

        mask = await reader.readexactly(4) if masked else b""
        payload = await reader.readexactly(length) if length else b""
    except (asyncio.IncompleteReadError, ConnectionError):
        return None

    if masked and payload:
        payload = bytes(payload[i] ^ mask[i % 4] for i in range(len(payload)))

    return opcode, payload


class WSConnection:
    """Pembungkus tipis koneksi WebSocket di atas StreamReader/Writer."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        self.reader = reader
        self.writer = writer
        self._closed = False

    async def send_text(self, text: str) -> None:
        """Kirim satu frame teks ke browser (idempoten saat sudah tertutup)."""
        if self._closed:
            return
        try:
            self.writer.write(encode_frame(text.encode("utf-8"), OP_TEXT))
            await self.writer.drain()
        except (ConnectionError, RuntimeError):
            self._closed = True

    async def _send_control(self, opcode: int, payload: bytes = b"") -> None:
        if self._closed:
            return
        try:
            self.writer.write(encode_frame(payload, opcode))
            await self.writer.drain()
        except (ConnectionError, RuntimeError):
            self._closed = True

    async def recv_text(self) -> Optional[str]:
        """Baca pesan teks berikutnya. Tangani PING/PONG/CLOSE secara transparan.

        Return string teks, atau ``None`` saat koneksi ditutup client.
        """
        while not self._closed:
            frame = await read_frame(self.reader)
            if frame is None:
                self._closed = True
                return None
            opcode, payload = frame

            if opcode == OP_TEXT:
                try:
                    return payload.decode("utf-8")
                except UnicodeDecodeError:
                    continue  # abaikan frame teks rusak
            if opcode == OP_PING:
                await self._send_control(OP_PONG, payload)
                continue
            if opcode == OP_CLOSE:
                await self._send_control(OP_CLOSE)
                self._closed = True
                return None
            # OP_PONG / OP_BINARY / continuation -> abaikan untuk demo.
        return None

    async def close(self) -> None:
        """Kirim close frame & tutup writer dengan aman."""
        await self._send_control(OP_CLOSE)
        self._closed = True
        try:
            if not self.writer.is_closing():
                self.writer.close()
                await self.writer.wait_closed()
        except (ConnectionError, OSError):
            pass
