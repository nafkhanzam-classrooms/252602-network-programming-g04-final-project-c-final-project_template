"""Client TCP/UDP ringan untuk menguji server ClassSync (Anggota 1 — Step 8).

Bukan client UI final (itu bagian anggota lain). Ini helper minimal yang
"berbicara" protokol ClassSync agar test manual & smoke test bisa:

    * connect ke TCP server,
    * mengirim message ber-frame (encode_message dari server.protocol),
    * membaca message balasan (read 4-byte header + payload),
    * mengirim byte mentah (untuk simulasi packet rusak),
    * mengirim datagram UDP (heartbeat/presence).

Dipakai oleh ``tests/manual_test.py`` dan bisa dipakai ulang anggota lain.
"""

from __future__ import annotations

import asyncio
import json
import socket
import struct
from typing import Any, Dict, Optional

from server.protocol import ENCODING, HEADER_SIZE, encode_message

_HEADER = struct.Struct(">I")


class ClassSyncClient:
    """Koneksi TCP tunggal ke server ClassSync."""

    def __init__(self, host: str = "127.0.0.1", port: int = 8888):
        self.host = host
        self.port = port
        self.reader: Optional[asyncio.StreamReader] = None
        self.writer: Optional[asyncio.StreamWriter] = None

    async def connect(self) -> None:
        self.reader, self.writer = await asyncio.open_connection(self.host, self.port)

    async def __aenter__(self) -> "ClassSyncClient":
        await self.connect()
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.close()

    # -- Kirim --------------------------------------------------------------

    async def send(self, msg: Dict[str, Any]) -> None:
        """Encode (frame 4-byte) lalu kirim sebuah message dict."""
        assert self.writer is not None, "belum connect()"
        self.writer.write(encode_message(msg))
        await self.writer.drain()

    async def send_raw(self, data: bytes) -> None:
        """Kirim byte mentah apa adanya (untuk uji packet rusak)."""
        assert self.writer is not None, "belum connect()"
        self.writer.write(data)
        await self.writer.drain()

    async def send_framed_raw(self, payload: bytes) -> None:
        """Kirim header 4-byte (panjang payload) + payload mentah.

        Berguna untuk mengirim payload yang sengaja bukan JSON valid namun
        framing-nya benar (server akan membaca payload penuh lalu gagal decode).
        """
        await self.send_raw(_HEADER.pack(len(payload)) + payload)

    # -- Terima -------------------------------------------------------------

    async def recv(self, timeout: float = 3.0) -> Dict[str, Any]:
        """Baca satu message balasan (header + payload) dengan timeout."""
        assert self.reader is not None, "belum connect()"
        header = await asyncio.wait_for(self.reader.readexactly(HEADER_SIZE), timeout)
        (length,) = _HEADER.unpack(header)
        payload = await asyncio.wait_for(self.reader.readexactly(length), timeout)
        return json.loads(payload.decode(ENCODING))

    async def request(self, msg: Dict[str, Any], timeout: float = 3.0) -> Dict[str, Any]:
        """Kirim message lalu langsung tunggu satu balasan."""
        await self.send(msg)
        return await self.recv(timeout)

    async def close(self) -> None:
        if self.writer is not None and not self.writer.is_closing():
            self.writer.close()
            try:
                await self.writer.wait_closed()
            except (ConnectionResetError, BrokenPipeError, OSError):
                pass


def send_udp(
    msg: Dict[str, Any],
    host: str = "127.0.0.1",
    port: int = 8889,
) -> None:
    """Kirim satu datagram UDP JSON (mis. HEARTBEAT) — fire-and-forget."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.sendto(json.dumps(msg).encode(ENCODING), (host, port))
    finally:
        sock.close()


def send_udp_raw(data: bytes, host: str = "127.0.0.1", port: int = 8889) -> None:
    """Kirim datagram UDP mentah (untuk uji malformed)."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.sendto(data, (host, port))
    finally:
        sock.close()
