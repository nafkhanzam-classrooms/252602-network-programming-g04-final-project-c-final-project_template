"""ClassSync UDP heartbeat client.

``UDPHeartbeat`` mengirim datagram ``HEARTBEAT`` periodik ke server (port 8889)
agar server tahu client masih hidup. Tanpa heartbeat berkala, server akan
men-kick sesi (lihat ``udp_handler._heartbeat_monitor``).

Format datagram mengikuti ``udp_handler.py`` aktual: server hanya butuh field
``username`` (``record_heartbeat(username, addr)``). ``session_token`` ikut
disertakan bila ada agar kompatibel maju — field ekstra diabaikan server:

    {"type": "HEARTBEAT", "username": ..., "session_token": ...}

Datagram dikirim apa adanya (JSON UTF-8) TANPA 4-byte length prefix — UDP tidak
memakai framing.
"""

from __future__ import annotations

import asyncio
import json
import socket
from typing import Any, Dict, Optional

try:
    from client.protocol import ENCODING, MessageType
except ImportError:  # pragma: no cover
    from protocol import ENCODING, MessageType


class UDPHeartbeat:
    """Pengirim heartbeat UDP periodik (fire-and-forget, anti-crash)."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 8889,
        username: str = "",
        session_token: str = "",
        interval: float = 1.0,
    ):
        """Simpan tujuan & identitas; socket dibuat saat :meth:`start`."""
        self.host = host
        self.port = port
        self.username = username
        self.session_token = session_token
        self.interval = interval
        self._running = False
        self._sock: Optional[socket.socket] = None

    # -- Identity -----------------------------------------------------------

    def update_identity(self, username: str, session_token: str = "") -> None:
        """Set ``username``/``session_token`` (panggil setelah AUTH_OK)."""
        self.username = username
        self.session_token = session_token

    def _payload(self) -> Dict[str, Any]:
        """Bangun dict heartbeat sesuai format server."""
        msg: Dict[str, Any] = {"type": MessageType.HEARTBEAT, "username": self.username}
        if self.session_token:
            msg["session_token"] = self.session_token
        return msg

    # -- Loop ---------------------------------------------------------------

    async def start(self) -> None:
        """Loop pengiriman heartbeat tiap ``interval`` detik sampai di-stop.

        Memakai socket UDP non-blocking + ``loop.sock_sendto`` (butuh Python
        3.11+; fallback ke ``sock.sendto`` untuk versi lebih lama). Error
        jaringan transient diabaikan agar tidak crash.
        """
        self._running = True
        loop = asyncio.get_running_loop()
        if self._sock is None:
            self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            self._sock.setblocking(False)

        addr = (self.host, self.port)
        while self._running:
            try:
                data = json.dumps(self._payload(), ensure_ascii=False).encode(ENCODING)
                try:
                    await loop.sock_sendto(self._sock, data, addr)
                except AttributeError:
                    # Python < 3.11: loop.sock_sendto tidak ada.
                    self._sock.sendto(data, addr)
            except asyncio.CancelledError:
                raise  # dibatalkan saat shutdown — hentikan dengan rapi.
            except OSError:
                # Mis. jaringan sementara tidak tersedia / buffer penuh — abaikan.
                pass
            except Exception:  # noqa: BLE001 — heartbeat tidak boleh menjatuhkan client
                pass

            try:
                await asyncio.sleep(self.interval)
            except asyncio.CancelledError:
                raise

    # -- Teardown -----------------------------------------------------------

    def stop(self) -> None:
        """Set flag berhenti; loop akan keluar pada iterasi berikutnya."""
        self._running = False

    async def close(self) -> None:
        """Hentikan loop & tutup socket dengan aman."""
        self.stop()
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
            finally:
                self._sock = None
