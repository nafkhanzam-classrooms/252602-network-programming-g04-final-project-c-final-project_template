"""ClassSync UDP datagram handler (Anggota 1 — Step 6).

UDP dipakai untuk lalu-lintas non-kritis & sering: **heartbeat** dan
**presence**. Berbeda dari TCP, UDP tidak butuh framing length-prefix — tiap
datagram sudah satu unit utuh berisi JSON langsung. UDP juga *connectionless*
dan boleh hilang; itu dapat diterima untuk heartbeat (cukup yang terbaru).

Scope Anggota 1 (bootstrap minimal):

    1. Menerima datagram JSON.
    2. Decode JSON.
    3. Mengenali message ``HEARTBEAT``.
    4. Mencatat heartbeat ke log.
    5. Menolak packet UDP malformed tanpa crash.

Integrasi lanjutan (bagian session/heartbeat — anggota lain):
    Bila ``session_manager`` menyediakan method ``record_heartbeat(username,
    addr)``, handler ini akan memanggilnya tiap HEARTBEAT diterima (mendukung
    sync maupun ``async``). Bila method tidak ada, heartbeat cukup dicatat ke
    log — sehingga handler tetap jalan sebelum logika timeout selesai dibuat.
"""

from __future__ import annotations

import asyncio
import inspect
import json
from typing import Any, Dict, Optional, Tuple

from server.logger import get_logger
from server.protocol import ENCODING, MessageType


def decode_datagram(data: bytes) -> Dict[str, Any]:
    """Decode raw datagram UDP menjadi message dict tervalidasi.

    Raises:
        ValueError: bila bukan JSON valid, bukan objek, atau tanpa field
            ``type``. Pemanggil menangkapnya sebagai "malformed" lalu mengabaikan
            datagram (UDP tidak punya jalur balik error yang reliabel).
    """
    try:
        msg = json.loads(data.decode(ENCODING))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise ValueError(f"invalid JSON: {exc}") from exc
    if not isinstance(msg, dict):
        raise ValueError("datagram bukan objek JSON")
    if "type" not in msg:
        raise ValueError("datagram tanpa field 'type'")
    return msg


class UDPProtocol(asyncio.DatagramProtocol):
    """Endpoint UDP ClassSync: decode, kenali HEARTBEAT, tahan malformed.

    Dirancang agar **tidak pernah** menjatuhkan server: semua error per-datagram
    ditangani lokal dan hanya menghasilkan log warning.
    """

    def __init__(self, session_manager: Optional[Any] = None):
        self.session_manager = session_manager
        self.transport: Optional[asyncio.DatagramTransport] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._log = get_logger()

    # -- Lifecycle ----------------------------------------------------------

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self.transport = transport  # type: ignore[assignment]
        try:
            self._loop = asyncio.get_running_loop()
        except RuntimeError:  # pragma: no cover
            self._loop = None

    def connection_lost(self, exc: Optional[Exception]) -> None:
        if exc:
            self._log.debug("UDP connection lost: %s", exc)

    def error_received(self, exc: Exception) -> None:
        # Mis. ICMP port-unreachable di Windows saat mengirim ke peer mati —
        # tidak fatal untuk server.
        self._log.debug("UDP error_received: %s", exc)

    # -- Inbound ------------------------------------------------------------

    def datagram_received(self, data: bytes, addr: Tuple[str, int]) -> None:
        peer = f"{addr[0]}:{addr[1]}"
        try:
            msg = decode_datagram(data)
        except ValueError as exc:
            self._log.warning("Malformed UDP datagram from %s: %s", peer, exc)
            return

        msg_type = msg.get("type")
        if msg_type == MessageType.HEARTBEAT:
            self._handle_heartbeat(msg, addr)
        elif msg_type == MessageType.PRESENCE:
            self._log.info("PRESENCE from %s username=%s", peer, msg.get("username"))
        else:
            # Type dikenal/tak dikenal lain via UDP belum ditangani di scope ini.
            self._log.info("UDP datagram type=%s from %s", msg_type, peer)

    def _handle_heartbeat(self, msg: Dict[str, Any], addr: Tuple[str, int]) -> None:
        """Catat heartbeat & teruskan ke session_manager bila tersedia."""
        peer = f"{addr[0]}:{addr[1]}"
        username = msg.get("username")
        self._log.info("HEARTBEAT from %s username=%s", peer, username)

        record = getattr(self.session_manager, "record_heartbeat", None)
        if record is None:
            return  # logika timeout belum ada — cukup tercatat di log.

        try:
            result = record(username, addr)
            # record_heartbeat boleh async; jadwalkan tanpa memblok callback.
            if inspect.isawaitable(result) and self._loop is not None:
                self._loop.create_task(self._await_quietly(result))
        except Exception:  # noqa: BLE001 — heartbeat jangan menjatuhkan server
            self._log.exception("record_heartbeat failed for %s", username)

    async def _await_quietly(self, awaitable: Any) -> None:
        try:
            await awaitable
        except Exception:  # noqa: BLE001
            self._log.exception("Async record_heartbeat failed")


async def start_udp_server(
    loop: asyncio.AbstractEventLoop,
    host: str,
    port: int,
    session_manager: Optional[Any] = None,
) -> Tuple[asyncio.DatagramTransport, UDPProtocol]:
    """Buat & mulai UDP datagram endpoint di ``host:port``.

    Returns:
        (transport, protocol) — transport ditutup saat graceful shutdown.
    """
    transport, protocol = await loop.create_datagram_endpoint(
        lambda: UDPProtocol(session_manager),
        local_addr=(host, port),
    )
    get_logger().info("UDP server listening on %s:%d", host, port)
    return transport, protocol
