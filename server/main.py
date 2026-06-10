"""ClassSync server entry point (Anggota 1 — Step 5).

Menjalankan dua server dalam **satu** ``asyncio`` event loop:

    * TCP server di port 8888 — message kritis (AUTH, JOIN, SLIDE, dst.) dengan
      framing 4-byte length-prefix (lihat :mod:`server.protocol`).
    * UDP endpoint di port 8889 — datagram non-kritis (heartbeat/presence),
      ditangani oleh :mod:`server.udp_handler`.

Keduanya digerakkan oleh loop yang sama sehingga ribuan koneksi ditangani
secara concurrent tanpa thread — tiap koneksi TCP jadi satu coroutine
(``TCPHandler.handle_client``).

Jalankan dengan::

    python -m server.main

Hentikan dengan ``Ctrl+C`` — server menutup TCP server & UDP transport dengan
rapi (graceful shutdown) tanpa traceback panjang.
"""

from __future__ import annotations

import asyncio
from typing import Optional

from server.logger import get_logger, setup_logger
from server.session_interface import FakeSessionManager
from server.tcp_handler import TCPHandler
from server.udp_handler import start_udp_server

# ---------------------------------------------------------------------------
# Konfigurasi alamat & port
# ---------------------------------------------------------------------------

#: 0.0.0.0 = listen di semua interface (bukan hanya localhost) agar client lain
#: di jaringan bisa terhubung saat demo.
HOST: str = "0.0.0.0"
TCP_PORT: int = 8888
UDP_PORT: int = 8889


# ---------------------------------------------------------------------------
# Startup helpers
# ---------------------------------------------------------------------------

async def start_tcp_server(handler: TCPHandler) -> asyncio.AbstractServer:
    """Buat & mulai TCP server. Tiap koneksi -> coroutine handle_client."""
    server = await asyncio.start_server(handler.handle_client, HOST, TCP_PORT)
    get_logger().info("TCP server listening on %s:%d", HOST, TCP_PORT)
    return server


async def graceful_shutdown(
    tcp_server: Optional[asyncio.AbstractServer],
    udp_transport: Optional[asyncio.DatagramTransport],
) -> None:
    """Tutup TCP server & UDP transport, lalu catat log shutdown."""
    log = get_logger()
    log.info("ClassSync server shutting down...")

    if tcp_server is not None:
        tcp_server.close()
        try:
            await tcp_server.wait_closed()
        except Exception:  # noqa: BLE001
            log.debug("Error while waiting TCP server close")

    if udp_transport is not None:
        udp_transport.close()

    log.info("ClassSync server stopped. Bye.")


# ---------------------------------------------------------------------------
# Main coroutine & runner
# ---------------------------------------------------------------------------

async def main() -> None:
    """Setup logger, session manager, lalu jalankan TCP+UDP sampai dihentikan."""
    setup_logger()
    log = get_logger()
    log.info("ClassSync server starting...")

    # Sementara memakai FakeSessionManager (Step 4). Diganti session_manager
    # asli oleh anggota lain tanpa mengubah wiring di sini — cukup tukar objek.
    session_manager = FakeSessionManager()
    handler = TCPHandler(session_manager)

    loop = asyncio.get_running_loop()
    tcp_server: Optional[asyncio.AbstractServer] = None
    udp_transport: Optional[asyncio.DatagramTransport] = None

    try:
        tcp_server = await start_tcp_server(handler)
        udp_transport, _ = await start_udp_server(
            loop, HOST, UDP_PORT, session_manager
        )
        log.info("ClassSync server ready. Press Ctrl+C to stop.")
        # Jalan selamanya sampai task ini di-cancel (Ctrl+C / shutdown).
        await tcp_server.serve_forever()
    except asyncio.CancelledError:
        pass  # normal saat shutdown
    finally:
        await graceful_shutdown(tcp_server, udp_transport)


def run() -> None:
    """Bungkus ``asyncio.run`` agar Ctrl+C tidak memuntahkan traceback."""
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        # asyncio.run sudah men-cancel main() (graceful_shutdown jalan di
        # finally); cukup keluar diam-diam.
        pass


if __name__ == "__main__":
    run()
