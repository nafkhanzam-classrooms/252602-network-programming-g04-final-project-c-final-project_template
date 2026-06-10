"""ClassSync TCP connection handler (Anggota 1 — Step 3).

Modul ini menerima koneksi TCP dari client, membaca message ber-frame sesuai
:mod:`server.protocol`, lalu men-*dispatch* tiap message ke handler spesifik
berdasarkan field ``type``. Handler bertugas:

    1. Membaca message dari stream (delegasi ke ``protocol.read_message``).
    2. Validasi awal (auth state, field wajib, role).
    3. Meneruskan logika state ke ``session_manager`` (lihat Step 4).
    4. Mengirim response dengan format protokol yang sama.

Prinsip desain (lihat Risiko 3 di docs/do.md): handler **tidak** menyimpan
logika state class/quiz. Ia hanya memegang konteks ringan per-koneksi
(``ClientContext``: token sesi, username, role) dan mendelegasikan sisanya ke
``session_manager``. Dengan begitu handler tetap bisa diuji memakai fake/mock
session manager.

Kontrak ``session_manager`` yang dipakai (boleh ``async`` atau sync — keduanya
ditangani lewat :func:`_maybe_await`):

    authenticate(username, password, writer)   -> dict
    join_class(session_token, class_code)       -> dict
    leave_class(session_token)                   -> dict
    handle_slide_command(session_token, dir)     -> dict
    disconnect_client(session_token)             -> None
    broadcast_to_class(class_code, message)      -> None
"""

from __future__ import annotations

import asyncio
import inspect
from dataclasses import dataclass
from typing import Any, Dict, Optional

from server.logger import get_logger
from server.protocol import (
    ErrorCode,
    MessageType,
    ProtocolError,
    read_message,
    send_error,
    send_message,
    validate_message_type,
    validate_required_fields,
)

log = get_logger()


# ---------------------------------------------------------------------------
# Konteks per-koneksi
# ---------------------------------------------------------------------------

@dataclass
class ClientContext:
    """State ringan yang dipegang handler untuk satu koneksi TCP.

    Hanya menyimpan info hasil AUTH agar handler bisa memutuskan apakah sebuah
    request sudah ter-otorisasi. Detail state (class, slide, score) tetap milik
    ``session_manager``.
    """

    addr: str
    session_token: Optional[str] = None
    username: Optional[str] = None
    role: Optional[str] = None

    @property
    def is_authenticated(self) -> bool:
        return self.session_token is not None


async def _maybe_await(value: Any) -> Any:
    """Await ``value`` bila ia awaitable, kalau tidak kembalikan apa adanya.

    Membuat handler tahan terhadap ``session_manager`` yang method-nya sync
    (mis. mock pada unit test) maupun ``async`` (implementasi sebenarnya).
    """
    if inspect.isawaitable(value):
        return await value
    return value


# ---------------------------------------------------------------------------
# TCP Handler
# ---------------------------------------------------------------------------

class TCPHandler:
    """Handler koneksi TCP ClassSync.

    Satu instance dipakai bersama oleh seluruh koneksi; :meth:`handle_client`
    dijalankan sebagai coroutine terpisah per client oleh ``asyncio.start_server``.
    """

    def __init__(self, session_manager: Any):
        self.session_manager = session_manager

    # -- Lifecycle ----------------------------------------------------------

    async def handle_client(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        """Loop utama penanganan satu koneksi client.

        Callback untuk ``asyncio.start_server``. Membaca message satu per satu
        sampai client disconnect atau terjadi error yang memaksa koneksi
        ditutup. Dirancang agar **tidak pernah** menjatuhkan server: semua
        error per-koneksi ditangani lokal.
        """
        peer = writer.get_extra_info("peername")
        addr = f"{peer[0]}:{peer[1]}" if peer else "unknown"
        ctx = ClientContext(addr=addr)
        log.info("TCP client connected: %s", addr)

        try:
            while True:
                try:
                    msg = await read_message(reader)
                except asyncio.IncompleteReadError as exc:
                    # Stream tertutup saat readexactly. Bedakan dua kasus:
                    #   * partial kosong → client menutup koneksi tepat di batas
                    #     message (disconnect bersih, bukan error).
                    #   * partial berisi byte → koneksi putus di tengah message
                    #     (header/payload terpotong) → packet rusak.
                    if exc.partial:
                        log.warning(
                            "Truncated packet from %s: %d/%d bytes before close",
                            addr,
                            len(exc.partial),
                            exc.expected or 0,
                        )
                    else:
                        log.info("TCP client disconnected: %s", addr)
                    break
                except ProtocolError as exc:
                    # Packet rusak / payload terlalu besar. Kirim error bila
                    # bisa, catat, lalu tentukan apakah koneksi masih layak.
                    log.warning(
                        "Malformed packet from %s: [%s] %s",
                        addr,
                        exc.code,
                        exc.message,
                    )
                    await self._safe_send_error(writer, exc.code, exc.message)
                    if exc.code == ErrorCode.PAYLOAD_TOO_LARGE:
                        # Stream sudah tidak sinkron (payload tak ikut dibaca);
                        # menutup koneksi adalah pilihan paling aman.
                        break
                    continue

                # Dispatch message yang sudah valid secara framing.
                try:
                    await self.dispatch_message(ctx, msg, writer)
                except ProtocolError as exc:
                    log.warning(
                        "Rejected %s from %s: [%s] %s",
                        msg.get("type"),
                        addr,
                        exc.code,
                        exc.message,
                    )
                    await self._safe_send_error(writer, exc.code, exc.message)
                except Exception as exc:  # noqa: BLE001 — defensive boundary
                    log.exception("Internal error handling %s from %s", msg.get("type"), addr)
                    await self._safe_send_error(
                        writer, ErrorCode.INTERNAL_SERVER_ERROR, str(exc)
                    )
        except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError):
            log.warning("Connection reset by client %s", addr)
        except asyncio.CancelledError:
            # Server shutdown — biarkan finally membersihkan, lalu re-raise.
            raise
        except Exception:  # noqa: BLE001 — jangan biarkan satu koneksi mematikan server
            log.exception("Unexpected error in connection loop for %s", addr)
        finally:
            await self.close_client(ctx, writer)

    async def close_client(
        self,
        ctx: ClientContext,
        writer: asyncio.StreamWriter,
    ) -> None:
        """Bersihkan koneksi: lepas state di session_manager & tutup writer."""
        if ctx.session_token is not None:
            try:
                await _maybe_await(
                    self.session_manager.disconnect_client(ctx.session_token)
                )
            except Exception:  # noqa: BLE001
                log.exception("Error during disconnect cleanup for %s", ctx.addr)

        try:
            if not writer.is_closing():
                writer.close()
                await writer.wait_closed()
        except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError):
            pass
        except Exception:  # noqa: BLE001
            log.debug("Ignored error while closing writer for %s", ctx.addr)

        log.info("Connection closed: %s", ctx.addr)

    # -- Dispatch -----------------------------------------------------------

    async def dispatch_message(
        self,
        ctx: ClientContext,
        msg: Dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> None:
        """Route satu message ke handler sesuai field ``type``.

        ``read_message``/``decode_payload`` sudah menjamin ``type`` ada. Di sini
        kita validasi bahwa type tersebut dikenal, lalu arahkan ke handler.
        """
        msg_type = validate_message_type(msg["type"])

        handlers = {
            MessageType.AUTH: self.handle_auth,
            MessageType.JOIN_CLASS: self.handle_join_class,
            MessageType.LEAVE_CLASS: self.handle_leave_class,
            MessageType.SLIDE_CMD: self.handle_slide_cmd,
        }

        handler = handlers.get(msg_type)
        if handler is None:
            # Type dikenal protokol tapi belum ditangani di scope Anggota 1
            # (mis. QUIZ_LAUNCH). Akan diisi oleh anggota lain.
            raise ProtocolError(
                ErrorCode.INVALID_MESSAGE_TYPE,
                f"Message type not handled by server core: {msg_type}",
            )

        await handler(ctx, msg, writer)

    # -- Per-type handlers --------------------------------------------------

    async def handle_auth(
        self,
        ctx: ClientContext,
        msg: Dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> None:
        """Tangani ``AUTH``: validasi field, delegasi ke session_manager."""
        validate_required_fields(msg, ("username", "password"))
        username = msg["username"]
        password = msg["password"]

        result = await _maybe_await(
            self.session_manager.authenticate(username, password, writer)
        )

        if result and result.get("success"):
            ctx.session_token = result["session_token"]
            ctx.username = result.get("username", username)
            ctx.role = result.get("role")
            log.info("AUTH success username=%s addr=%s", ctx.username, ctx.addr)
            await send_message(
                writer,
                {
                    "type": MessageType.AUTH_OK,
                    "session_token": ctx.session_token,
                    "username": ctx.username,
                    "role": ctx.role,
                },
            )
        else:
            reason = (result or {}).get("reason", "Invalid username or password")
            log.warning("AUTH fail username=%s addr=%s", username, ctx.addr)
            await send_message(
                writer,
                {"type": MessageType.AUTH_FAIL, "reason": reason},
            )

    async def handle_join_class(
        self,
        ctx: ClientContext,
        msg: Dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> None:
        """Tangani ``JOIN_CLASS``: harus sudah AUTH, delegasi ke session_manager."""
        self._require_auth(ctx)
        validate_required_fields(msg, ("class_code",))
        class_code = msg["class_code"]

        result = await _maybe_await(
            self.session_manager.join_class(ctx.session_token, class_code)
        )

        if result and result.get("success"):
            log.info(
                "JOIN_CLASS ok username=%s class=%s",
                ctx.username,
                result.get("class_code", class_code),
            )
            await send_message(
                writer,
                {
                    "type": MessageType.CLASS_JOINED,
                    "class_code": result.get("class_code", class_code),
                    "slide_index": result.get("slide_index", 0),
                    "participants": result.get("participants", []),
                },
            )
        else:
            code = (result or {}).get("code", ErrorCode.CLASS_NOT_FOUND)
            message = (result or {}).get("message")
            raise ProtocolError(code, message)

    async def handle_leave_class(
        self,
        ctx: ClientContext,
        msg: Dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> None:
        """Tangani ``LEAVE_CLASS``: keluarkan client dari class via session_manager."""
        self._require_auth(ctx)

        await _maybe_await(self.session_manager.leave_class(ctx.session_token))

        log.info("LEAVE_CLASS username=%s addr=%s", ctx.username, ctx.addr)
        await send_message(
            writer,
            {"type": MessageType.LEAVE_CLASS, "status": "ok"},
        )

    async def handle_slide_cmd(
        self,
        ctx: ClientContext,
        msg: Dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> None:
        """Tangani ``SLIDE_CMD``: hanya host, lalu broadcast ``SLIDE_UPDATE``.

        Keputusan host-only didelegasikan ke ``session_manager`` (yang tahu
        siapa host kelas). Bila ditolak, ``result`` memuat ``success=False`` dan
        kode error (default PERMISSION_DENIED).
        """
        self._require_auth(ctx)
        validate_required_fields(msg, ("direction",))
        direction = msg["direction"]
        if direction not in ("next", "prev"):
            raise ProtocolError(
                ErrorCode.MALFORMED_PACKET,
                f"Invalid slide direction: {direction!r} (expected 'next' or 'prev')",
            )

        result = await _maybe_await(
            self.session_manager.handle_slide_command(ctx.session_token, direction)
        )

        if not (result and result.get("success")):
            code = (result or {}).get("code", ErrorCode.PERMISSION_DENIED)
            message = (result or {}).get("message", "Permission denied: host only")
            raise ProtocolError(code, message)

        class_code = result.get("class_code")
        slide_index = result.get("slide_index")
        log.info(
            "SLIDE_CMD host=%s class=%s dir=%s -> slide_index=%s",
            ctx.username,
            class_code,
            direction,
            slide_index,
        )

        # Broadcast update ke seluruh peserta kelas. Detail fan-out ada di
        # session_manager; handler hanya menyusun message-nya.
        await _maybe_await(
            self.session_manager.broadcast_to_class(
                class_code,
                {"type": MessageType.SLIDE_UPDATE, "slide_index": slide_index},
            )
        )

    # -- Helpers ------------------------------------------------------------

    @staticmethod
    def _require_auth(ctx: ClientContext) -> None:
        """Pastikan koneksi sudah AUTH; kalau belum lempar UNAUTHORIZED (4001)."""
        if not ctx.is_authenticated:
            raise ProtocolError(ErrorCode.UNAUTHORIZED, "Unauthorized")

    @staticmethod
    async def _safe_send_error(
        writer: asyncio.StreamWriter,
        code: int,
        message: Optional[str] = None,
    ) -> None:
        """Kirim ERROR tanpa pernah melempar (koneksi mungkin sudah putus)."""
        try:
            await send_error(writer, code, message)
        except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError):
            pass
        except Exception:  # noqa: BLE001
            log.debug("Failed to send error response (code=%s)", code)
