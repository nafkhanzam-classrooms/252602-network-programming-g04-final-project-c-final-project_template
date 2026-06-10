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

    def __init__(self, session_manager: Any, quiz_engine: Any = None):
        self.session_manager = session_manager
        #: QuizEngine opsional. Bila None, handler quiz menolak dengan error
        #: internal — menjaga kompatibilitas dengan pemanggilan lama/unit test.
        self.quiz_engine = quiz_engine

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
            # Tangkap status host SEBELUM teardown agar bisa cancel quiz bila
            # host yang pergi (timer quiz tak boleh menggantung tanpa host).
            host_class: Optional[str] = None
            try:
                if ctx.username:
                    code = self.session_manager.get_class_code_for_user(ctx.username)
                    if code and self.session_manager.is_host(ctx.username, code):
                        host_class = code
            except Exception:  # noqa: BLE001
                host_class = None

            try:
                await _maybe_await(
                    self.session_manager.disconnect_client(ctx.session_token)
                )
            except Exception:  # noqa: BLE001
                log.exception("Error during disconnect cleanup for %s", ctx.addr)

            if host_class and self.quiz_engine is not None:
                try:
                    self.quiz_engine.cancel_quiz(host_class, reason="Host disconnected")
                except Exception:  # noqa: BLE001
                    log.debug("cancel_quiz failed for class=%s", host_class)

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
            MessageType.CREATE_CLASS: self.handle_create_class,
            MessageType.QUIZ_LAUNCH: self.handle_quiz_launch,
            MessageType.SUBMIT_ANSWER: self.handle_submit_answer,
            # Tidak ada type GET_LEADERBOARD di protocol.py; client meminta
            # leaderboard dengan mengirim type LEADERBOARD (server membroadcast-nya).
            MessageType.LEADERBOARD: self.handle_get_leaderboard,
        }

        handler = handlers.get(msg_type)
        if handler is None:
            # Type dikenal protokol tapi belum punya handler server (mis.
            # PARTICIPANT_UPDATE / PRESENCE yang ditangani di jalur lain).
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
        elif (result or {}).get("status") == "duplicate":
            # Username sudah punya sesi aktif → kirim DUPLICATE_LOGIN (4002),
            # BUKAN AUTH_FAIL, sesuai kontrak protokol.
            log.warning("AUTH duplicate username=%s addr=%s", username, ctx.addr)
            await send_message(
                writer,
                {
                    "type": MessageType.DUPLICATE_LOGIN,
                    "code": ErrorCode.DUPLICATE_LOGIN,  # 4002
                    "message": "Username already logged in",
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

    # -- Quiz handlers (integrasi QuizEngine) -------------------------------

    def _require_quiz_engine(self) -> Any:
        """Pastikan QuizEngine tersedia; kalau tidak lempar INTERNAL error."""
        if self.quiz_engine is None:
            raise ProtocolError(
                ErrorCode.INTERNAL_SERVER_ERROR, "Quiz engine unavailable"
            )
        return self.quiz_engine

    def _active_class_or_raise(self, ctx: ClientContext) -> str:
        """Ambil class_code aktif user; lempar NOT_IN_CLASS bila belum join."""
        class_code = self.session_manager.get_class_code_for_user(ctx.username)
        if not class_code:
            raise ProtocolError(ErrorCode.NOT_IN_CLASS, "You are not in a class")
        return class_code

    async def handle_create_class(
        self,
        ctx: ClientContext,
        msg: Dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> None:
        """Tangani ``CREATE_CLASS``: buat kelas (pemanggil jadi host), balas CLASS_CREATED.

        Diperlukan karena ``SessionManager.join_class`` tidak meng-auto-create
        kelas; tanpa ini tak ada kelas yang bisa di-host untuk quiz.
        """
        self._require_auth(ctx)
        result = await _maybe_await(
            self.session_manager.create_class(ctx.session_token, msg.get("class_code"))
        )
        if result and result.get("success"):
            ctx.role = "host"
            log.info("CREATE_CLASS ok host=%s class=%s",
                     ctx.username, result.get("class_code"))
            await send_message(
                writer,
                {
                    "type": MessageType.CLASS_CREATED,
                    "class_code": result.get("class_code"),
                    "slide_index": result.get("slide_index", 0),
                    "participants": result.get("participants", []),
                },
            )
        else:
            code = (result or {}).get("code", ErrorCode.PERMISSION_DENIED)
            raise ProtocolError(code, (result or {}).get("message"))

    async def handle_quiz_launch(
        self,
        ctx: ClientContext,
        msg: Dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> None:
        """Tangani ``QUIZ_LAUNCH``: host meluncurkan kuis (host-only via engine).

        Sukses: tidak ada ACK khusus karena QUIZ_START sudah dibroadcast engine.
        Gagal: ERROR dengan code+message dari engine (bukan host -> 4004).
        """
        self._require_auth(ctx)
        engine = self._require_quiz_engine()
        validate_required_fields(
            msg, ("question", "choices", "duration_sec", "correct_answer")
        )
        class_code = self._active_class_or_raise(ctx)

        result = await engine.launch_quiz(
            ctx.username,
            class_code,
            msg["question"],
            msg["choices"],
            msg["duration_sec"],
            msg["correct_answer"],
        )
        if not result.get("ok"):
            raise ProtocolError(
                result.get("code", ErrorCode.MALFORMED_PACKET),
                result.get("message"),
            )
        log.info("QUIZ_LAUNCH ok host=%s class=%s qid=%s",
                 ctx.username, class_code, result.get("question_id"))

    async def handle_submit_answer(
        self,
        ctx: ClientContext,
        msg: Dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> None:
        """Tangani ``SUBMIT_ANSWER``: catat jawaban; ANSWER_PROGRESS dibroadcast engine."""
        self._require_auth(ctx)
        engine = self._require_quiz_engine()
        validate_required_fields(msg, ("question_id", "answer"))
        class_code = self._active_class_or_raise(ctx)

        result = await engine.submit_answer(
            ctx.username, class_code, msg["question_id"], msg["answer"]
        )
        if not result.get("ok"):
            raise ProtocolError(
                result.get("code", ErrorCode.MALFORMED_PACKET),
                result.get("message"),
            )

    async def handle_get_leaderboard(
        self,
        ctx: ClientContext,
        msg: Dict[str, Any],
        writer: asyncio.StreamWriter,
    ) -> None:
        """Tangani permintaan leaderboard (type LEADERBOARD): broadcast ke kelas.

        Boleh dipanggil host maupun participant selama sudah join kelas.
        """
        self._require_auth(ctx)
        engine = self._require_quiz_engine()
        class_code = self._active_class_or_raise(ctx)
        await engine.broadcast_leaderboard(class_code)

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
