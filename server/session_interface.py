"""Kontrak integrasi ClassSync antara TCP handler & session manager (Step 4).

Detail implementasi ``session_manager`` (logika session, class, participant,
score, reconnect) dikerjakan oleh anggota lain. Agar integrasi tidak ambigu,
Anggota 1 mendefinisikan **kontrak** di sini:

    * :class:`SessionManagerInterface` — abstract base class yang menetapkan
      nama method, signature, dan bentuk return yang dipanggil oleh
      :class:`server.tcp_handler.TCPHandler`.
    * :class:`FakeSessionManager` — implementasi in-memory minimal. Bukan versi
      produksi; dipakai untuk smoke test handler (Step 8/10) dan agar
      ``main.py`` (Step 5) bisa boot sebelum session_manager asli tersedia.

Bentuk return (dict) yang diharapkan handler:

    authenticate() -> AuthResult
        sukses : {success: True, username, role, session_token}
        gagal  : {success: False, reason: str}

    join_class() -> JoinResult
        sukses : {success: True, class_code, slide_index, participants: list}
        gagal  : {success: False, code: int, message: str}

    handle_slide_command() -> SlideResult
        sukses : {success: True, class_code, slide_index}
        gagal  : {success: False, code: int, message: str}

    leave_class()        -> {success: bool, ...} (handler hanya kirim status ok)
    disconnect_client()  -> None
    get_client_by_writer -> objek client / None
    broadcast_to_class() -> None

Catatan: method boleh sync maupun ``async`` — ``TCPHandler`` membungkus tiap
panggilan dengan ``_maybe_await`` sehingga keduanya didukung. Di interface ini
method dideklarasikan ``async`` karena implementasi sebenarnya bersifat I/O.
"""

from __future__ import annotations

import abc
import secrets
import time
from typing import Any, Dict, List, Optional


def _now() -> float:
    """Monotonic timestamp untuk pencatatan heartbeat."""
    return time.monotonic()

try:  # TypedDict opsional untuk dokumentasi tipe (tidak wajib saat runtime)
    from typing import TypedDict

    class AuthResult(TypedDict, total=False):
        success: bool
        username: str
        role: str
        session_token: str
        reason: str

    class JoinResult(TypedDict, total=False):
        success: bool
        class_code: str
        slide_index: int
        participants: List[str]
        code: int
        message: str

    class SlideResult(TypedDict, total=False):
        success: bool
        class_code: str
        slide_index: int
        code: int
        message: str
except Exception:  # pragma: no cover
    AuthResult = JoinResult = SlideResult = Dict[str, Any]  # type: ignore


from server.logger import get_logger
from server.protocol import ErrorCode, send_message

log = get_logger()


# ---------------------------------------------------------------------------
# Kontrak abstrak
# ---------------------------------------------------------------------------

class SessionManagerInterface(abc.ABC):
    """Kontrak method yang dipanggil ``TCPHandler``.

    Anggota lain cukup meng-subclass ini (atau menyediakan objek dengan
    signature yang sama — handler memakai duck typing) untuk memastikan
    integrasi mulus dengan server core.
    """

    @abc.abstractmethod
    async def authenticate(
        self, username: str, password: str, writer: Any
    ) -> "AuthResult":
        """Autentikasi client.

        Args:
            username: username dari message AUTH.
            password: password dari message AUTH.
            writer: ``asyncio.StreamWriter`` koneksi — disimpan agar server bisa
                push message ke client (broadcast, kick, dll.).

        Returns:
            ``{success: True, username, role, session_token}`` bila berhasil,
            atau ``{success: False, reason}`` bila gagal/duplikat login.
        """

    @abc.abstractmethod
    async def join_class(self, session_token: str, class_code: str) -> "JoinResult":
        """Masukkan client (sudah AUTH) ke sebuah class.

        Returns:
            ``{success: True, class_code, slide_index, participants}`` atau
            ``{success: False, code, message}`` (mis. code 4003 CLASS_NOT_FOUND).
        """

    @abc.abstractmethod
    async def leave_class(self, session_token: str) -> Dict[str, Any]:
        """Keluarkan client dari class-nya saat ini & bersihkan state class."""

    @abc.abstractmethod
    async def handle_slide_command(
        self, session_token: str, direction: str
    ) -> "SlideResult":
        """Proses perintah slide dari host.

        ``direction`` sudah divalidasi handler bernilai ``next``/``prev``.

        Returns:
            ``{success: True, class_code, slide_index}`` setelah slide berubah,
            atau ``{success: False, code, message}`` (mis. 4004 jika bukan host,
            4007 jika tidak di dalam class).
        """

    @abc.abstractmethod
    async def disconnect_client(self, session_token: str) -> None:
        """Bersihkan seluruh state untuk client yang terputus."""

    @abc.abstractmethod
    async def get_client_by_writer(self, writer: Any) -> Optional[Any]:
        """Cari objek client berdasarkan ``writer`` koneksinya (atau ``None``)."""

    @abc.abstractmethod
    async def broadcast_to_class(
        self, class_code: str, message: Dict[str, Any]
    ) -> None:
        """Kirim ``message`` ke seluruh writer peserta sebuah class."""


# ---------------------------------------------------------------------------
# Implementasi fake (reference / untuk testing & bootstrap)
# ---------------------------------------------------------------------------

class _FakeClient:
    """Record state minimal per client di dalam FakeSessionManager."""

    __slots__ = ("username", "role", "token", "writer", "class_code")

    def __init__(self, username: str, role: str, token: str, writer: Any):
        self.username = username
        self.role = role
        self.token = token
        self.writer = writer
        self.class_code: Optional[str] = None


class FakeSessionManager(SessionManagerInterface):
    """Session manager in-memory minimal untuk testing & bootstrap.

    BUKAN implementasi produksi. Tidak ada persistensi, scoring, reconnect,
    atau heartbeat — itu tanggung jawab ``session_manager.py`` anggota lain.
    Fungsinya hanya cukup untuk membuktikan alur protokol end-to-end.

    Aturan demo:
        * Auth diterima untuk semua username dengan password apa pun yang
          tidak kosong (atau cek terhadap ``users`` bila diberikan).
        * Class dibuat otomatis saat host pertama kali "join" (untuk demo).
          Bila ``known_classes`` diberikan, hanya class tsb yang valid.
        * Host = client pertama yang join class tsb; sisanya participant.
          Atau role ditentukan saat authenticate bila ``users`` memberi role.
    """

    def __init__(
        self,
        users: Optional[Dict[str, str]] = None,
        known_classes: Optional[List[str]] = None,
        auto_create_class: bool = True,
    ):
        #: username -> password (None = terima semua password non-kosong)
        self._users = users
        #: roster role per username (opsional)
        self._roles: Dict[str, str] = {}
        #: token -> _FakeClient
        self._clients: Dict[str, _FakeClient] = {}
        #: username -> token (deteksi duplicate login)
        self._by_username: Dict[str, str] = {}
        #: token -> (addr, timestamp) heartbeat terakhir
        self._last_heartbeat: Dict[str, Any] = {}
        #: class_code -> {host, slide_index, members:set[token]}
        self._classes: Dict[str, Dict[str, Any]] = {
            code: {"host": None, "slide_index": 0, "members": set()}
            for code in (known_classes or [])
        }
        self._auto_create_class = auto_create_class

    # -- AUTH ---------------------------------------------------------------

    async def authenticate(self, username, password, writer) -> "AuthResult":
        if not username or not password:
            return {"success": False, "reason": "Invalid username or password"}
        if self._users is not None and self._users.get(username) != password:
            return {"success": False, "reason": "Invalid username or password"}

        # Deteksi duplicate login sederhana.
        if username in self._by_username:
            return {"success": False, "reason": "Duplicate login"}

        token = "tok_" + secrets.token_hex(8)
        role = self._roles.get(username, "participant")
        client = _FakeClient(username, role, token, writer)
        self._clients[token] = client
        self._by_username[username] = token
        return {
            "success": True,
            "username": username,
            "role": role,
            "session_token": token,
        }

    # -- CLASS --------------------------------------------------------------

    async def join_class(self, session_token, class_code) -> "JoinResult":
        client = self._clients.get(session_token)
        if client is None:
            return {
                "success": False,
                "code": ErrorCode.UNAUTHORIZED,
                "message": "Unauthorized",
            }

        cls = self._classes.get(class_code)
        if cls is None:
            if not self._auto_create_class:
                return {
                    "success": False,
                    "code": ErrorCode.CLASS_NOT_FOUND,
                    "message": "Class not found",
                }
            cls = {"host": None, "slide_index": 0, "members": set()}
            self._classes[class_code] = cls

        # Host = member pertama (untuk demo); selebihnya participant.
        if cls["host"] is None:
            cls["host"] = session_token
            client.role = "host"
        cls["members"].add(session_token)
        client.class_code = class_code

        return {
            "success": True,
            "class_code": class_code,
            "slide_index": cls["slide_index"],
            "participants": [
                self._clients[t].username
                for t in cls["members"]
                if t in self._clients
            ],
        }

    async def leave_class(self, session_token) -> Dict[str, Any]:
        client = self._clients.get(session_token)
        if client and client.class_code:
            cls = self._classes.get(client.class_code)
            if cls:
                cls["members"].discard(session_token)
                if cls["host"] == session_token:
                    cls["host"] = None
            client.class_code = None
        return {"success": True}

    async def handle_slide_command(self, session_token, direction) -> "SlideResult":
        client = self._clients.get(session_token)
        if client is None:
            return {
                "success": False,
                "code": ErrorCode.UNAUTHORIZED,
                "message": "Unauthorized",
            }
        if not client.class_code:
            return {
                "success": False,
                "code": ErrorCode.NOT_IN_CLASS,
                "message": "You are not in a class",
            }

        cls = self._classes[client.class_code]
        if cls["host"] != session_token:
            return {
                "success": False,
                "code": ErrorCode.PERMISSION_DENIED,
                "message": "Permission denied: host only",
            }

        cls["slide_index"] = max(
            0, cls["slide_index"] + (1 if direction == "next" else -1)
        )
        return {
            "success": True,
            "class_code": client.class_code,
            "slide_index": cls["slide_index"],
        }

    # -- Heartbeat (UDP) ----------------------------------------------------

    async def record_heartbeat(self, username, addr) -> None:
        """Catat heartbeat terakhir dari client (dipanggil UDPProtocol).

        Versi fake hanya menyimpan timestamp di memori. Logika timeout/kick
        sebenarnya menjadi tanggung jawab bagian session/heartbeat.
        """
        token = self._by_username.get(username)
        if token and token in self._clients:
            self._last_heartbeat[token] = (addr, _now())

    # -- Lifecycle / broadcast ---------------------------------------------

    async def disconnect_client(self, session_token) -> None:
        client = self._clients.pop(session_token, None)
        if client is None:
            return
        self._by_username.pop(client.username, None)
        if client.class_code:
            cls = self._classes.get(client.class_code)
            if cls:
                cls["members"].discard(session_token)
                if cls["host"] == session_token:
                    cls["host"] = None

    async def get_client_by_writer(self, writer) -> Optional[_FakeClient]:
        for client in self._clients.values():
            if client.writer is writer:
                return client
        return None

    async def broadcast_to_class(self, class_code, message) -> None:
        cls = self._classes.get(class_code)
        if not cls:
            return
        for token in list(cls["members"]):
            client = self._clients.get(token)
            if client is None:
                continue
            try:
                await send_message(client.writer, message)
            except Exception:  # noqa: BLE001 — broadcast jangan gagal total
                log.debug("Broadcast to %s failed", client.username)
