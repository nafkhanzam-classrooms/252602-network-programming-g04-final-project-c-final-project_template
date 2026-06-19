"""ClassSync SessionManager asli (menggantikan FakeSessionManager).

Implementasi in-memory penuh dari kontrak :class:`SessionManagerInterface`
(lihat :mod:`server.session_interface`). Memegang seluruh state runtime:

    * users          : kredensial + role (in-memory).
    * clients         : sesi aktif (token -> record), termasuk writer TCP.
    * classes         : kelas + host + slide_index + anggota.
    * token_cache     : token sesi yang baru saja putus, untuk reconnect.
    * last_seen       : timestamp heartbeat terakhir per token (UDP).
    * scores          : skor/streak/last_delta per kelas (untuk quiz_engine).

Method yang dipanggil ``tcp_handler.py`` & ``udp_handler.py`` mempertahankan
bentuk return persis seperti yang di-handle handler — tidak ada return value
"liar" yang tak tertangani:

    authenticate()        -> success | {"status":"duplicate"} | {"status":"wrong_password"}
    join_class()          -> {"success":True, class_code, slide_index, participants}
                             | {"success":False, code, message}
    handle_slide_command()-> {"success":True, class_code, slide_index}
                             | {"success":False, code, message}
    leave_class()         -> {"success":True}
    disconnect_client()   -> None
    broadcast_to_class()  -> None (async, memakai protocol.send_message)
    get_client_by_writer()-> record | None

Catatan konkurensi: ClassSync berjalan di satu event loop ``asyncio``
(single-threaded), sehingga mutasi dict di sini tidak butuh ``asyncio.Lock``
maupun ``threading.Lock`` — tidak ada preemption di tengah operasi sinkron.
"""

from __future__ import annotations

import hashlib
import random
import secrets
import string
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from server.logger import get_logger
from server.protocol import ErrorCode, send_message
from server.session_interface import SessionManagerInterface

log = get_logger()


# ---------------------------------------------------------------------------
# Konstanta default
# ---------------------------------------------------------------------------

#: Berapa lama (detik) token sesi yang putus disimpan agar bisa reconnect.
DEFAULT_RECONNECT_TTL: float = 60.0

#: Ambang default (detik) sebuah client dianggap inaktif bila tak ada heartbeat.
DEFAULT_HEARTBEAT_TIMEOUT: float = 15.0

ROLE_HOST = "host"
ROLE_PARTICIPANT = "participant"


def _now() -> float:
    """Monotonic clock untuk perbandingan durasi (heartbeat/reconnect)."""
    return time.monotonic()


# ---------------------------------------------------------------------------
# Record state
# ---------------------------------------------------------------------------

@dataclass
class ClientRecord:
    """Sesi aktif satu client TCP."""

    username: str
    role: str
    token: str
    writer: Any
    class_code: Optional[str] = None
    addr: Optional[Tuple[str, int]] = None


@dataclass
class ScoreEntry:
    """Skor kumulatif satu peserta dalam satu kelas (untuk quiz_engine)."""

    score: int = 0
    streak: int = 0
    last_delta: int = 0

    def as_dict(self) -> Dict[str, int]:
        return {"score": self.score, "streak": self.streak, "last_delta": self.last_delta}


@dataclass
class _ClassState:
    """State satu kelas."""

    class_code: str
    host: Optional[str] = None            # session_token host
    slide_index: int = 0
    members: set = field(default_factory=set)  # set[session_token]
    created_by: Optional[str] = None      # username pembuat


# ---------------------------------------------------------------------------
# SessionManager
# ---------------------------------------------------------------------------

class SessionManager(SessionManagerInterface):
    """Session manager produksi in-memory untuk ClassSync."""

    def __init__(
        self,
        users: Optional[Dict[str, Any]] = None,
        reconnect_ttl: float = DEFAULT_RECONNECT_TTL,
        heartbeat_timeout: float = DEFAULT_HEARTBEAT_TIMEOUT,
    ):
        """Inisialisasi state kosong.

        Args:
            users: mapping awal ``username -> password`` atau
                ``username -> {"password":..., "role":...}``. Boleh ``None``.
            reconnect_ttl: umur token cache (detik) untuk reconnect.
            heartbeat_timeout: ambang inaktivitas default (detik).
        """
        #: username -> {"password_hash", "salt", "role"}
        self._users: Dict[str, Dict[str, str]] = {}
        #: session_token -> ClientRecord
        self._clients: Dict[str, ClientRecord] = {}
        #: username -> session_token (deteksi duplicate login)
        self._by_username: Dict[str, str] = {}
        #: session_token -> {"username","role","class_code","ts"} untuk reconnect
        self._token_cache: Dict[str, Dict[str, Any]] = {}
        #: session_token -> timestamp heartbeat terakhir
        self._last_seen: Dict[str, float] = {}
        #: class_code -> _ClassState
        self._classes: Dict[str, _ClassState] = {}
        #: class_code -> {username -> ScoreEntry}
        self._scores: Dict[str, Dict[str, ScoreEntry]] = {}

        self._reconnect_ttl = reconnect_ttl
        self._heartbeat_timeout = heartbeat_timeout

        for uname, spec in (users or {}).items():
            if isinstance(spec, dict):
                self.add_user(uname, spec.get("password", ""), spec.get("role", ROLE_PARTICIPANT))
            else:
                self.add_user(uname, str(spec))

    # -- User registry (bukan bagian wire-protocol) -------------------------

    def add_user(self, username: str, password: str, role: str = ROLE_PARTICIPANT) -> None:
        """Daftarkan/timpa kredensial user di registry in-memory."""
        salt = secrets.token_hex(8)
        self._users[username] = {
            "password_hash": self._hash_password(password, salt),
            "salt": salt,
            "role": role,
        }

    @staticmethod
    def _hash_password(password: str, salt: str) -> str:
        """Hash password + salt dengan SHA-256 (hex digest)."""
        return hashlib.sha256((salt + password).encode("utf-8")).hexdigest()

    def _check_password(self, username: str, password: str) -> bool:
        """True bila password cocok untuk ``username`` yang terdaftar."""
        rec = self._users.get(username)
        if rec is None:
            return False
        return secrets.compare_digest(
            rec["password_hash"], self._hash_password(password, rec["salt"])
        )

    # -- Token helpers ------------------------------------------------------

    def generate_session_token(self) -> str:
        """Hasilkan session token unik (UUID4 + entropi tambahan)."""
        return f"tok_{uuid.uuid4().hex}{secrets.token_hex(4)}"

    def generate_class_code(self) -> str:
        """Hasilkan kode kelas pendek (6 char A-Z0-9) yang belum dipakai."""
        alphabet = string.ascii_uppercase + string.digits
        while True:
            code = "".join(random.choices(alphabet, k=6))
            if code not in self._classes:
                return code

    def validate_token(self, session_token: str) -> bool:
        """True bila ``session_token`` milik sesi aktif saat ini."""
        return session_token in self._clients

    def _purge_expired_cache(self) -> None:
        """Buang entri token_cache yang melewati reconnect TTL."""
        cutoff = _now() - self._reconnect_ttl
        for token in [t for t, info in self._token_cache.items() if info["ts"] < cutoff]:
            self._token_cache.pop(token, None)

    def _find_cached_token(self, username: str) -> Optional[str]:
        """Cari token reconnect yang masih valid untuk ``username``."""
        self._purge_expired_cache()
        for token, info in self._token_cache.items():
            if info["username"] == username:
                return token
        return None

    # -- AUTH ---------------------------------------------------------------

    async def authenticate(self, username, password, writer) -> Dict[str, Any]:
        """Autentikasi client + deteksi duplicate login & reconnect.

        Returns sesuai kontrak handle_auth: sukses, ``status="duplicate"``,
        atau gagal kredensial (``status="wrong_password"``).
        """
        if not username or not password:
            return {"success": False, "status": "wrong_password",
                    "reason": "Invalid username or password"}

        if not self._check_password(username, password):
            return {"success": False, "status": "wrong_password",
                    "reason": "Invalid username or password"}

        # Username sedang aktif di sesi lain -> duplicate.
        if username in self._by_username:
            return {"success": False, "status": "duplicate",
                    "reason": "Username already logged in"}

        role = self._users[username]["role"]

        # Reconnect: pakai kembali token lama bila masih dalam TTL & kembalikan
        # ke kelas sebelumnya bila kelas itu masih ada.
        cached_token = self._find_cached_token(username)
        if cached_token is not None:
            cached = self._token_cache.pop(cached_token)
            token = cached_token
            role = cached.get("role", role)
            record = ClientRecord(username=username, role=role, token=token, writer=writer)
            self._clients[token] = record
            self._by_username[username] = token
            self._last_seen[token] = _now()
            prev_class = cached.get("class_code")
            if prev_class and prev_class in self._classes:
                self._classes[prev_class].members.add(token)
                record.class_code = prev_class
            log.info("AUTH reconnect username=%s token=%s", username, token)
            return {"success": True, "session_token": token,
                    "username": username, "role": role}

        # Sesi baru.
        token = self.generate_session_token()
        self._clients[token] = ClientRecord(username=username, role=role,
                                            token=token, writer=writer)
        self._by_username[username] = token
        self._last_seen[token] = _now()
        log.info("AUTH success username=%s token=%s role=%s", username, token, role)
        return {"success": True, "session_token": token,
                "username": username, "role": role}

    def get_role(self, session_token: str) -> Optional[str]:
        """Kembalikan role sesi (``host``/``participant``) atau ``None``."""
        client = self._clients.get(session_token)
        return client.role if client else None

    # -- CLASS --------------------------------------------------------------

    def create_class(
        self,
        session_token: str,
        class_code: Optional[str] = None,
        title: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Buat kelas baru; pemanggil menjadi host & otomatis bergabung.

        Returns:
            ``{"success":True, class_code, slide_index, participants}`` atau
            ``{"success":False, code, message}``.
        """
        client = self._clients.get(session_token)
        if client is None:
            return {"success": False, "code": ErrorCode.UNAUTHORIZED,
                    "message": "Unauthorized"}

        code = class_code or self.generate_class_code()
        if code in self._classes:
            return {"success": False, "code": ErrorCode.PERMISSION_DENIED,
                    "message": "Class code already exists"}

        cls = _ClassState(class_code=code, host=session_token,
                          created_by=client.username)
        cls.members.add(session_token)
        self._classes[code] = cls
        self._scores.setdefault(code, {})
        client.role = ROLE_HOST
        client.class_code = code
        log.info("CREATE_CLASS code=%s host=%s", code, client.username)
        return {"success": True, "class_code": code, "slide_index": 0,
                "participants": self._participant_names(cls)}

    async def join_class(self, session_token, class_code) -> Dict[str, Any]:
        """Masukkan client ber-AUTH ke sebuah kelas yang sudah ada."""
        client = self._clients.get(session_token)
        if client is None:
            return {"success": False, "code": ErrorCode.UNAUTHORIZED,
                    "message": "Unauthorized"}

        cls = self._classes.get(class_code)
        if cls is None:
            return {"success": False, "code": ErrorCode.CLASS_NOT_FOUND,
                    "message": "Class not found"}

        cls.members.add(session_token)
        client.class_code = class_code
        # Host = pembuat / member pertama bila belum ada.
        if cls.host is None:
            cls.host = session_token
            client.role = ROLE_HOST
        log.info("JOIN_CLASS username=%s class=%s", client.username, class_code)
        return {"success": True, "class_code": class_code,
                "slide_index": cls.slide_index,
                "participants": self._participant_names(cls)}

    async def leave_class(self, session_token) -> Dict[str, Any]:
        """Keluarkan client dari kelasnya saat ini."""
        client = self._clients.get(session_token)
        if client and client.class_code:
            cls = self._classes.get(client.class_code)
            if cls:
                cls.members.discard(session_token)
                if cls.host == session_token:
                    cls.host = None
            log.info("LEAVE_CLASS username=%s class=%s", client.username, client.class_code)
            client.class_code = None
        return {"success": True}

    async def handle_slide_command(self, session_token, direction) -> Dict[str, Any]:
        """Geser slide kelas (host-only). ``direction`` sudah divalidasi handler."""
        client = self._clients.get(session_token)
        if client is None:
            return {"success": False, "code": ErrorCode.UNAUTHORIZED,
                    "message": "Unauthorized"}
        if not client.class_code:
            return {"success": False, "code": ErrorCode.NOT_IN_CLASS,
                    "message": "You are not in a class"}

        cls = self._classes.get(client.class_code)
        if cls is None:
            return {"success": False, "code": ErrorCode.NOT_IN_CLASS,
                    "message": "You are not in a class"}
        if cls.host != session_token:
            return {"success": False, "code": ErrorCode.PERMISSION_DENIED,
                    "message": "Permission denied: host only"}

        cls.slide_index = max(0, cls.slide_index + (1 if direction == "next" else -1))
        return {"success": True, "class_code": client.class_code,
                "slide_index": cls.slide_index}

    def _participant_names(self, cls: _ClassState) -> List[str]:
        """Daftar username anggota kelas yang sesinya masih aktif (host termasuk)."""
        return [self._clients[t].username for t in cls.members if t in self._clients]

    def _quiz_participant_tokens(self, cls: _ClassState) -> List[str]:
        """Token anggota kelas yang aktif & **bukan** host (peserta kuis)."""
        return [
            t for t in cls.members
            if t in self._clients and t != cls.host
        ]

    def get_participants_writers(self, class_code: str) -> List[Any]:
        """Daftar ``writer`` semua anggota aktif sebuah kelas (host termasuk).

        Dipakai untuk *broadcast* — host tetap perlu menerima QUIZ_START,
        ANSWER_PROGRESS, LEADERBOARD, dll. Untuk menghitung/menilai peserta
        kuis, gunakan :meth:`get_quiz_participants` / :meth:`count_active_participants`.
        """
        cls = self._classes.get(class_code)
        if not cls:
            return []
        return [self._clients[t].writer for t in cls.members if t in self._clients]

    # -- Public introspection API (dipakai QuizEngine / tcp_handler) ---------

    def class_exists(self, class_code: str) -> bool:
        """True bila ``class_code`` terdaftar di state kelas."""
        return class_code in self._classes

    def is_host(self, username: str, class_code: str) -> bool:
        """True bila ``username`` adalah host dari ``class_code``."""
        cls = self._classes.get(class_code)
        if cls is None:
            return False
        token = self._by_username.get(username)
        return token is not None and cls.host == token

    def get_participants(self, class_code: str) -> List[str]:
        """Daftar (copy) username anggota aktif sebuah kelas, host termasuk."""
        cls = self._classes.get(class_code)
        if not cls:
            return []
        return self._participant_names(cls)

    def get_quiz_participants(self, class_code: str) -> List[str]:
        """Daftar username peserta kuis sebuah kelas — **tanpa host**.

        Host bukan peserta kuis: ia tidak diminta menjawab dan tidak masuk
        leaderboard. Dipakai QuizEngine untuk scoring & ranking.
        """
        cls = self._classes.get(class_code)
        if not cls:
            return []
        return [self._clients[t].username for t in self._quiz_participant_tokens(cls)]

    def count_active_participants(self, class_code: str) -> int:
        """Jumlah peserta kuis aktif sebuah kelas — **tanpa host**.

        Dipakai sebagai ``total`` di ANSWER_PROGRESS agar progres jawaban
        dihitung terhadap peserta saja (mis. 2/4), bukan termasuk host (2/5).
        """
        cls = self._classes.get(class_code)
        if not cls:
            return 0
        return len(self._quiz_participant_tokens(cls))

    def get_user_writer(self, username: str) -> Optional[Any]:
        """Writer koneksi aktif milik ``username``, atau ``None``."""
        token = self._by_username.get(username)
        client = self._clients.get(token) if token else None
        return client.writer if client else None

    def get_class_code_for_user(self, username: str) -> Optional[str]:
        """Kode kelas tempat ``username`` berada saat ini, atau ``None``."""
        token = self._by_username.get(username)
        client = self._clients.get(token) if token else None
        return client.class_code if client else None

    def get_username_by_writer(self, writer: Any) -> Optional[str]:
        """Username pemilik ``writer`` koneksi aktif, atau ``None``."""
        for client in self._clients.values():
            if client.writer is writer:
                return client.username
        return None

    # -- Heartbeat / presence (UDP) -----------------------------------------

    async def record_heartbeat(self, username, addr) -> None:
        """Dipanggil ``UDPProtocol`` tiap HEARTBEAT — delegasi ke update_last_seen."""
        self.update_last_seen(username, addr)

    def update_last_seen(self, username: str, addr: Optional[Tuple[str, int]] = None) -> None:
        """Catat waktu aktivitas terakhir client (per token) dari heartbeat."""
        token = self._by_username.get(username)
        if token and token in self._clients:
            self._last_seen[token] = _now()
            if addr is not None:
                self._clients[token].addr = addr

    def get_inactive_users(
        self, timeout: Optional[float] = None
    ) -> List[Dict[str, Any]]:
        """Daftar sesi yang melewati ambang inaktivitas heartbeat.

        Returns list ``{"username", "session_token"}`` untuk di-kick oleh
        modul session/heartbeat.
        """
        limit = self._heartbeat_timeout if timeout is None else timeout
        cutoff = _now() - limit
        stale: List[Dict[str, Any]] = []
        for token, client in self._clients.items():
            if self._last_seen.get(token, 0.0) < cutoff:
                stale.append({"username": client.username, "session_token": token})
        return stale

    # -- Lifecycle / invalidation -------------------------------------------

    async def disconnect_client(self, session_token) -> None:
        """Lepas sesi (disconnect bersih): simpan ke cache untuk reconnect."""
        self._teardown(session_token, cache_for_reconnect=True)

    def invalidate_session(self, session_token: str) -> Optional[str]:
        """Paksa akhiri sesi (mis. KICK) tanpa menyimpan untuk reconnect.

        Returns username yang di-invalidasi, atau ``None`` bila token tak dikenal.
        """
        client = self._clients.get(session_token)
        username = client.username if client else None
        self._teardown(session_token, cache_for_reconnect=False)
        self._token_cache.pop(session_token, None)
        return username

    def _teardown(self, session_token: str, cache_for_reconnect: bool) -> None:
        """Hapus sesi dari seluruh index; opsional cache untuk reconnect."""
        client = self._clients.pop(session_token, None)
        self._last_seen.pop(session_token, None)
        if client is None:
            return
        if self._by_username.get(client.username) == session_token:
            self._by_username.pop(client.username, None)
        if client.class_code:
            cls = self._classes.get(client.class_code)
            if cls:
                cls.members.discard(session_token)
                if cls.host == session_token:
                    cls.host = None
        if cache_for_reconnect:
            self._token_cache[session_token] = {
                "username": client.username,
                "role": client.role,
                "class_code": client.class_code,
                "ts": _now(),
            }

    async def get_client_by_writer(self, writer) -> Optional[ClientRecord]:
        """Cari ``ClientRecord`` berdasarkan writer koneksinya (atau ``None``)."""
        for client in self._clients.values():
            if client.writer is writer:
                return client
        return None

    async def broadcast_to_class(self, class_code, message) -> None:
        """Kirim ``message`` (dict) ke seluruh peserta aktif sebuah kelas."""
        cls = self._classes.get(class_code)
        if not cls:
            return
        for token in list(cls.members):
            client = self._clients.get(token)
            if client is None:
                continue
            try:
                await send_message(client.writer, message)
            except Exception:  # noqa: BLE001 — satu writer gagal jangan hentikan broadcast
                log.debug("Broadcast to %s failed", client.username)

    # -- Scores (quiz_engine) ----------------------------------------------

    def update_scores(self, class_code: str, score_delta_dict: Dict[str, int]) -> None:
        """Terapkan delta skor per username; update streak & last_delta.

        Args:
            class_code: kelas tempat skor disimpan.
            score_delta_dict: mapping ``username -> delta`` (boleh negatif/0).
        """
        board = self._scores.setdefault(class_code, {})
        for username, delta in score_delta_dict.items():
            entry = board.setdefault(username, ScoreEntry())
            entry.score += delta
            entry.last_delta = delta
            entry.streak = entry.streak + 1 if delta > 0 else 0

    def get_scores(self, class_code: str) -> Dict[str, Dict[str, int]]:
        """Snapshot skor kelas: ``{username -> {score, streak, last_delta}}``."""
        board = self._scores.get(class_code, {})
        return {username: entry.as_dict() for username, entry in board.items()}

    def get_leaderboard(self, class_code: str) -> List[Dict[str, Any]]:
        """Skor kelas terurut menurun: list ``{username, score, streak, last_delta}``."""
        board = self._scores.get(class_code, {})
        ranked = sorted(board.items(), key=lambda kv: kv[1].score, reverse=True)
        return [{"username": u, **e.as_dict()} for u, e in ranked]
