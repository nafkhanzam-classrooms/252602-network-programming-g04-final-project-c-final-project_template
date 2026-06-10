"""ClassSync TCP client — pure I/O + helper penyusun message.

``TCPClient`` hanya mengurus koneksi TCP, framing (lewat ``client.protocol``),
dan menyediakan helper convenience untuk menyusun & mengirim message. **Tidak
ada logika UI di sini** — pemroses message masuk (AUTH_OK, QUIZ_START, dst.)
adalah tanggung jawab lapisan UI yang memanggil :meth:`receive`.
"""

from __future__ import annotations

import asyncio
from typing import Any, Dict, List, Optional

try:  # mendukung `python -m client.tcp_client` maupun run dari dalam folder client/
    from client.protocol import MessageType, read_message, send_message
except ImportError:  # pragma: no cover
    from protocol import MessageType, read_message, send_message


class TCPClient:
    """Client koneksi TCP ke server ClassSync (port 8888 secara default)."""

    def __init__(self, host: str = "127.0.0.1", port: int = 8888):
        """Simpan alamat server; koneksi dibuka saat :meth:`connect`."""
        self.host = host
        self.port = port
        self.reader: Optional[asyncio.StreamReader] = None
        self.writer: Optional[asyncio.StreamWriter] = None

    # -- Lifecycle ----------------------------------------------------------

    async def connect(self) -> None:
        """Buka koneksi TCP dan simpan reader/writer."""
        self.reader, self.writer = await asyncio.open_connection(self.host, self.port)

    async def disconnect(self) -> None:
        """Tutup writer dengan aman (idemponten; abaikan error koneksi)."""
        if self.writer is None:
            return
        try:
            if not self.writer.is_closing():
                self.writer.close()
                await self.writer.wait_closed()
        except (ConnectionResetError, BrokenPipeError, ConnectionAbortedError, OSError):
            pass
        finally:
            self.reader = None
            self.writer = None

    # -- I/O dasar ----------------------------------------------------------

    async def send(self, msg: Dict[str, Any]) -> None:
        """Encode + kirim satu message dict (framed) lalu flush buffer."""
        if self.writer is None:
            raise RuntimeError("TCPClient.send() dipanggil sebelum connect()")
        # send_message sudah melakukan write + await drain.
        await send_message(self.writer, msg)

    async def receive(self) -> Optional[Dict[str, Any]]:
        """Baca satu message dari server. Return ``None`` bila koneksi putus.

        Menangani semua kondisi disconnect umum (EOF, koneksi reset, OS error)
        dengan mengembalikan ``None`` alih-alih melempar, agar loop penerima UI
        bisa berhenti dengan rapi.
        """
        if self.reader is None:
            return None
        try:
            return await read_message(self.reader)
        except (
            asyncio.IncompleteReadError,
            EOFError,
            ConnectionResetError,
            BrokenPipeError,
            ConnectionAbortedError,
            OSError,
        ):
            return None

    # -- Helper convenience (penyusun message) ------------------------------

    async def auth(
        self,
        username: str,
        password: str,
        session_token: Optional[str] = None,
    ) -> None:
        """Kirim ``AUTH``. ``session_token`` opsional (diabaikan server, untuk reconnect)."""
        msg: Dict[str, Any] = {
            "type": MessageType.AUTH,
            "username": username,
            "password": password,
        }
        if session_token:
            msg["session_token"] = session_token
        await self.send(msg)

    async def create_class(self, class_name: Optional[str] = None) -> None:
        """Kirim ``CREATE_CLASS``.

        Server membaca field ``class_code`` (lihat ``handle_create_class``);
        ``class_name`` dipakai sebagai kode kelas yang diminta. Bila ``None``,
        server membuat kode acak.
        """
        msg: Dict[str, Any] = {"type": MessageType.CREATE_CLASS}
        if class_name is not None:
            msg["class_code"] = class_name
        await self.send(msg)

    async def join_class(self, class_code: str) -> None:
        """Kirim ``JOIN_CLASS`` untuk bergabung ke kelas ``class_code``."""
        await self.send({"type": MessageType.JOIN_CLASS, "class_code": class_code})

    async def leave_class(self) -> None:
        """Kirim ``LEAVE_CLASS`` untuk keluar dari kelas saat ini."""
        await self.send({"type": MessageType.LEAVE_CLASS})

    async def slide_cmd(self, direction: str) -> None:
        """Kirim ``SLIDE_CMD`` (host-only). ``direction`` = ``"next"`` / ``"prev"``."""
        await self.send({"type": MessageType.SLIDE_CMD, "direction": direction})

    async def launch_quiz(
        self,
        question: str,
        choices: List[str],
        duration_sec: int,
        correct_answer: str,
    ) -> None:
        """Kirim ``QUIZ_LAUNCH`` (host-only)."""
        await self.send(
            {
                "type": MessageType.QUIZ_LAUNCH,
                "question": question,
                "choices": choices,
                "duration_sec": duration_sec,
                "correct_answer": correct_answer,
            }
        )

    async def submit_answer(self, question_id: str, answer: str) -> None:
        """Kirim ``SUBMIT_ANSWER`` untuk kuis aktif."""
        await self.send(
            {
                "type": MessageType.SUBMIT_ANSWER,
                "question_id": question_id,
                "answer": answer,
            }
        )

    async def request_leaderboard(self) -> None:
        """Minta leaderboard: kirim type ``LEADERBOARD`` (bukan GET_LEADERBOARD).

        Tidak ada type GET_LEADERBOARD di protokol; server menanggapi message
        ber-type LEADERBOARD dengan mem-broadcast leaderboard ke seluruh peserta.
        """
        await self.send({"type": MessageType.LEADERBOARD})
