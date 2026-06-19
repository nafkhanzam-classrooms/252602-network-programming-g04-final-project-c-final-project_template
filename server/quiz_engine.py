"""ClassSync Quiz Engine (quiz lifecycle + scoring).

QuizEngine mengelola siklus hidup satu kuis per kelas:

    launch_quiz()  -> QUIZ_START + jadwalkan auto-close
    submit_answer()-> simpan jawaban + ANSWER_PROGRESS
    _close_quiz()  -> QUIZ_END + update skor + LEADERBOARD

Engine ini **tidak** memegang state session/kelas sendiri — semua itu milik
:class:`server.session_manager.SessionManager`. Engine hanya memegang state
kuis yang sedang berjalan (``active_quizzes``) dan task auto-close
(``close_tasks``).

Validasi host, keberadaan kelas, dan daftar peserta seluruhnya memakai API
publik SessionManager (``class_exists``, ``is_host``, ``get_quiz_participants``,
``count_active_participants``, ``get_participants_writers``) — QuizEngine tidak
lagi menyentuh atribut privat SessionManager.

Catatan host vs peserta: host **bukan** peserta kuis. ANSWER_PROGRESS, scoring,
dan leaderboard hanya memperhitungkan peserta (host dikecualikan), sedangkan
*broadcast* tetap menjangkau host lewat ``get_participants_writers`` /
``broadcast_to_class`` agar host tetap melihat jalannya kuis.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from typing import Any, Dict, List, Optional, Tuple

from server.logger import get_logger
from server.protocol import ErrorCode, MessageType, send_message

log = get_logger()

#: Skor dasar untuk jawaban benar.
BASE_SCORE = 100
#: Bobot maksimum speed bonus (di-skala terhadap sisa waktu).
SPEED_BONUS_MAX = 50


class QuizEngine:
    """Mesin kuis interaktif: satu kuis aktif per ``class_code``."""

    def __init__(self, session_manager: Any):
        """Simpan referensi SessionManager & inisialisasi state kuis kosong."""
        self.session_manager = session_manager
        #: class_code -> quiz_state dict
        self.active_quizzes: Dict[str, Dict[str, Any]] = {}
        #: class_code -> asyncio.Task auto-close
        self.close_tasks: Dict[str, asyncio.Task] = {}

    # ----------------------------------------------------------------------
    # Public API
    # ----------------------------------------------------------------------

    async def launch_quiz(
        self,
        host_username: str,
        class_code: str,
        question: str,
        choices: List[str],
        duration_sec: int,
        correct_answer: str,
    ) -> Dict[str, Any]:
        """Mulai kuis baru di sebuah kelas (host-only) lalu broadcast QUIZ_START.

        Returns ``{"ok": True, "question_id": ...}`` bila sukses, atau
        ``{"ok": False, "code": ErrorCode..., "message": ...}`` bila gagal.
        """
        # -- Validasi ringan ---------------------------------------------
        if not self.session_manager.class_exists(class_code):
            return {"ok": False, "code": ErrorCode.CLASS_NOT_FOUND,
                    "message": "Class not found"}
        if not self.session_manager.is_host(host_username, class_code):
            return {"ok": False, "code": ErrorCode.PERMISSION_DENIED,
                    "message": "Permission denied: host only"}
        if not question or not str(question).strip():
            return {"ok": False, "code": ErrorCode.MALFORMED_PACKET,
                    "message": "Question must not be empty"}
        if not isinstance(choices, list) or len(choices) < 2:
            return {"ok": False, "code": ErrorCode.MALFORMED_PACKET,
                    "message": "choices must be a list with at least 2 options"}
        if correct_answer not in choices:
            return {"ok": False, "code": ErrorCode.MALFORMED_PACKET,
                    "message": "correct_answer must be one of the choices"}
        if not isinstance(duration_sec, int) or duration_sec <= 0:
            return {"ok": False, "code": ErrorCode.MALFORMED_PACKET,
                    "message": "duration_sec must be a positive integer"}

        # -- Bangun state kuis -------------------------------------------
        question_id = str(uuid.uuid4())
        quiz_state: Dict[str, Any] = {
            "question_id": question_id,
            "class_code": class_code,
            "question": question,
            "choices": list(choices),
            "correct_answer": correct_answer,
            "duration_sec": duration_sec,
            "start_time": time.time(),
            "answers": {},   # username -> {"answer", "timestamp"}
            "closed": False,
        }

        # Batalkan auto-close kuis lama untuk kelas ini bila masih berjalan.
        old_task = self.close_tasks.get(class_code)
        if old_task is not None and not old_task.done():
            old_task.cancel()

        self.active_quizzes[class_code] = quiz_state

        # -- Broadcast QUIZ_START ----------------------------------------
        await self._broadcast(class_code, {
            "type": MessageType.QUIZ_START,
            "question_id": question_id,
            "question": question,
            "choices": list(choices),
            "duration_sec": duration_sec,
            "server_timestamp": quiz_state["start_time"],
        })

        # -- Jadwalkan penutupan otomatis --------------------------------
        task = asyncio.create_task(self._close_quiz(class_code, duration_sec))
        self.close_tasks[class_code] = task
        log.info("QUIZ launched class=%s qid=%s by host=%s dur=%ss",
                 class_code, question_id, host_username, duration_sec)
        return {"ok": True, "question_id": question_id}

    async def submit_answer(
        self,
        username: str,
        class_code: str,
        question_id: str,
        answer: str,
    ) -> Dict[str, Any]:
        """Catat jawaban peserta & broadcast ANSWER_PROGRESS.

        Returns ``{"ok": True}`` atau ``{"ok": False, "code", "message"}``.
        """
        # Host bukan peserta kuis: tolak agar tidak masuk answer progress
        # maupun perhitungan skor/leaderboard.
        is_host = getattr(self.session_manager, "is_host", None)
        if callable(is_host) and is_host(username, class_code):
            return {"ok": False, "code": ErrorCode.PERMISSION_DENIED,
                    "message": "Host is not a quiz participant"}

        quiz = self.active_quizzes.get(class_code)
        if quiz is None:
            return {"ok": False, "code": ErrorCode.ANSWER_TOO_LATE,
                    "message": "No active quiz for this class"}
        if quiz["closed"]:
            return {"ok": False, "code": ErrorCode.ANSWER_TOO_LATE,
                    "message": "Quiz already closed"}
        if question_id != quiz["question_id"]:
            return {"ok": False, "code": ErrorCode.MALFORMED_PACKET,
                    "message": "question_id mismatch"}
        if username in quiz["answers"]:
            return {"ok": False, "code": ErrorCode.MALFORMED_PACKET,
                    "message": "Answer already submitted"}
        if answer not in quiz["choices"]:
            return {"ok": False, "code": ErrorCode.MALFORMED_PACKET,
                    "message": "Invalid answer (not in choices)"}

        # Simpan jawaban + timestamp server-side (otoritatif untuk speed bonus).
        quiz["answers"][username] = {"answer": answer, "timestamp": time.time()}

        answered_count = len(quiz["answers"])
        total = self._participant_count(class_code)
        await self._broadcast(class_code, {
            "type": MessageType.ANSWER_PROGRESS,
            "answered": answered_count,
            "total": total,
        })
        return {"ok": True}

    async def _close_quiz(self, class_code: str, duration_sec: int) -> None:
        """Tutup kuis setelah ``duration_sec`` detik: skor, QUIZ_END, leaderboard."""
        try:
            await asyncio.sleep(duration_sec)
        except asyncio.CancelledError:
            # Di-cancel oleh launch_quiz baru / cancel_quiz — biarkan berhenti.
            raise

        quiz = self.active_quizzes.get(class_code)
        if quiz is None:
            return
        quiz["closed"] = True

        score_delta_dict, answer_stats = self._calculate_scores(class_code)

        # Persist skor ke SessionManager (streak ditangani di sana).
        try:
            self.session_manager.update_scores(class_code, score_delta_dict)
        except Exception:  # noqa: BLE001 — jangan biarkan close gagal total
            log.exception("update_scores failed for class=%s", class_code)

        await self._broadcast(class_code, {
            "type": MessageType.QUIZ_END,
            "correct_answer": quiz["correct_answer"],
            "answer_stats": answer_stats,
        })

        await self.broadcast_leaderboard(class_code)

        # Bersihkan entri task auto-close bila ini memang task yang sedang
        # berjalan (hindari menghapus task baru dari launch_quiz berikutnya).
        if self.close_tasks.get(class_code) is asyncio.current_task():
            self.close_tasks.pop(class_code, None)
        log.info("QUIZ closed class=%s qid=%s", class_code, quiz["question_id"])

    def _calculate_scores(
        self, class_code: str
    ) -> Tuple[Dict[str, int], Dict[str, Dict[str, Any]]]:
        """Hitung delta skor & statistik jawaban untuk kuis sebuah kelas.

        Aturan: benar = 100 + speed_bonus (``int(50*(1-elapsed/duration))``,
        minimum 0); salah / tidak menjawab = 0. Streak TIDAK dihitung di sini
        (SessionManager.update_scores yang menangani). Semua peserta — termasuk
        yang tidak menjawab — tetap muncul di ``answer_stats`` dengan delta 0.

        Returns:
            ``(score_delta_dict, answer_stats)`` di mana
            ``answer_stats[username] = {"answer", "score_delta", "speed_bonus"}``.
        """
        quiz = self.active_quizzes.get(class_code, {})
        correct = quiz.get("correct_answer")
        start_time = quiz.get("start_time", 0.0)
        duration = quiz.get("duration_sec", 0) or 0
        answers: Dict[str, Dict[str, Any]] = quiz.get("answers", {})

        # Gabungan: peserta kuis (TANPA host) + siapa pun yang sempat menjawab.
        # Host tidak ikut di-skor / di-leaderboard.
        get_qp = getattr(self.session_manager, "get_quiz_participants", None)
        if callable(get_qp):
            participants = get_qp(class_code) or []
        else:
            participants = self.session_manager.get_participants(class_code) or []
        usernames = set(participants) | set(answers.keys())

        score_delta_dict: Dict[str, int] = {}
        answer_stats: Dict[str, Dict[str, Any]] = {}

        for username in usernames:
            entry = answers.get(username)
            given = entry["answer"] if entry else None
            speed_bonus = 0
            delta = 0
            if entry is not None and given == correct:
                if duration > 0:
                    elapsed = entry["timestamp"] - start_time
                    speed_bonus = max(0, int(SPEED_BONUS_MAX * (1 - elapsed / duration)))
                delta = BASE_SCORE + speed_bonus
            score_delta_dict[username] = delta
            answer_stats[username] = {
                "answer": given,
                "score_delta": delta,
                "speed_bonus": speed_bonus,
            }

        return score_delta_dict, answer_stats

    async def broadcast_leaderboard(self, class_code: str) -> None:
        """Susun ranking dari SessionManager & broadcast LEADERBOARD."""
        rankings: List[Dict[str, Any]] = []

        get_lb = getattr(self.session_manager, "get_leaderboard", None)
        if callable(get_lb):
            board = get_lb(class_code) or []
        else:
            # Fallback: ambil get_scores() lalu sort manual descending.
            scores = {}
            get_scores = getattr(self.session_manager, "get_scores", None)
            if callable(get_scores):
                scores = get_scores(class_code) or {}
            board = sorted(
                ({"username": u, **v} for u, v in scores.items()),
                key=lambda r: r.get("score", 0),
                reverse=True,
            )

        for rank, row in enumerate(board, start=1):
            rankings.append({
                "rank": rank,
                "username": row.get("username"),
                "score": row.get("score", 0),
                "streak": row.get("streak", 0),
                "last_delta": row.get("last_delta", 0),
            })

        await self._broadcast(class_code, {
            "type": MessageType.LEADERBOARD,
            "rankings": rankings,
        })

    def get_active_quiz(self, class_code: str) -> Optional[Dict[str, Any]]:
        """Kembalikan state kuis aktif sebuah kelas, atau ``None``."""
        return self.active_quizzes.get(class_code)

    def cancel_quiz(self, class_code: str, reason: str = "Class closed") -> bool:
        """Batalkan kuis sebuah kelas (mis. host disconnect / kelas dihapus).

        Mem-cancel task auto-close & menghapus state kuis. Return ``True`` bila
        ada kuis yang dibatalkan.
        """
        task = self.close_tasks.pop(class_code, None)
        if task is not None and not task.done():
            task.cancel()
        quiz = self.active_quizzes.pop(class_code, None)
        if quiz is not None:
            log.info("QUIZ cancelled class=%s qid=%s reason=%s",
                     class_code, quiz.get("question_id"), reason)
            return True
        return False

    # ----------------------------------------------------------------------
    # Helper internal (broadcast + introspeksi SessionManager defensif)
    # ----------------------------------------------------------------------

    async def _broadcast(self, class_code: str, message: Dict[str, Any]) -> None:
        """Broadcast ``message`` ke peserta kelas dengan penanganan writer mati.

        Prioritas: ``SessionManager.broadcast_to_class`` (sudah tahan writer
        gagal). Fallback: ``get_participants_writers`` + ``send_message``.
        """
        bc = getattr(self.session_manager, "broadcast_to_class", None)
        if callable(bc):
            try:
                await bc(class_code, message)
                return
            except Exception:  # noqa: BLE001 — turun ke fallback per-writer
                log.debug("broadcast_to_class failed class=%s; fallback", class_code)

        writers: List[Any] = []
        gpw = getattr(self.session_manager, "get_participants_writers", None)
        if callable(gpw):
            writers = gpw(class_code) or []
        for writer in writers:
            try:
                await send_message(writer, message)
            except Exception:  # noqa: BLE001 — client closed/closing jangan crash
                log.debug("send_message to a writer failed (class=%s)", class_code)

    def _participant_count(self, class_code: str) -> int:
        """Jumlah peserta kuis aktif kelas — **tanpa host** — untuk ANSWER_PROGRESS.

        Pakai ``count_active_participants`` (mengecualikan host). Bila session
        manager versi lama tak punya method itu, fallback ke writer count
        (mungkin termasuk host).
        """
        counter = getattr(self.session_manager, "count_active_participants", None)
        if callable(counter):
            return counter(class_code) or 0
        return len(self.session_manager.get_participants_writers(class_code) or [])
