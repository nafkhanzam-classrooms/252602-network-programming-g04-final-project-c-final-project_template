"""Manual test bagian Anggota 1 - Server Core & Protocol (Step 8).

Menjalankan Test 1–7 dari rencana (do.md) secara otomatis terhadap server yang
sebenarnya berjalan, lalu mencetak ringkasan PASS/FAIL.

Pemakaian::

    # Mode A - auto: skrip menjalankan & menghentikan server sendiri
    python -m tests.manual_test

    # Mode B - manual: pakai server yang sudah Anda jalankan di terminal lain
    python -m server.main            # terminal 1
    python -m tests.manual_test --no-spawn   # terminal 2

Cakupan test:
    Test 1  Server Startup           - banner TCP/UDP muncul, port listen
    Test 2  Protocol Encode/Decode   - encode_message <-> read_message (unit)
    Test 3  AUTH Valid               - balasan AUTH_OK
    Test 4  AUTH Missing Field       - ERROR 4005 (field 'password' hilang)
    Test 5  JOIN_CLASS sebelum AUTH  - ERROR 4001 (Unauthorized)
    Test 6  SLIDE_CMD oleh Participant - ERROR 4004 (host only)
    Test 7  Malformed Packet         - ERROR 4005
    Test 9  Quiz Answer Progress     - 4 participant join, 2 jawab -> 2/4 (host tak dihitung)
    Test 8  (bonus) UDP HEARTBEAT    - server tetap hidup & mencatat heartbeat
"""

from __future__ import annotations

import argparse
import asyncio
import io
import socket
import struct
import sys
import threading
import time
from typing import List, Optional, Tuple

from server.protocol import (
    ENCODING,
    ErrorCode,
    MessageType,
    decode_payload,
    encode_message,
)
from tests.client import ClassSyncClient, send_udp, send_udp_raw

HOST = "127.0.0.1"
TCP_PORT = 8888
UDP_PORT = 8889


# ---------------------------------------------------------------------------
# Util pelaporan
# ---------------------------------------------------------------------------

class Reporter:
    """Kumpulkan hasil test & cetak ringkasan."""

    def __init__(self) -> None:
        self.results: List[Tuple[str, bool, str]] = []

    def check(self, name: str, passed: bool, detail: str = "") -> None:
        self.results.append((name, passed, detail))
        tag = "[ PASS ]" if passed else "[ FAIL ]"
        line = f"{tag} {name}"
        if detail:
            line += f"\n         -> {detail}"
        print(line)

    def summary(self) -> bool:
        total = len(self.results)
        passed = sum(1 for _, ok, _ in self.results if ok)
        print("\n" + "=" * 60)
        print(f"  HASIL: {passed}/{total} test PASS")
        if passed != total:
            print("  Gagal:")
            for name, ok, _ in self.results:
                if not ok:
                    print(f"    - {name}")
        print("=" * 60)
        return passed == total


# ---------------------------------------------------------------------------
# Manajemen server subprocess
# ---------------------------------------------------------------------------

class ServerProcess:
    """Menjalankan `python -m server.main` & menangkap output-nya."""

    def __init__(self) -> None:
        self.proc: Optional["asyncio.subprocess.Process"] = None
        self.output: List[str] = []
        self._reader_thread: Optional[threading.Thread] = None
        self._popen = None

    def start(self) -> None:
        import subprocess

        # stderr digabung ke stdout agar banner logger (yang default ke stderr)
        # ikut tertangkap.
        self._popen = subprocess.Popen(
            [sys.executable, "-m", "server.main"],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            cwd=_project_root(),
            bufsize=1,
            universal_newlines=True,
        )

        def _pump() -> None:
            assert self._popen and self._popen.stdout
            for line in self._popen.stdout:
                self.output.append(line.rstrip("\n"))

        self._reader_thread = threading.Thread(target=_pump, daemon=True)
        self._reader_thread.start()

    def stop(self) -> None:
        if self._popen and self._popen.poll() is None:
            self._popen.terminate()
            try:
                self._popen.wait(timeout=5)
            except Exception:
                self._popen.kill()

    def output_text(self) -> str:
        return "\n".join(self.output)


def _project_root() -> str:
    import os

    return os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _wait_port(host: str, port: int, timeout: float = 10.0) -> bool:
    """Tunggu sampai port TCP bisa di-connect (server siap)."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.5):
                return True
        except OSError:
            time.sleep(0.1)
    return False


# ---------------------------------------------------------------------------
# Test 2 - unit protocol (tanpa server)
# ---------------------------------------------------------------------------

def test_protocol_encode_decode(rep: Reporter) -> None:
    original = {"type": MessageType.AUTH, "username": "alice", "password": "123"}
    blob = encode_message(original)

    # Header 4-byte big-endian = panjang payload.
    (declared,) = struct.unpack(">I", blob[:4])
    payload = blob[4:]
    header_ok = declared == len(payload)

    decoded = decode_payload(payload)
    roundtrip_ok = decoded == original

    rep.check(
        "Test 2 - Protocol Encode/Decode",
        header_ok and roundtrip_ok,
        f"header={declared}=={len(payload)} ; roundtrip={'sama' if roundtrip_ok else 'beda'}",
    )


# ---------------------------------------------------------------------------
# Test 1 - startup banner
# ---------------------------------------------------------------------------

def test_startup(rep: Reporter, server: Optional[ServerProcess]) -> None:
    tcp_ok = _wait_port(HOST, TCP_PORT, timeout=10.0)

    if server is not None:
        # beri waktu pump menyalin banner
        time.sleep(0.3)
        text = server.output_text()
        banner_ok = (
            f"TCP server listening on 0.0.0.0:{TCP_PORT}" in text
            and f"UDP server listening on 0.0.0.0:{UDP_PORT}" in text
        )
        detail = "banner TCP+UDP terlihat" if banner_ok else f"banner tidak lengkap:\n{text}"
        rep.check("Test 1 - Server Startup", tcp_ok and banner_ok, detail)
    else:
        # mode --no-spawn: cukup pastikan port listen
        rep.check(
            "Test 1 - Server Startup",
            tcp_ok,
            "TCP port 8888 listen (mode --no-spawn: banner tak dicek)",
        )


# ---------------------------------------------------------------------------
# Test 3–7 - terhadap server live
# ---------------------------------------------------------------------------

async def test_auth_valid(rep: Reporter) -> None:
    async with ClassSyncClient(HOST, TCP_PORT) as c:
        resp = await c.request(
            {"type": MessageType.AUTH, "username": "alice", "password": "alice123"}
        )
    ok = resp.get("type") == MessageType.AUTH_OK and bool(resp.get("session_token"))
    rep.check("Test 3 - AUTH Valid", ok, f"resp={resp}")


async def test_auth_missing_field(rep: Reporter) -> None:
    async with ClassSyncClient(HOST, TCP_PORT) as c:
        resp = await c.request({"type": MessageType.AUTH, "username": "alice"})
    ok = (
        resp.get("type") == MessageType.ERROR
        and resp.get("code") == ErrorCode.MALFORMED_PACKET
        and "password" in str(resp.get("message", ""))
    )
    rep.check("Test 4 - AUTH Missing Field", ok, f"resp={resp}")


async def test_join_before_auth(rep: Reporter) -> None:
    async with ClassSyncClient(HOST, TCP_PORT) as c:
        resp = await c.request(
            {"type": MessageType.JOIN_CLASS, "class_code": "ITS-4829"}
        )
    ok = (
        resp.get("type") == MessageType.ERROR
        and resp.get("code") == ErrorCode.UNAUTHORIZED
    )
    rep.check("Test 5 - JOIN_CLASS sebelum AUTH", ok, f"resp={resp}")


async def test_slide_by_participant(rep: Reporter) -> None:
    # Siapkan host lebih dulu (CREATE_CLASS), lalu participant uji SLIDE.
    # Kredensial harus user terdaftar di server (lihat DEMO_USERS): host & alice.
    suffix = str(int(time.time() * 1000) % 100000)
    class_code = f"CLS-{suffix}"

    host = ClassSyncClient(HOST, TCP_PORT)
    part = ClassSyncClient(HOST, TCP_PORT)
    try:
        await host.connect()
        await part.connect()

        # Host: AUTH + CREATE_CLASS (pemanggil jadi host kelas)
        await host.request({"type": MessageType.AUTH, "username": "host", "password": "host123"})
        hcreate = await host.request(
            {"type": MessageType.CREATE_CLASS, "class_code": class_code}
        )

        # Participant: AUTH + JOIN (bukan host -> participant)
        await part.request({"type": MessageType.AUTH, "username": "alice", "password": "alice123"})
        await part.request({"type": MessageType.JOIN_CLASS, "class_code": class_code})

        # Participant mencoba SLIDE_CMD -> harus 4004
        resp = await part.request({"type": MessageType.SLIDE_CMD, "direction": "next"})
        ok = (
            hcreate.get("type") == MessageType.CLASS_CREATED
            and resp.get("type") == MessageType.ERROR
            and resp.get("code") == ErrorCode.PERMISSION_DENIED
        )
        rep.check("Test 6 - SLIDE_CMD oleh Participant", ok, f"resp={resp}")
    finally:
        await host.close()
        await part.close()


async def test_malformed_packet(rep: Reporter) -> None:
    async with ClassSyncClient(HOST, TCP_PORT) as c:
        # framing benar, payload bukan JSON valid
        await c.send_framed_raw(b"\x00\x01 bytes random / json rusak {")
        resp = await c.recv()
    ok = (
        resp.get("type") == MessageType.ERROR
        and resp.get("code") == ErrorCode.MALFORMED_PACKET
    )
    rep.check("Test 7 - Malformed Packet", ok, f"resp={resp}")


# ---------------------------------------------------------------------------
# Test 8 (bonus) - UDP heartbeat
# ---------------------------------------------------------------------------

async def test_udp_heartbeat(rep: Reporter, server: Optional[ServerProcess]) -> None:
    send_udp({"type": MessageType.HEARTBEAT, "username": "alice"})
    send_udp_raw(b"\xff\xfe not json")  # malformed: harus tidak meng-crash server
    await asyncio.sleep(0.4)

    # Server harus tetap hidup -> TCP masih bisa connect & AUTH.
    # Pakai user terdaftar (bob) agar AUTH benar-benar AUTH_OK.
    alive = False
    try:
        async with ClassSyncClient(HOST, TCP_PORT) as c:
            resp = await c.request(
                {"type": MessageType.AUTH, "username": "bob", "password": "bob123"}
            )
            alive = resp.get("type") == MessageType.AUTH_OK
    except Exception as exc:  # noqa: BLE001
        rep.check("Test 8 - UDP HEARTBEAT (bonus)", False, f"server mati? {exc}")
        return

    detail = "server tetap hidup setelah HEARTBEAT + malformed UDP"
    if server is not None:
        detail += (
            " ; log heartbeat: "
            + ("ada" if "HEARTBEAT from" in server.output_text() else "tak terlihat")
        )
    rep.check("Test 8 - UDP HEARTBEAT (bonus)", alive, detail)


# ---------------------------------------------------------------------------
# Test 9 - quiz answer progress hanya menghitung participant (bukan host)
# ---------------------------------------------------------------------------

async def test_answer_progress_excludes_host(rep: Reporter) -> None:
    """Host + 4 participant join; 2 participant menjawab -> progress harus 2/4.

    Memverifikasi inti perbaikan: host tidak dihitung sebagai peserta kuis,
    sehingga ANSWER_PROGRESS.total == jumlah participant (4), bukan 5.
    """
    suffix = str(int(time.time() * 1000) % 100000)
    class_code = f"QZ-{suffix}"

    host = ClassSyncClient(HOST, TCP_PORT)
    # 4 participant memakai user terdaftar di DEMO_USERS.
    part_creds = [
        ("alice", "alice123"),
        ("bob", "bob123"),
        ("bot_0", "botpass123"),
        ("bot_1", "botpass123"),
    ]
    parts = [ClassSyncClient(HOST, TCP_PORT) for _ in part_creds]

    async def host_recv_progress(target_answered: int) -> dict:
        """Baca dari socket host sampai dapat ANSWER_PROGRESS yang dicari."""
        for _ in range(20):
            msg = await host.recv(timeout=3.0)
            if (
                msg.get("type") == MessageType.ANSWER_PROGRESS
                and msg.get("answered") == target_answered
            ):
                return msg
        return {}

    try:
        await host.connect()
        for p in parts:
            await p.connect()

        # Host buat kelas.
        await host.request({"type": MessageType.AUTH, "username": "host", "password": "host123"})
        await host.request({"type": MessageType.CREATE_CLASS, "class_code": class_code})

        # 4 participant join.
        for p, (uname, pw) in zip(parts, part_creds):
            await p.request({"type": MessageType.AUTH, "username": uname, "password": pw})
            await p.request({"type": MessageType.JOIN_CLASS, "class_code": class_code})

        # Host meluncurkan kuis (QUIZ_START dibroadcast ke semua, termasuk host).
        await host.send({
            "type": MessageType.QUIZ_LAUNCH,
            "question": "Ibukota Indonesia?",
            "choices": ["Jakarta", "Bandung", "Surabaya", "Medan"],
            "duration_sec": 15,
            "correct_answer": "Jakarta",
        })
        quiz_start = await host.recv(timeout=3.0)
        question_id = quiz_start.get("question_id")

        # Hanya 2 dari 4 participant yang menjawab.
        await parts[0].send({
            "type": MessageType.SUBMIT_ANSWER,
            "question_id": question_id,
            "answer": "Jakarta",
        })
        await parts[1].send({
            "type": MessageType.SUBMIT_ANSWER,
            "question_id": question_id,
            "answer": "Bandung",
        })

        prog = await host_recv_progress(target_answered=2)
        ok = (
            quiz_start.get("type") == MessageType.QUIZ_START
            and prog.get("answered") == 2
            and prog.get("total") == 4
        )
        rep.check(
            "Test 9 - ANSWER_PROGRESS hanya participant (2/4, host tak dihitung)",
            ok,
            f"progress={prog}",
        )
    finally:
        await host.close()
        for p in parts:
            await p.close()


# ---------------------------------------------------------------------------
# Orkestrasi
# ---------------------------------------------------------------------------

async def run_live_tests(rep: Reporter, server: Optional[ServerProcess]) -> None:
    await test_auth_valid(rep)
    await test_auth_missing_field(rep)
    await test_join_before_auth(rep)
    await test_slide_by_participant(rep)
    await test_malformed_packet(rep)
    await test_answer_progress_excludes_host(rep)
    await test_udp_heartbeat(rep, server)


def main() -> int:
    parser = argparse.ArgumentParser(description="Manual test Anggota 1 (ClassSync)")
    parser.add_argument(
        "--no-spawn",
        action="store_true",
        help="Jangan menjalankan server sendiri; pakai server yang sudah jalan.",
    )
    args = parser.parse_args()

    print("=" * 60)
    print("  ClassSync - Manual Test Anggota 1 (Server Core & Protocol)")
    print("=" * 60)

    rep = Reporter()
    server: Optional[ServerProcess] = None

    # Test 2 tidak butuh server.
    test_protocol_encode_decode(rep)

    if not args.no_spawn:
        server = ServerProcess()
        print("\n[*] Menjalankan server (python -m server.main)...")
        server.start()

    try:
        # Test 1 (startup / port siap)
        test_startup(rep, server)
        if not _wait_port(HOST, TCP_PORT, timeout=5.0):
            print("[!] Server tidak listen di port 8888. Tes live dibatalkan.")
            return 1 if not rep.summary() else 0

        # Test 3–8
        asyncio.run(run_live_tests(rep, server))
    finally:
        if server is not None:
            print("\n[*] Menghentikan server...")
            server.stop()

    all_passed = rep.summary()
    return 0 if all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
