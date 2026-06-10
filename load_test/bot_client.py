"""ClassSync load-test bot client.

Menjalankan N bot concurrent (asyncio) yang: connect TCP → AUTH → JOIN_CLASS →
kirim heartbeat UDP tiap 1 detik → menjawab QUIZ_START secara acak → keluar
setelah ``--duration`` detik. Di akhir mencetak ringkasan metrik beban.

Contoh::

    python load_test/bot_client.py --bots 30 --class-code ITS-4829 --duration 60

Prasyarat: user ``bot_0..bot_(N-1)`` dengan password ``botpass123`` sudah
di-seed di server (lihat patch DEMO_USERS pada server/main.py). Tanpa seed itu
semua bot akan gagal AUTH.

Tidak memakai ``rich`` (stdout biasa). Tidak memakai ``time.sleep`` (asyncio).
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import math
import os
import random
import socket
import sys
import time
from typing import Any, Dict, List, Optional

# --- Import path aman: jalankan dari root project maupun dari mana pun --------
# load_test/ berada satu level di bawah root; tambahkan root ke sys.path agar
# `import client.*` selalu bisa diselesaikan.
_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)

from client.protocol import ENCODING, MessageType  # noqa: E402
from client.tcp_client import TCPClient  # noqa: E402

RECV_TIMEOUT = 5.0       # detik — batas tunggu AUTH_OK / CLASS_JOINED
SEND_TIMEOUT = 5.0       # detik — batas tiap operasi kirim TCP
HEARTBEAT_INTERVAL = 1.0  # detik — server timeout ~3s, jadi 1s aman


# ---------------------------------------------------------------------------
# Metrik global (single event loop => increment int aman tanpa lock)
# ---------------------------------------------------------------------------

class Metrics:
    """Penampung metrik agregat seluruh bot."""

    def __init__(self) -> None:
        self.launched = 0
        self.connected = 0
        self.failed_auth = 0
        self.joined = 0
        self.failed_join = 0
        self.answers_sent = 0
        self.quiz_end = 0
        self.leaderboard = 0
        self.kicked = 0
        self.errors = 0
        self.heartbeats_sent = 0
        self.heartbeat_errors = 0
        self.latencies: List[float] = []  # ms


# ---------------------------------------------------------------------------
# Helper jaringan
# ---------------------------------------------------------------------------

async def _recv(tcp: TCPClient, timeout: float = RECV_TIMEOUT) -> Optional[Dict[str, Any]]:
    """receive() dengan timeout; None bila putus/timeout."""
    try:
        return await asyncio.wait_for(tcp.receive(), timeout=timeout)
    except asyncio.TimeoutError:
        return None


async def heartbeat_loop(
    args: argparse.Namespace,
    username: str,
    session_token: str,
    metrics: Metrics,
    stop: asyncio.Event,
) -> None:
    """Kirim datagram HEARTBEAT tiap 1 detik sampai ``stop`` di-set.

    Memakai socket UDP non-blocking + loop.sock_sendto (fallback sock.sendto
    untuk Python < 3.11). Error jaringan dihitung, tidak meng-crash bot.
    """
    loop = asyncio.get_running_loop()
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setblocking(False)
    addr = (args.host, args.udp_port)
    payload = json.dumps(
        {"type": MessageType.HEARTBEAT, "username": username, "session_token": session_token}
    ).encode(ENCODING)
    try:
        while not stop.is_set():
            try:
                try:
                    await loop.sock_sendto(sock, payload, addr)
                except AttributeError:  # Python < 3.11
                    sock.sendto(payload, addr)
                metrics.heartbeats_sent += 1
            except OSError:
                metrics.heartbeat_errors += 1
            await asyncio.sleep(HEARTBEAT_INTERVAL)
    except asyncio.CancelledError:
        raise
    finally:
        with contextlib.suppress(OSError):
            sock.close()


async def answer_quiz(
    msg: Dict[str, Any],
    tcp: TCPClient,
    metrics: Metrics,
    stop: asyncio.Event,
) -> None:
    """Tunggu delay acak lalu kirim SUBMIT_ANSWER untuk satu QUIZ_START.

    Latency dicatat dari QUIZ_START diterima sampai SUBMIT_ANSWER terkirim
    (termasuk delay 'berpikir' acak — sesuai spesifikasi load test).
    """
    received_at = time.perf_counter()
    question_id = msg.get("question_id")
    choices: List[str] = msg.get("choices", []) or []
    duration = msg.get("duration_sec") or 15
    if not isinstance(duration, (int, float)) or duration <= 0:
        duration = 15
    if not choices:
        return

    delay = random.uniform(0, duration * 0.8)
    try:
        await asyncio.sleep(delay)
    except asyncio.CancelledError:
        return
    if stop.is_set():
        return

    answer = random.choice(choices)
    try:
        await asyncio.wait_for(tcp.submit_answer(question_id, answer), timeout=SEND_TIMEOUT)
        latency_ms = (time.perf_counter() - received_at) * 1000.0
        metrics.answers_sent += 1
        metrics.latencies.append(latency_ms)
    except (asyncio.TimeoutError, ConnectionResetError, BrokenPipeError, OSError):
        metrics.errors += 1
    except Exception:  # noqa: BLE001 — satu jawaban gagal jangan menjatuhkan bot
        metrics.errors += 1


# ---------------------------------------------------------------------------
# Satu bot
# ---------------------------------------------------------------------------

async def run_bot(index: int, args: argparse.Namespace, metrics: Metrics) -> None:
    """Coroutine satu bot: connect → auth → join → listen → leave."""
    metrics.launched += 1
    username = f"bot_{index}"

    # Stagger: jeda kecil antar bot agar tidak connect serempak di mikrodetik sama.
    with contextlib.suppress(asyncio.CancelledError):
        await asyncio.sleep(index * args.stagger_ms / 1000.0)

    tcp = TCPClient(args.host, args.port)
    hb_task: Optional[asyncio.Task] = None
    answer_tasks: List[asyncio.Task] = []
    stop = asyncio.Event()

    try:
        # 1. Connect TCP
        try:
            await asyncio.wait_for(tcp.connect(), timeout=SEND_TIMEOUT)
        except (ConnectionRefusedError, asyncio.TimeoutError, ConnectionResetError,
                BrokenPipeError, OSError):
            metrics.errors += 1
            return

        # 2-3. AUTH + tunggu AUTH_OK (maks 5s)
        try:
            await asyncio.wait_for(tcp.auth(username, args.password), timeout=SEND_TIMEOUT)
        except (ConnectionResetError, BrokenPipeError, OSError, asyncio.TimeoutError):
            metrics.errors += 1
            return
        resp = await _recv(tcp)
        if resp is None or resp.get("type") != MessageType.AUTH_OK:
            # AUTH_FAIL / DUPLICATE_LOGIN / timeout / putus → gagal auth.
            metrics.failed_auth += 1
            return
        metrics.connected += 1
        session_token = resp.get("session_token", "") or ""

        # 6 (dimajukan). Heartbeat dimulai SEGERA setelah AUTH_OK — server timeout
        # ~3s sementara tunggu JOIN bisa sampai 5s; mulai lebih awal mencegah kick.
        hb_task = asyncio.create_task(
            heartbeat_loop(args, username, session_token, metrics, stop)
        )

        # 4-5. JOIN_CLASS + tunggu CLASS_JOINED (maks 5s)
        try:
            await asyncio.wait_for(tcp.join_class(args.class_code), timeout=SEND_TIMEOUT)
        except (ConnectionResetError, BrokenPipeError, OSError, asyncio.TimeoutError):
            metrics.errors += 1
            return
        joined = await _recv(tcp)
        if joined is None or joined.get("type") != MessageType.CLASS_JOINED:
            metrics.failed_join += 1
            return
        metrics.joined += 1

        # 7. Listen loop sampai durasi habis / KICK / putus.
        loop = asyncio.get_running_loop()
        deadline = loop.time() + args.duration
        while not stop.is_set():
            remaining = deadline - loop.time()
            if remaining <= 0:
                break
            try:
                msg = await asyncio.wait_for(tcp.receive(), timeout=remaining)
            except asyncio.TimeoutError:
                break  # durasi habis
            if msg is None:
                break  # koneksi putus
            _handle_message(msg, tcp, metrics, stop, answer_tasks)

    except asyncio.CancelledError:
        raise
    except (ConnectionResetError, BrokenPipeError, OSError):
        metrics.errors += 1
    except Exception:  # noqa: BLE001
        metrics.errors += 1
    finally:
        # 8. Teardown: leave class, stop heartbeat, batalkan task jawaban, disconnect.
        stop.set()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(tcp.leave_class(), timeout=SEND_TIMEOUT)
        for t in answer_tasks:
            t.cancel()
        if hb_task is not None:
            hb_task.cancel()
        for t in [*answer_tasks, hb_task]:
            if t is not None:
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await t
        with contextlib.suppress(Exception):
            await tcp.disconnect()


def _handle_message(
    msg: Dict[str, Any],
    tcp: TCPClient,
    metrics: Metrics,
    stop: asyncio.Event,
    answer_tasks: List[asyncio.Task],
) -> None:
    """Dispatch satu message server ke metrik / aksi bot (non-blocking)."""
    mtype = msg.get("type")
    if mtype == MessageType.QUIZ_START:
        # Jawab di task terpisah agar listen loop tetap membaca message lain.
        answer_tasks.append(asyncio.create_task(answer_quiz(msg, tcp, metrics, stop)))
    elif mtype == MessageType.QUIZ_END:
        metrics.quiz_end += 1
    elif mtype == MessageType.LEADERBOARD:
        metrics.leaderboard += 1
    elif mtype == MessageType.KICK:
        metrics.kicked += 1
        stop.set()
    elif mtype == MessageType.ERROR:
        metrics.errors += 1
    # type lain diabaikan dengan tenang.


# ---------------------------------------------------------------------------
# Statistik & report
# ---------------------------------------------------------------------------

def _percentile(data: List[float], pct: float) -> float:
    """Nearest-rank percentile (pct dalam 0..100)."""
    if not data:
        return 0.0
    s = sorted(data)
    k = max(0, math.ceil(pct / 100.0 * len(s)) - 1)
    return s[k]


def print_report(metrics: Metrics) -> None:
    """Cetak ringkasan metrik dalam format yang diminta."""
    lat = metrics.latencies
    avg = (sum(lat) / len(lat)) if lat else 0.0
    lo = min(lat) if lat else 0.0
    hi = max(lat) if lat else 0.0
    p95 = _percentile(lat, 95)

    hb = metrics.heartbeats_sent
    hb_err = metrics.heartbeat_errors
    hb_pct = (hb_err / hb * 100.0) if hb else 0.0

    print("\n=== Load Test Results ===")
    print(f"Bots launched      : {metrics.launched}")
    print(f"Connected (AUTH)   : {metrics.connected}")
    print(f"Failed auth        : {metrics.failed_auth}")
    print(f"Joined class       : {metrics.joined}")
    print(f"Failed join        : {metrics.failed_join}")
    print(f"Quiz answers sent  : {metrics.answers_sent}")
    print(f"QUIZ_END received  : {metrics.quiz_end}")
    print(f"LEADERBOARD received: {metrics.leaderboard}")
    print(f"Kicked             : {metrics.kicked}")
    print(f"Errors received    : {metrics.errors}")
    print(f"Avg answer latency : {avg:.1f}ms | min: {lo:.1f}ms | p95: {p95:.1f}ms | max: {hi:.1f}ms")
    print(f"Heartbeats sent    : {hb} | errors: {hb_err} ({hb_pct:.2f}%)")
    print("=============================================")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    """Parse argumen CLI load test."""
    p = argparse.ArgumentParser(description="ClassSync load-test bot client")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=8888)
    p.add_argument("--udp-port", type=int, default=8889)
    p.add_argument("--bots", type=int, default=30)
    p.add_argument("--class-code", required=True, help="Kode kelas yang sudah dibuat host")
    p.add_argument("--duration", type=int, default=60, help="Durasi tiap bot aktif (detik)")
    p.add_argument("--password", default="botpass123")
    p.add_argument("--stagger-ms", type=int, default=20,
                   help="Jeda antar bot saat connect (ms)")
    args = p.parse_args(argv)
    if args.bots > 100:
        print("WARNING: server hanya seed bot_0..bot_99; bot ke-100+ akan gagal AUTH. "
              "Naikkan range() di server/main.py DEMO_USERS agar >= --bots.")
    return args


async def run_load_test(args: argparse.Namespace) -> Metrics:
    """Jalankan semua bot concurrent lalu kembalikan metrik."""
    metrics = Metrics()
    # return_exceptions=True: satu bot error tidak membatalkan bot lain.
    await asyncio.gather(
        *(run_bot(i, args, metrics) for i in range(args.bots)),
        return_exceptions=True,
    )
    return metrics


def main() -> None:
    """CLI entry point."""
    args = parse_args()
    print(f"Launching {args.bots} bots -> {args.host}:{args.port} "
          f"(UDP {args.udp_port}), class={args.class_code}, duration={args.duration}s")
    try:
        metrics = asyncio.run(run_load_test(args))
    except KeyboardInterrupt:
        print("\nLoad test interrupted.")
        return
    print_report(metrics)


if __name__ == "__main__":
    main()
