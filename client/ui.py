"""ClassSync terminal UI (rich) — client demo untuk localhost.

Menyatukan ``TCPClient`` (kontrol) + ``UDPHeartbeat`` (keep-alive) menjadi dua
mode interaktif: **Host** dan **Participant**. Tujuan utama: stabil & mudah
dipakai untuk demo, bukan tampilan mewah.

Pola penting:
    * Handshake awal (AUTH → CREATE/JOIN) memakai ``receive()`` langsung, SEBELUM
      listener latar dimulai — supaya balasan handshake tidak ikut tersedot loop.
    * Setelah handshake, ``listen_server`` menjadi satu-satunya pembaca socket
      (background task untuk host, coroutine utama untuk participant).
    * Input non-blocking lewat ``async_input`` (run_in_executor) agar event loop
      tetap hidup saat menunggu ketikan user.
"""

from __future__ import annotations

import asyncio
import contextlib
from typing import Any, Awaitable, Callable, Dict, List, Optional

from rich import print  # noqa: A004 — diminta spesifik (rich.print)
from rich.console import Console
from rich.panel import Panel
from rich.prompt import Prompt
from rich.table import Table

try:  # dukung `python -m client.ui` maupun run dari dalam folder client/
    from client.protocol import MessageType
    from client.tcp_client import TCPClient
    from client.udp_client import UDPHeartbeat
except ImportError:  # pragma: no cover
    from protocol import MessageType
    from tcp_client import TCPClient
    from udp_client import UDPHeartbeat

console = Console()


class ShutdownSignal(Exception):
    """Sinyal internal: hentikan listener (mis. setelah KICK)."""


# ---------------------------------------------------------------------------
# Async input helper
# ---------------------------------------------------------------------------

async def async_input(prompt: str) -> str:
    """Baca input user tanpa memblok event loop.

    # DEMO NOTE: input() bersifat blocking; kita jalankan di thread executor
    # agar coroutine lain (listener, heartbeat) tetap berjalan.
    """
    loop = asyncio.get_running_loop()
    return await loop.run_in_executor(None, input, prompt)


# ---------------------------------------------------------------------------
# Render helpers (sinkron, hanya output ke console)
# ---------------------------------------------------------------------------

def show_class_created(msg: Dict[str, Any]) -> None:
    """Tampilkan kode kelas baru agar participant bisa join."""
    code = msg.get("class_code")
    console.print(Panel(f"[bold green]CLASS CODE:[/bold green] [bold]{code}[/bold]\n"
                        f"Bagikan kode ini ke participant.",
                        title="Class Created", border_style="green"))


def show_class_joined(msg: Dict[str, Any]) -> None:
    """Tampilkan info kelas yang berhasil di-join."""
    console.print(Panel(
        f"class_code: [bold]{msg.get('class_code')}[/bold]\n"
        f"slide_index: {msg.get('slide_index')}\n"
        f"participants: {', '.join(msg.get('participants', []) or []) or '-'}",
        title="Class Joined", border_style="cyan"))


def show_slide_update(msg: Dict[str, Any]) -> None:
    """Tampilkan slide_index terbaru."""
    console.print(f"[cyan]» Slide update:[/cyan] index = [bold]{msg.get('slide_index')}[/bold]")


def show_quiz_question(msg: Dict[str, Any]) -> None:
    """Render Panel soal + pilihan (A/B/C/...)."""
    choices: List[str] = msg.get("choices", []) or []
    lines = [f"[bold]{msg.get('question', '(no question)')}[/bold]", ""]
    for i, ch in enumerate(choices):
        lines.append(f"  [bold]{chr(ord('A') + i)}[/bold]. {ch}")
    dur = msg.get("duration_sec")
    if dur:
        lines.append(f"\n[dim]Waktu: {int(dur)} detik[/dim]")
    console.print(Panel("\n".join(lines), title="QUIZ", border_style="magenta"))


def show_answer_progress(msg: Dict[str, Any]) -> None:
    """Tampilkan progres jumlah jawaban masuk."""
    console.print(f"[yellow]Answers:[/yellow] {msg.get('answered', 0)}/{msg.get('total', 0)}")


def show_quiz_end(msg: Dict[str, Any]) -> None:
    """Tampilkan jawaban benar + ringkasan per peserta."""
    console.print(f"[bold green]Quiz selesai![/bold green] "
                  f"Jawaban benar: [bold]{msg.get('correct_answer')}[/bold]")
    stats: Dict[str, Any] = msg.get("answer_stats", {}) or {}
    if not stats:
        return
    table = Table(title="Hasil", border_style="green")
    table.add_column("Username")
    table.add_column("Answer")
    table.add_column("Score +", justify="right")
    table.add_column("Speed +", justify="right")
    for uname, s in stats.items():
        table.add_row(str(uname), str(s.get("answer")),
                      str(s.get("score_delta", 0)), str(s.get("speed_bonus", 0)))
    console.print(table)


def show_leaderboard(msg: Dict[str, Any]) -> None:
    """Render leaderboard sebagai rich Table.

    # DEMO NOTE: kolom mengikuti payload server: rank, username, score, streak,
    # last_delta. Dipakai baik saat QUIZ_END maupun saat diminta manual.
    """
    rankings: List[Dict[str, Any]] = msg.get("rankings", []) or []
    table = Table(title="🏆 Leaderboard", border_style="yellow")
    table.add_column("Rank", justify="right")
    table.add_column("Username")
    table.add_column("Score", justify="right")
    table.add_column("Streak", justify="right")
    table.add_column("Last Delta", justify="right")
    if not rankings:
        console.print("[dim]Leaderboard kosong.[/dim]")
        return
    for row in rankings:
        table.add_row(
            str(row.get("rank", "")),
            str(row.get("username", "")),
            str(row.get("score", 0)),
            str(row.get("streak", 0)),
            str(row.get("last_delta", 0)),
        )
    console.print(table)


def show_error(msg: Dict[str, Any]) -> None:
    """Tampilkan ERROR dari server (code + message)."""
    console.print(f"[red]ERROR {msg.get('code')}:[/red] {msg.get('message')}")


# ---------------------------------------------------------------------------
# Listener latar
# ---------------------------------------------------------------------------

async def listen_server(
    tcp_client: TCPClient,
    on_message_callback: Callable[[Dict[str, Any]], Awaitable[None]],
) -> None:
    """Loop baca-dispatch message dari server sampai putus / shutdown.

    # DEMO NOTE: ini SATU-SATUNYA pembaca socket setelah handshake awal. Untuk
    # host ia jalan sebagai background task; untuk participant sebagai coroutine
    # utama. Tidak pernah men-crash UI: exception per-message ditangkap.
    """
    while True:
        msg = await tcp_client.receive()
        if msg is None:
            console.print("[red]⚠ Connection lost.[/red]")
            break
        try:
            await on_message_callback(msg)
        except ShutdownSignal:
            break
        except Exception as exc:  # noqa: BLE001 — satu message rusak jangan jatuhkan UI
            console.print(f"[red]Gagal memproses message ({msg.get('type')}):[/red] {exc}")


# ---------------------------------------------------------------------------
# Participant: alur menjawab kuis
# ---------------------------------------------------------------------------

async def participant_answer_flow(
    tcp_client: TCPClient,
    msg: Dict[str, Any],
    state: Dict[str, Any],
) -> None:
    """Render soal lalu minta jawaban participant dengan timeout durasi kuis."""
    question_id = msg.get("question_id")
    state["question_id"] = question_id
    choices: List[str] = msg.get("choices", []) or []
    duration = msg.get("duration_sec") or 15
    if not isinstance(duration, (int, float)) or duration <= 0:
        duration = 15

    show_quiz_question(msg)
    labels = [chr(ord("A") + i) for i in range(len(choices))]
    prompt = f"Jawabanmu ({'/'.join(labels) or 'ketik jawaban'}), {int(duration)}s: "

    try:
        raw = await asyncio.wait_for(async_input(prompt), timeout=duration)
    except asyncio.TimeoutError:
        console.print("[yellow]Time is up.[/yellow]")
        return

    raw = (raw or "").strip()
    if not raw:
        console.print("[yellow]Tidak ada jawaban dikirim.[/yellow]")
        return

    # Map huruf (A/B/..) -> teks pilihan, karena server memvalidasi answer
    # terhadap daftar `choices` (bukan label huruf).
    up = raw.upper()
    if len(up) == 1 and up in labels:
        chosen = choices[labels.index(up)]
    elif raw in choices:
        chosen = raw
    else:
        chosen = raw  # biarkan server yang menolak bila tidak valid

    await tcp_client.submit_answer(question_id, chosen)
    console.print(f"[green]Terkirim:[/green] {chosen}")


# ---------------------------------------------------------------------------
# Cleanup bersama
# ---------------------------------------------------------------------------

async def _shutdown(
    tcp_client: TCPClient,
    udp: Optional[UDPHeartbeat],
    tasks: List[Optional[asyncio.Task]],
) -> None:
    """Best-effort teardown: leave class, hentikan task, tutup UDP & TCP."""
    with contextlib.suppress(Exception):
        await tcp_client.leave_class()

    for task in tasks:
        if task is not None:
            task.cancel()

    if udp is not None:
        with contextlib.suppress(Exception):
            await udp.close()

    for task in tasks:
        if task is not None:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task

    with contextlib.suppress(Exception):
        await tcp_client.disconnect()

    console.print("[bold]Disconnected.[/bold]")


async def _do_auth(tcp_client: TCPClient) -> Optional[Dict[str, Any]]:
    """Minta kredensial, kirim AUTH, dan tunggu AUTH_OK/AUTH_FAIL/DUPLICATE_LOGIN.

    Return dict AUTH_OK bila sukses, atau ``None`` bila gagal (sudah dilaporkan).
    """
    username = (await async_input("Username: ")).strip()
    password = await async_input("Password: ")
    await tcp_client.auth(username, password)

    resp = await tcp_client.receive()
    if resp is None:
        console.print("[red]Koneksi putus saat AUTH.[/red]")
        return None

    mtype = resp.get("type")
    if mtype == MessageType.AUTH_OK:
        resp["_username"] = username
        return resp
    if mtype == MessageType.DUPLICATE_LOGIN:
        console.print(f"[red]Duplicate login {resp.get('code')}:[/red] {resp.get('message')}")
        return None
    if mtype == MessageType.AUTH_FAIL:
        console.print(f"[red]AUTH gagal:[/red] {resp.get('reason')}")
        return None
    console.print(f"[red]Respon AUTH tak terduga:[/red] {mtype}")
    return None


# ---------------------------------------------------------------------------
# Mode: Host
# ---------------------------------------------------------------------------

HOST_MENU = (
    "\n[bold]Menu Host[/bold]\n"
    "  [1] Next slide\n"
    "  [2] Prev slide\n"
    "  [3] Launch quiz\n"
    "  [4] Show leaderboard\n"
    "  [5] Exit\n"
    "Pilih: "
)


async def run_host() -> None:
    """Alur host: AUTH → buat kelas → menu kontrol + listener latar."""
    tcp_client = TCPClient()
    udp: Optional[UDPHeartbeat] = None
    listen_task: Optional[asyncio.Task] = None
    hb_task: Optional[asyncio.Task] = None
    stop_event = asyncio.Event()

    try:
        await tcp_client.connect()

        auth = await _do_auth(tcp_client)
        if auth is None:
            return

        username = auth["_username"]
        session_token = auth.get("session_token", "")
        role = auth.get("role")
        console.print(f"[green]AUTH OK[/green] sebagai [bold]{username}[/bold] (role={role})")

        # DEMO NOTE: start heartbeat SEGERA setelah AUTH_OK — timeout server
        # agresif; tanpa heartbeat berkala sesi akan di-KICK.
        udp = UDPHeartbeat(username=username, session_token=session_token or "")
        udp.update_identity(username, session_token or "")
        hb_task = asyncio.create_task(udp.start())

        # Buat kelas & tunggu CLASS_CREATED (handshake langsung, sebelum listener).
        await tcp_client.create_class()
        created = await tcp_client.receive()
        if created is None:
            console.print("[red]Koneksi putus saat CREATE_CLASS.[/red]")
            return
        if created.get("type") == MessageType.CLASS_CREATED:
            show_class_created(created)
        elif created.get("type") == MessageType.ERROR:
            show_error(created)
            return
        else:
            console.print(f"[red]Respon CREATE_CLASS tak terduga:[/red] {created.get('type')}")
            return

        # Handler message host (closure agar bisa akses stop_event).
        async def handle_host_message(msg: Dict[str, Any]) -> None:
            mtype = msg.get("type")
            if mtype == MessageType.SLIDE_UPDATE:
                show_slide_update(msg)
            elif mtype == MessageType.QUIZ_START:
                show_quiz_question(msg)  # host hanya melihat; tidak menjawab
            elif mtype == MessageType.ANSWER_PROGRESS:
                show_answer_progress(msg)
            elif mtype == MessageType.QUIZ_END:
                show_quiz_end(msg)
            elif mtype == MessageType.LEADERBOARD:
                show_leaderboard(msg)
            elif mtype == MessageType.CLASS_CREATED:
                show_class_created(msg)
            elif mtype == MessageType.ERROR:
                show_error(msg)
            elif mtype == MessageType.KICK:
                # DEMO NOTE: KICK handling — hentikan listener & menu via stop_event.
                console.print(f"[red]⚠ KICKED:[/red] {msg.get('reason')}")
                stop_event.set()
                raise ShutdownSignal
            else:
                console.print(f"[dim]Pesan tak ditangani: {mtype}[/dim]")

        # DEMO NOTE: listen_server jalan sebagai background receive loop, paralel
        # dengan menu host (yang menunggu input via async_input).
        listen_task = asyncio.create_task(listen_server(tcp_client, handle_host_message))

        while not stop_event.is_set():
            choice = (await async_input(HOST_MENU)).strip()
            if stop_event.is_set():
                break
            if choice == "1":
                await tcp_client.slide_cmd("next")
            elif choice == "2":
                await tcp_client.slide_cmd("prev")
            elif choice == "3":
                await _host_launch_quiz(tcp_client)
            elif choice == "4":
                await tcp_client.request_leaderboard()
            elif choice == "5":
                break
            else:
                console.print("[yellow]Pilihan tidak valid (1-5).[/yellow]")
    finally:
        await _shutdown(tcp_client, udp, [listen_task, hb_task])


async def _host_launch_quiz(tcp_client: TCPClient) -> None:
    """Kumpulkan input soal dari host lalu kirim QUIZ_LAUNCH."""
    question = (await async_input("Pertanyaan: ")).strip()
    raw_choices = [
        (await async_input("Pilihan A: ")).strip(),
        (await async_input("Pilihan B: ")).strip(),
        (await async_input("Pilihan C (opsional): ")).strip(),
        (await async_input("Pilihan D (opsional): ")).strip(),
    ]
    choices = [c for c in raw_choices if c]
    if len(choices) < 2:
        console.print("[yellow]Butuh minimal 2 pilihan. Quiz dibatalkan.[/yellow]")
        return

    correct_raw = (await async_input("Jawaban benar (teks atau A/B/C/D): ")).strip()
    labels = [chr(ord("A") + i) for i in range(len(choices))]
    up = correct_raw.upper()
    if len(up) == 1 and up in labels:
        correct_answer = choices[labels.index(up)]
    else:
        correct_answer = correct_raw

    dur_raw = (await async_input("Durasi (detik): ")).strip()
    try:
        duration = int(dur_raw)
        if duration <= 0:
            raise ValueError
    except ValueError:
        duration = 15
        console.print("[dim]Durasi tidak valid, pakai 15 detik.[/dim]")

    await tcp_client.launch_quiz(question, choices, duration, correct_answer)
    console.print("[green]Quiz diluncurkan.[/green]")


# ---------------------------------------------------------------------------
# Mode: Participant
# ---------------------------------------------------------------------------

async def run_participant() -> None:
    """Alur participant: AUTH → join kelas → pasif mendengarkan event server."""
    tcp_client = TCPClient()
    udp: Optional[UDPHeartbeat] = None
    hb_task: Optional[asyncio.Task] = None
    stop_event = asyncio.Event()
    state: Dict[str, Any] = {"question_id": None}

    try:
        await tcp_client.connect()

        auth = await _do_auth(tcp_client)
        if auth is None:
            return

        username = auth["_username"]
        session_token = auth.get("session_token", "")
        console.print(f"[green]AUTH OK[/green] sebagai [bold]{username}[/bold]")

        # DEMO NOTE: heartbeat dimulai SEGERA setelah AUTH_OK (timeout server agresif).
        udp = UDPHeartbeat(username=username, session_token=session_token or "")
        udp.update_identity(username, session_token or "")
        hb_task = asyncio.create_task(udp.start())

        class_code = (await async_input("Kode kelas untuk join: ")).strip()
        await tcp_client.join_class(class_code)
        joined = await tcp_client.receive()
        if joined is None:
            console.print("[red]Koneksi putus saat JOIN_CLASS.[/red]")
            return
        if joined.get("type") == MessageType.CLASS_JOINED:
            show_class_joined(joined)
            console.print("[bold cyan]Joined class. Waiting for host...[/bold cyan]")
            console.print("[dim]Press Ctrl+C to exit.[/dim]")
        elif joined.get("type") == MessageType.ERROR:
            show_error(joined)
            return
        else:
            console.print(f"[red]Respon JOIN_CLASS tak terduga:[/red] {joined.get('type')}")
            return

        async def handle_participant_message(msg: Dict[str, Any]) -> None:
            mtype = msg.get("type")
            if mtype == MessageType.QUIZ_START:
                await participant_answer_flow(tcp_client, msg, state)
            elif mtype == MessageType.SLIDE_UPDATE:
                show_slide_update(msg)
            elif mtype == MessageType.ANSWER_PROGRESS:
                show_answer_progress(msg)
            elif mtype == MessageType.QUIZ_END:
                show_quiz_end(msg)
            elif mtype == MessageType.LEADERBOARD:
                show_leaderboard(msg)
            elif mtype == MessageType.CLASS_JOINED:
                show_class_joined(msg)
            elif mtype == MessageType.ERROR:
                show_error(msg)
            elif mtype == MessageType.KICK:
                # DEMO NOTE: KICK handling — hentikan listener participant.
                console.print(f"[red]⚠ KICKED:[/red] {msg.get('reason')}")
                stop_event.set()
                raise ShutdownSignal
            else:
                console.print(f"[dim]Pesan tak ditangani: {mtype}[/dim]")

        # Participant pasif: listener jadi coroutine utama sampai putus / KICK.
        await listen_server(tcp_client, handle_participant_message)
    finally:
        await _shutdown(tcp_client, udp, [hb_task])


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> None:
    """Banner + pilih mode, lalu jalankan event loop mode terkait."""
    console.print(Panel("[bold]ClassSync Client[/bold]\nTerminal interactive classroom",
                        border_style="blue"))
    # Prompt.ask aman di sini: belum ada event loop berjalan (sinkron).
    mode = Prompt.ask("Pilih mode  [1] Host  [2] Participant", default="2").strip()

    if mode == "1":
        coro = run_host()
    elif mode == "2":
        coro = run_participant()
    else:
        console.print("[red]Pilihan tidak valid. Jalankan ulang dan pilih 1 atau 2.[/red]")
        return

    try:
        asyncio.run(coro)
    except KeyboardInterrupt:
        # Graceful: asyncio.run sudah men-cancel coroutine; cleanup jalan di finally.
        console.print("\n[bold]Interrupted. Bye.[/bold]")


if __name__ == "__main__":
    main()
