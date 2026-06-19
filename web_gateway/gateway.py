"""ClassSync Web Gateway — entry point.

Jalankan dengan::

    python -m web_gateway.gateway

Lalu buka http://127.0.0.1:8000 di browser.

Arsitektur::

    Browser UI  <--WebSocket-->  Web Gateway  <--TCP 8888 / UDP 8889-->  ClassSync Server

Untuk **tiap** koneksi WebSocket dari browser, gateway membuka **satu** koneksi
TCP sungguhan ke server ClassSync (via ``client.tcp_client.TCPClient``) dan
menjalankan loop heartbeat UDP (``client.udp_client.UDPHeartbeat``). Dengan
begitu core socket TCP/UDP server tidak diubah sama sekali — gateway hanya
"klien biasa" yang kebetulan dikendalikan oleh browser.

Protokol Browser -> Gateway (JSON via WebSocket):
    {"action": "auth", "username": ..., "password": ...}
    {"action": "create_class", "class_code": ... | null}
    {"action": "join_class", "class_code": ...}
    {"action": "slide", "direction": "next" | "prev"}
    {"action": "launch_quiz", "question", "choices", "duration_sec", "correct_answer"}
    {"action": "submit_answer", "question_id", "answer"}
    {"action": "leaderboard"}
    {"action": "leave_class"}

Protokol Gateway -> Browser:
    * Pesan dari server ClassSync diteruskan apa adanya (mis. {"type":"AUTH_OK",...}).
    * Pesan status milik gateway: {"type":"GATEWAY_STATUS", "connected": bool, ...}.
"""

from __future__ import annotations

import asyncio
import json
import mimetypes
import os
from typing import Any, Dict, Optional, Set

from web_gateway import slides
from web_gateway.ws import WSConnection, handshake_response

# Reuse implementasi socket milik project (BUKAN library jaringan baru).
from client.tcp_client import TCPClient
from client.udp_client import UDPHeartbeat
from server.protocol import MessageType

# ---------------------------------------------------------------------------
# Konfigurasi
# ---------------------------------------------------------------------------

WEB_HOST = "127.0.0.1"
WEB_PORT = 8000

#: Alamat server ClassSync (core socket). Gateway konek ke sini per sesi browser.
CLASSSYNC_HOST = "127.0.0.1"
TCP_PORT = 8888
UDP_PORT = 8889

#: Interval heartbeat UDP (detik). Harus < timeout server (8s) agar tak ter-kick.
HEARTBEAT_INTERVAL = 1.0

_STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")

#: Batas ukuran body request /upload (base64 ~+33% dari ukuran asli).
MAX_UPLOAD_BYTES = 60 * 1024 * 1024

#: Registry sesi browser per class_code (gateway-local), untuk mem-push event
#: SLIDE_DECK_UPDATED ke seluruh peserta kelas saat deck slide berubah.
DECK_SUBSCRIBERS: Dict[str, Set["BridgeSession"]] = {}


async def broadcast_deck_updated(class_code: str, info: Dict[str, Any]) -> None:
    """Beritahu semua sesi di sebuah kelas agar memuat ulang manifest slide."""
    for sess in list(DECK_SUBSCRIBERS.get(class_code, ())):
        await sess.notify({"type": "SLIDE_DECK_UPDATED", **info})


# ---------------------------------------------------------------------------
# Jembatan satu sesi: WebSocket <-> TCPClient <-> UDPHeartbeat
# ---------------------------------------------------------------------------

class BridgeSession:
    """Menghubungkan satu koneksi browser ke satu sesi TCP/UDP ClassSync."""

    def __init__(self, ws: WSConnection):
        self.ws = ws
        self.tcp = TCPClient(CLASSSYNC_HOST, TCP_PORT)
        self.udp = UDPHeartbeat(
            CLASSSYNC_HOST, UDP_PORT, interval=HEARTBEAT_INTERVAL
        )
        self.username: Optional[str] = None
        self.token: Optional[str] = None
        self.role: Optional[str] = None
        self.class_code: Optional[str] = None
        self._hb_task: Optional[asyncio.Task] = None
        self._recv_task: Optional[asyncio.Task] = None

    # -- Lifecycle ----------------------------------------------------------

    async def run(self) -> None:
        """Buka TCP, mulai loop forwarder, lalu proses perintah dari browser."""
        try:
            await self.tcp.connect()
        except OSError as exc:
            await self._send_ws({
                "type": "GATEWAY_STATUS",
                "connected": False,
                "message": f"Tidak bisa terhubung ke server ClassSync "
                           f"({CLASSSYNC_HOST}:{TCP_PORT}). Jalankan server dulu. [{exc}]",
            })
            return

        await self._send_ws({
            "type": "GATEWAY_STATUS",
            "connected": True,
            "message": "Gateway terhubung ke server ClassSync.",
        })

        # Forwarder TCP -> browser berjalan paralel dengan loop perintah.
        self._recv_task = asyncio.create_task(self._tcp_to_ws())
        try:
            await self._ws_to_tcp()
        finally:
            await self.cleanup()

    async def cleanup(self) -> None:
        """Hentikan heartbeat & forwarder, tutup TCP. Aman dipanggil berkali-kali."""
        if self._hb_task is not None:
            self._hb_task.cancel()
            self._hb_task = None
        await self.udp.close()
        if self._recv_task is not None:
            self._recv_task.cancel()
            self._recv_task = None
        self._unregister_class()
        await self.tcp.disconnect()

    # -- Registry kelas (untuk broadcast deck slide) ------------------------

    def _register_class(self, code: Optional[str]) -> None:
        """Catat sesi ini sebagai peserta ``code`` agar dapat menerima SLIDE_DECK_UPDATED."""
        if not code or code == self.class_code:
            return
        self._unregister_class()
        self.class_code = code
        DECK_SUBSCRIBERS.setdefault(code, set()).add(self)

    def _unregister_class(self) -> None:
        if self.class_code:
            subs = DECK_SUBSCRIBERS.get(self.class_code)
            if subs:
                subs.discard(self)
                if not subs:
                    DECK_SUBSCRIBERS.pop(self.class_code, None)
            self.class_code = None

    # -- Arah: server TCP -> browser ---------------------------------------

    async def _tcp_to_ws(self) -> None:
        """Baca pesan dari server ClassSync & teruskan ke browser real-time."""
        while True:
            msg = await self.tcp.receive()
            if msg is None:
                await self._send_ws({
                    "type": "GATEWAY_STATUS",
                    "connected": False,
                    "message": "Koneksi ke server ClassSync terputus.",
                })
                break

            mtype = msg.get("type")
            # Saat AUTH berhasil: simpan identitas & mulai heartbeat UDP agar
            # sesi ini tidak ter-kick oleh timeout heartbeat server.
            if mtype == MessageType.AUTH_OK:
                self.username = msg.get("username")
                self.token = msg.get("session_token")
                self.role = msg.get("role")
                self.udp.update_identity(self.username or "", self.token or "")
                if self._hb_task is None:
                    self._hb_task = asyncio.create_task(self.udp.start())
            # Saat masuk kelas: daftarkan sesi agar bisa menerima broadcast deck.
            elif mtype in (MessageType.CLASS_CREATED, MessageType.CLASS_JOINED):
                self._register_class(msg.get("class_code"))

            await self._send_ws(msg)

    # -- Arah: browser -> server TCP ---------------------------------------

    async def _ws_to_tcp(self) -> None:
        """Loop membaca perintah browser & menerjemahkannya ke message TCP."""
        while True:
            text = await self.ws.recv_text()
            if text is None:
                break  # browser menutup tab / WebSocket
            try:
                data = json.loads(text)
            except (json.JSONDecodeError, ValueError):
                await self._send_ws({
                    "type": "GATEWAY_STATUS",
                    "connected": True,
                    "message": "Perintah JSON tidak valid diabaikan.",
                })
                continue
            await self._handle_action(data)

    async def _handle_action(self, data: Dict[str, Any]) -> None:
        """Terjemahkan satu ``{"action": ...}`` menjadi panggilan TCPClient."""
        action = data.get("action")
        try:
            if action == "auth":
                await self.tcp.auth(
                    str(data.get("username", "")), str(data.get("password", ""))
                )
            elif action == "create_class":
                code = data.get("class_code") or None
                await self.tcp.create_class(code)
            elif action == "join_class":
                await self.tcp.join_class(str(data.get("class_code", "")))
            elif action == "slide":
                direction = data.get("direction")
                if direction in ("next", "prev"):
                    await self.tcp.slide_cmd(direction)
            elif action == "launch_quiz":
                await self.tcp.launch_quiz(
                    str(data.get("question", "")),
                    list(data.get("choices", [])),
                    int(data.get("duration_sec", 20)),
                    str(data.get("correct_answer", "")),
                )
            elif action == "submit_answer":
                await self.tcp.submit_answer(
                    str(data.get("question_id", "")), str(data.get("answer", ""))
                )
            elif action == "leaderboard":
                await self.tcp.request_leaderboard()
            elif action == "leave_class":
                await self.tcp.leave_class()
            else:
                await self._send_ws({
                    "type": "GATEWAY_STATUS",
                    "connected": True,
                    "message": f"Aksi tidak dikenal: {action!r}",
                })
        except (OSError, RuntimeError) as exc:
            await self._send_ws({
                "type": "GATEWAY_STATUS",
                "connected": False,
                "message": f"Gagal mengirim ke server: {exc}",
            })

    async def _send_ws(self, payload: Dict[str, Any]) -> None:
        await self.ws.send_text(json.dumps(payload, ensure_ascii=False))

    async def notify(self, payload: Dict[str, Any]) -> None:
        """Kirim pesan gateway-originated ke browser (dipakai broadcast deck)."""
        await self._send_ws(payload)


# ---------------------------------------------------------------------------
# HTTP + WebSocket server (asyncio, tanpa framework)
# ---------------------------------------------------------------------------

async def _handle_connection(
    reader: asyncio.StreamReader, writer: asyncio.StreamWriter
) -> None:
    """Tangani satu koneksi HTTP: static file biasa, atau upgrade WebSocket."""
    try:
        request_line = await reader.readline()
        if not request_line:
            writer.close()
            return

        try:
            method, path, _ = request_line.decode("latin-1").split(" ", 2)
        except ValueError:
            await _send_http(writer, 400, "text/plain", b"Bad Request")
            return

        # Baca headers sampai baris kosong.
        headers: Dict[str, str] = {}
        while True:
            line = await reader.readline()
            if line in (b"\r\n", b"\n", b""):
                break
            try:
                name, value = line.decode("latin-1").split(":", 1)
                headers[name.strip().lower()] = value.strip()
            except ValueError:
                continue

        # Upgrade ke WebSocket?
        if path == "/ws" and headers.get("upgrade", "").lower() == "websocket":
            key = headers.get("sec-websocket-key")
            if not key:
                await _send_http(writer, 400, "text/plain", b"Missing WS key")
                return
            writer.write(handshake_response(key))
            await writer.drain()
            ws = WSConnection(reader, writer)
            await BridgeSession(ws).run()
            await ws.close()
            return

        # Upload slide deck (host) — body JSON base64.
        if path.split("?", 1)[0] == "/upload" and method == "POST":
            await _handle_upload(reader, writer, headers)
            return

        if method != "GET":
            await _send_http(writer, 405, "text/plain", b"Method Not Allowed")
            return

        # File slide hasil upload disajikan dari folder uploads/ (bukan static/).
        if path.startswith("/slides/"):
            await _serve_upload(writer, path)
            return

        await _serve_static(writer, path)
    except (ConnectionError, asyncio.IncompleteReadError):
        pass
    finally:
        try:
            if not writer.is_closing():
                writer.close()
        except OSError:
            pass


async def _serve_static(writer: asyncio.StreamWriter, path: str) -> None:
    """Layani file statis dari folder ``static/`` (default ``index.html``)."""
    rel = "index.html" if path in ("/", "") else path.lstrip("/")
    rel = rel.split("?", 1)[0]  # buang query string
    full = os.path.normpath(os.path.join(_STATIC_DIR, rel))

    # Cegah path traversal keluar dari folder static.
    if not full.startswith(_STATIC_DIR):
        await _send_http(writer, 403, "text/plain", b"Forbidden")
        return
    if not os.path.isfile(full):
        await _send_http(writer, 404, "text/plain", b"Not Found")
        return

    ctype = mimetypes.guess_type(full)[0] or "application/octet-stream"
    with open(full, "rb") as fh:
        body = fh.read()
    await _send_http(writer, 200, ctype, body)


async def _serve_upload(writer: asyncio.StreamWriter, path: str) -> None:
    """Sajikan file slide (gambar / manifest.json) dari ``uploads/slides/``."""
    rel = path[len("/slides/"):].split("?", 1)[0]
    full = slides.resolve_upload_path(rel)
    if full is None:
        # 404 = belum ada deck untuk kelas ini -> client pakai default slides.
        await _send_http(writer, 404, "text/plain", b"Not Found")
        return
    ctype = mimetypes.guess_type(full)[0] or "application/octet-stream"
    with open(full, "rb") as fh:
        body = fh.read()
    await _send_http(writer, 200, ctype, body)


async def _handle_upload(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    headers: Dict[str, str],
) -> None:
    """Terima upload deck (JSON base64), validasi & simpan, lalu broadcast."""
    try:
        length = int(headers.get("content-length") or 0)
    except ValueError:
        length = 0
    if length <= 0 or length > MAX_UPLOAD_BYTES:
        await _send_json(writer, 413, {"ok": False,
                         "error": "Ukuran upload tidak valid / terlalu besar"})
        return
    try:
        body = await reader.readexactly(length)
        payload = json.loads(body.decode("utf-8"))
    except (asyncio.IncompleteReadError, UnicodeDecodeError, json.JSONDecodeError):
        await _send_json(writer, 400, {"ok": False, "error": "Body JSON tidak valid"})
        return

    result = slides.save_deck(payload.get("class_code"), payload.get("files") or [])
    await _send_json(writer, 200 if result.get("ok") else 400, result)

    if result.get("ok"):
        await broadcast_deck_updated(result["class_code"], {
            "class_code": result["class_code"],
            "count": result["count"],
        })


async def _send_json(
    writer: asyncio.StreamWriter, status: int, obj: Dict[str, Any]
) -> None:
    """Tulis response JSON sederhana."""
    await _send_http(
        writer, status, "application/json",
        json.dumps(obj, ensure_ascii=False).encode("utf-8"),
    )


async def _send_http(
    writer: asyncio.StreamWriter, status: int, ctype: str, body: bytes
) -> None:
    """Tulis satu response HTTP sederhana lalu flush."""
    reason = {
        200: "OK", 400: "Bad Request", 403: "Forbidden",
        404: "Not Found", 405: "Method Not Allowed",
        413: "Payload Too Large",
    }.get(status, "OK")
    head = (
        f"HTTP/1.1 {status} {reason}\r\n"
        f"Content-Type: {ctype}; charset=utf-8\r\n"
        f"Content-Length: {len(body)}\r\n"
        "Connection: close\r\n"
        "Cache-Control: no-cache\r\n"
        "\r\n"
    ).encode("latin-1")
    try:
        writer.write(head + body)
        await writer.drain()
    except (ConnectionError, OSError):
        pass


async def main() -> None:
    """Mulai HTTP/WebSocket server gateway sampai dihentikan (Ctrl+C)."""
    mimetypes.add_type("application/javascript", ".js")
    mimetypes.add_type("image/webp", ".webp")
    server = await asyncio.start_server(_handle_connection, WEB_HOST, WEB_PORT)
    print("=" * 60)
    print("  ClassSync Web Gateway")
    print("=" * 60)
    print(f"  Buka di browser : http://{WEB_HOST}:{WEB_PORT}")
    print(f"  Menjembatani ke : TCP {CLASSSYNC_HOST}:{TCP_PORT} / "
          f"UDP {CLASSSYNC_HOST}:{UDP_PORT}")
    print("  Pastikan server ClassSync sudah jalan: python -m server.main")
    print("  Tekan Ctrl+C untuk berhenti.")
    print("=" * 60)
    async with server:
        await server.serve_forever()


def run() -> None:
    """Bungkus ``asyncio.run`` agar Ctrl+C tidak memuntahkan traceback."""
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nGateway dihentikan.")


if __name__ == "__main__":
    run()
