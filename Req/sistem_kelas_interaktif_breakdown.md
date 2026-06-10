# Sistem Kelas Interaktif — Breakdown Teknis Lengkap
**Final Project Pemrograman Jaringan | ITS 2025/2026**

---

## Keputusan Arsitektur: `asyncio` (bukan threading, bukan select/poll biasa)

### Mengapa asyncio?

Dari tiga pilihan yang diperbolehkan — threading, select/poll, asyncio — **asyncio** adalah yang paling tepat untuk proyek ini. Berikut alasannya:

| Aspek | Threading | select/poll | asyncio |
|---|---|---|---|
| Model | 1 thread per client | Event loop manual (low-level) | Event loop otomatis (high-level) |
| Scalability | Buruk di 100+ client (GIL, overhead) | Baik, tapi verbose dan error-prone | Baik, clean code |
| Debugging | Sulit (race condition, deadlock) | Sedang | Lebih mudah (sequential-looking code) |
| Python idiom | `threading.Thread` | `select.select()` | `async/await` |
| Relevansi industri | Umum tapi kuno untuk I/O-bound | Jarang dipakai langsung | Standar modern Python networking |
| Cocok untuk proyek ini? | Bisa, tapi fragile | Bisa, tapi verbose | **Ya — clean, modern, scalable** |

**Alasan spesifik memilih asyncio:**

1. **Server harus handle 5+ client concurrent** (ketentuan minimum). Dengan asyncio, satu event loop cukup — tidak perlu spawn thread per client yang rawan race condition.
2. **Hybrid TCP + UDP** lebih mudah diimplementasikan di asyncio karena `asyncio` punya `DatagramProtocol` untuk UDP dan `StreamReader/StreamWriter` untuk TCP dalam satu event loop yang sama.
3. **Saat demo**, kamu bisa jelaskan dengan jelas: *"Server kami menggunakan single-threaded event loop berbasis asyncio — ketika satu coroutine menunggu I/O, event loop menjalankan coroutine lain. Ini adalah implementasi I/O multiplexing di level Python."* Itu jawaban yang kuat.
4. **Kode lebih readable** untuk laporan dan README — `async def handle_client()` jauh lebih mudah dijelaskan dibanding manajemen `select()` manual.

> **Catatan penting:** asyncio tetap dihitung sebagai I/O multiplexing. Di balik layar, `asyncio` di Python menggunakan `select`/`epoll`/`kqueue` tergantung OS. Jadi secara teknis kamu mengimplementasikan keduanya — tinggal jelaskan ini di laporan.

---

## Arsitektur Sistem

```
┌─────────────────────────────────────────────────────────┐
│                      SERVER                              │
│                                                         │
│  ┌─────────────────────────────────────────────────┐   │
│  │           asyncio Event Loop                     │   │
│  │                                                  │   │
│  │  TCP Handler          UDP Handler                │   │
│  │  (StreamReader/       (DatagramProtocol)         │   │
│  │   StreamWriter)                                  │   │
│  │       │                      │                   │   │
│  │  ┌────▼──────────────────────▼────┐              │   │
│  │  │        Session Manager         │              │   │
│  │  │  - client registry             │              │   │
│  │  │  - room/class state            │              │   │
│  │  │  - auth & token cache          │              │   │
│  │  └────────────────────────────────┘              │   │
│  └─────────────────────────────────────────────────┘   │
│                                                         │
│  Port 8888 (TCP) │ Port 8889 (UDP)                     │
└─────────────────────────────────────────────────────────┘
         │                           │
         │ TCP                       │ UDP
         │                           │
┌────────▼─────────┐       ┌─────────▼────────┐
│   Host Client    │       │ Participant (N)   │
│  (desktop/CLI)   │       │ (desktop/CLI)     │
└──────────────────┘       └──────────────────┘
```

**Alur sederhana:**
- Semua data penting (auth, quiz, leaderboard, slide) lewat **TCP** — dijamin sampai.
- Heartbeat dan presence indicator lewat **UDP** — ringan, loss tidak masalah.

---

## Desain Protokol Aplikasi (Custom)

Semua message menggunakan format JSON yang di-serialize dengan `json.dumps()` + panjang header 4 byte (untuk framing TCP).

### Format Packet TCP

```
[4 bytes: panjang payload (big-endian uint32)] [N bytes: JSON payload]
```

**Contoh implementasi framing:**
```python
import struct, json

def encode_message(msg: dict) -> bytes:
    payload = json.dumps(msg).encode('utf-8')
    header = struct.pack('>I', len(payload))
    return header + payload

async def read_message(reader: asyncio.StreamReader) -> dict:
    header = await reader.readexactly(4)
    length = struct.unpack('>I', header)[0]
    payload = await reader.readexactly(length)
    return json.loads(payload.decode('utf-8'))
```

> Kenapa perlu framing? TCP adalah stream — tanpa header panjang, server tidak tahu di mana satu message berakhir dan message berikutnya mulai (TCP fragmentation). Ini poin teknis yang bagus untuk dijelaskan di laporan.

### Daftar Message Type

#### Arah: Client → Server (TCP)

| `type` | Deskripsi | Field tambahan |
|---|---|---|
| `AUTH` | Login/register participant | `username`, `password` |
| `JOIN_CLASS` | Join kelas dengan kode | `class_code`, `session_token` |
| `LEAVE_CLASS` | Keluar dari kelas | — |
| `SUBMIT_ANSWER` | Kirim jawaban soal | `question_id`, `answer`, `timestamp` |
| `SLIDE_CMD` | Pindah slide (host only) | `direction: next/prev` |
| `CREATE_CLASS` | Buat kelas baru (host) | `class_name` |

#### Arah: Server → Client (TCP)

| `type` | Deskripsi | Field tambahan |
|---|---|---|
| `AUTH_OK` | Login berhasil | `session_token` |
| `AUTH_FAIL` | Login gagal | `reason` |
| `CLASS_JOINED` | Konfirmasi join + state terkini | `class_code`, `slide_index`, `participants` |
| `SLIDE_UPDATE` | Broadcast posisi slide baru | `slide_index` |
| `QUIZ_START` | Mulai soal baru | `question_id`, `question`, `choices`, `duration_sec` |
| `QUIZ_END` | Soal selesai + jawaban benar | `correct_answer`, `scores` |
| `LEADERBOARD` | Update leaderboard | `rankings: [{username, score, streak}]` |
| `ERROR` | Respons error | `code`, `message` |
| `DUPLICATE_LOGIN` | Tolak login ganda | `reason` |
| `KICK` | Paksa disconnect | `reason` |

#### Arah: Client → Server (UDP)

| `type` | Deskripsi | Interval |
|---|---|---|
| `HEARTBEAT` | Tanda client masih aktif | Tiap 1 detik |

#### Arah: Server → Client (UDP)

| `type` | Deskripsi |
|---|---|
| `PRESENCE` | Broadcast daftar username yang online |

### Error Code

| Code | Makna |
|---|---|
| `4001` | Unauthorized — belum auth |
| `4002` | Duplicate login |
| `4003` | Class not found |
| `4004` | Permission denied (bukan host) |
| `4005` | Malformed packet |
| `4006` | Answer too late (timer expired) |

---

## Struktur Kode

```
project/
├── server/
│   ├── main.py              # Entry point, start asyncio event loop
│   ├── tcp_handler.py       # Handle semua koneksi TCP
│   ├── udp_handler.py       # Handle heartbeat UDP
│   ├── session_manager.py   # State: users, rooms, scores
│   ├── quiz_engine.py       # Logic soal, scoring, streak
│   ├── protocol.py          # encode_message(), read_message(), error codes
│   └── logger.py            # Server logging ke file + stdout
│
├── client/
│   ├── main.py              # Entry point client
│   ├── tcp_client.py        # Kirim/terima message TCP
│   ├── udp_client.py        # Kirim heartbeat UDP
│   ├── ui.py                # Terminal UI (bisa pakai rich/curses)
│   └── protocol.py          # Shared protocol definition
│
├── load_test/
│   └── bot_client.py        # Spawn N bot client untuk load test
│
├── docs/
│   └── protocol_spec.md     # Dokumentasi protokol (untuk laporan)
│
└── README.md
```

---

## Pembagian Kerja (3 Orang)

### Anggota 1 — Server Core & Protocol

**Tanggung jawab:**
- `server/main.py` — setup asyncio event loop, inisiasi TCP + UDP server
- `server/tcp_handler.py` — handle `AUTH`, `JOIN_CLASS`, `LEAVE_CLASS`, `SLIDE_CMD`
- `server/protocol.py` — framing (4-byte header), encode/decode, error codes
- `server/logger.py` — server logging
- Dokumentasi protokol untuk laporan

**Konsep jaringan yang dikuasai:** asyncio, TCP framing, serialization, I/O multiplexing

---

### Anggota 2 — Quiz Engine & Game State

**Tanggung jawab:**
- `server/quiz_engine.py` — timer soal, validasi timestamp jawaban, speed bonus
- `server/session_manager.py` — client registry, room state, reconnect token cache
- Logic anti-cheat: server enforce answer lock setelah timer habis
- Logic gamifikasi: point, streak, ranking, speed bonus
- Handle edge case: duplicate login, timeout, malformed packet

**Konsep jaringan yang dikuasai:** concurrency handling, state management, edge case jaringan

---

### Anggota 3 — Client & Load Test

**Tanggung jawab:**
- `client/` — semua kode client (TCP + UDP heartbeat)
- `client/ui.py` — terminal UI yang layak untuk demo (pakai `rich` library)
- `load_test/bot_client.py` — spawn 20–50 bot, ukur latency tiap response
- Grafik analisis performa untuk laporan (latency vs jumlah client)
- Video demo

**Konsep jaringan yang dikuasai:** client socket programming, UDP, pengukuran performa

---

## Timeline (16 Hari)

| Hari | Target |
|---|---|
| 1–2 | Setup repo, sepakati format protokol, skeleton kode semua module |
| 3–4 | TCP server bisa terima koneksi, AUTH, JOIN_CLASS berjalan |
| 5–6 | Quiz engine: QUIZ_START, SUBMIT_ANSWER, scoring, LEADERBOARD |
| 7–8 | Slide control, UDP heartbeat, session manager lengkap |
| 9–10 | Edge case: reconnect, duplicate login, timeout, malformed packet |
| 11–12 | Client UI, integrasi end-to-end, bug fixing |
| 13 | Load test script, ukur latency 10/20/50 client |
| 14 | Finalisasi kode, README, laporan |
| 14 malam | **Deadline pengumpulan (23.59)** |
| 15–19 | Demo ke dosen |

---

## Yang Harus Bisa Dijelaskan Saat Demo

### 1. Cara kerja sistem
- Tunjukkan flow lengkap: host create class → participant join → quiz → leaderboard
- Jalankan minimal 1 host + 3 participant dari terminal berbeda

### 2. Arsitektur dan protokol
- Tunjukkan `protocol.py` — jelaskan 4-byte framing dan kenapa dibutuhkan
- Jelaskan kenapa TCP untuk quiz dan UDP untuk heartbeat
- Tunjukkan format JSON message di server log

### 3. Simulasi koneksi dan putus koneksi
- Putuskan salah satu client paksa (`Ctrl+C`) — tunjukkan server detect via heartbeat timeout
- Reconnect dengan session token — tunjukkan client masuk lagi tanpa login ulang
- Coba duplicate login — tunjukkan server tolak dengan `DUPLICATE_LOGIN`

### 4. Pengujian beban
- Jalankan `bot_client.py` dengan 20–50 bot sekaligus
- Tunjukkan grafik latency — idealnya rata-rata < 100ms di localhost untuk jumlah ini
- Tunjukkan server log yang mencatat semua koneksi

---

## Nilai di Laporan (Pemetaan ke Rubrik)

| Aspek rubrik (%) | Dipenuhi oleh |
|---|---|
| Implementasi Pemrograman Jaringan (30%) | asyncio TCP+UDP, framing, serialization, custom protocol |
| Demo (20%) | Flow quiz + simulasi disconnect + load test |
| Stabilitas Sistem (20%) | Edge case: reconnect, duplicate login, timeout, malformed packet |
| Kualitas Kode (10%) | Modular structure, separation of concerns, readable async code |
| Ide dan Keaslian (10%) | Hybrid protocol + speed bonus + anti-cheat timestamp |
| Dokumentasi (10%) | `protocol_spec.md` + README + laporan dengan grafik latency |

---

## Kalimat Kunci untuk README / Portofolio

> "Sistem Kelas Interaktif berbasis jaringan dibangun menggunakan Python asyncio dengan hybrid TCP+UDP protocol. Server menggunakan single-threaded I/O multiplexing (event loop) untuk handle 50+ concurrent clients. Desain protokol aplikasi custom dengan 4-byte length framing menangani quiz real-time, slide synchronization, dan gamifikasi dengan streak + speed bonus. Dilengkapi load testing dengan analisis latency pada 10, 20, dan 50 concurrent clients."
