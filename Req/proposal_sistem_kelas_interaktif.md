# Proposal Final Project — Pemrograman Jaringan
**Institut Teknologi Sepuluh Nopember | Semester Genap 2025/2026**

---

## 1. Judul

**ClassSync — Sistem Kelas Interaktif Berbasis Jaringan dengan Hybrid TCP/UDP Protocol**

> *Real-time interactive classroom system built from scratch using custom application-layer protocol over TCP and UDP sockets.*

---

## 2. Deskripsi

### 2.1 Gambaran Umum

ClassSync adalah sistem kelas interaktif berbasis jaringan yang memungkinkan seorang host (dosen/instruktur) untuk memimpin sesi kelas secara real-time dengan banyak participant (mahasiswa/peserta) secara bersamaan. Sistem ini terinspirasi dari aplikasi seperti Kahoot dan ClassPoint, namun dibangun **sepenuhnya dari raw socket** dengan custom application-layer protocol yang dirancang dan didokumentasikan sendiri.

Fokus utama proyek ini adalah **implementasi konsep pemrograman jaringan** — bukan pada tampilan antarmuka. Seluruh komunikasi antar node dibangun di atas TCP dan UDP socket Python tanpa framework jaringan eksternal.

### 2.2 Skenario Penggunaan

1. Host menjalankan server dan membuat sesi kelas baru → mendapatkan kode unik (misal: `ITS-4829`)
2. Participant menjalankan client dan join menggunakan kode tersebut
3. Host mengontrol slide presentasi → semua participant melihat slide yang sama secara sinkron
4. Host meluncurkan soal kuis pilihan ganda dengan timer
5. Participant menjawab secara real-time → server mengumpulkan jawaban, menghitung skor, dan broadcast leaderboard
6. Point dihitung berdasarkan kebenaran jawaban, streak, dan kecepatan menjawab
7. Seluruh aktivitas tercatat di server log

### 2.3 Yang Membedakan dari Implementasi Biasa

- **Hybrid protocol**: TCP untuk data kritis, UDP untuk presence/heartbeat — dengan alasan teknis yang terdokumentasi
- **Custom framing**: 4-byte length-prefixed message format untuk mengatasi TCP stream fragmentation
- **Server-side enforcement**: semua rule (timer, permission, duplicate login) di-enforce di server, bukan client
- **I/O multiplexing via asyncio**: server handle banyak koneksi dalam satu event loop tanpa thread-per-client
- **Reconnect mechanism**: session token memungkinkan client yang putus untuk rejoin tanpa login ulang
- **Load testing**: dilengkapi bot client untuk mengukur performa dan latency server

---

## 3. Arsitektur Sistem

### 3.1 Topologi Jaringan

```
                        ┌─────────────────────────────────────┐
                        │           CLASSSYNC SERVER           │
                        │                                      │
                        │  ┌──────────────────────────────┐   │
                        │  │      asyncio Event Loop       │   │
                        │  │                              │   │
                        │  │  ┌──────────┐ ┌──────────┐  │   │
                        │  │  │   TCP    │ │   UDP    │  │   │
                        │  │  │ Handler  │ │ Handler  │  │   │
                        │  │  └────┬─────┘ └────┬─────┘  │   │
                        │  │       │              │        │   │
                        │  │  ┌────▼──────────────▼────┐  │   │
                        │  │  │     Session Manager    │  │   │
                        │  │  │  · client registry     │  │   │
                        │  │  │  · class/room state    │  │   │
                        │  │  │  · session token cache │  │   │
                        │  │  └───────────┬────────────┘  │   │
                        │  │              │                │   │
                        │  │  ┌───────────▼────────────┐  │   │
                        │  │  │      Quiz Engine        │  │   │
                        │  │  │  · scoring & streak     │  │   │
                        │  │  │  · timer enforcement    │  │   │
                        │  │  │  · leaderboard state   │  │   │
                        │  │  └────────────────────────┘  │   │
                        │  └──────────────────────────────┘   │
                        │                                      │
                        │  :8888 (TCP)    :8889 (UDP)          │
                        └──────────┬───────────────┬──────────┘
                                   │               │
               ┌───────────────────┤               ├────────────────────┐
               │                   │               │                    │
    ┌──────────▼──────┐  ┌─────────▼───────┐  ┌───▼──────────────┐   │
    │   Host Client   │  │ Participant 1   │  │ Participant 2..N │   │
    │                 │  │                │  │                  │   │
    │ · create class  │  │ · join class   │  │ · join class     │   │
    │ · control slide │  │ · submit answer│  │ · submit answer  │   │
    │ · launch quiz   │  │ · view score   │  │ · view score     │   │
    │ · view all ans  │  │ · heartbeat    │  │ · heartbeat      │   │
    └─────────────────┘  └────────────────┘  └──────────────────┘
         TCP + UDP              TCP + UDP            TCP + UDP
```

### 3.2 Komponen Utama

#### Server
| Komponen | File | Tanggung Jawab |
|---|---|---|
| Entry point | `server/main.py` | Start asyncio event loop, bind TCP + UDP port |
| TCP Handler | `server/tcp_handler.py` | Terima dan proses semua koneksi TCP client |
| UDP Handler | `server/udp_handler.py` | Terima heartbeat, kirim presence broadcast |
| Session Manager | `server/session_manager.py` | State semua client, kelas, dan session token |
| Quiz Engine | `server/quiz_engine.py` | Logic soal, timer, scoring, streak, leaderboard |
| Protocol | `server/protocol.py` | Encode/decode message, framing, error codes |
| Logger | `server/logger.py` | Logging aktivitas server ke file dan stdout |

#### Client
| Komponen | File | Tanggung Jawab |
|---|---|---|
| Entry point | `client/main.py` | Start client, pilih mode host/participant |
| TCP Client | `client/tcp_client.py` | Kirim dan terima message TCP |
| UDP Client | `client/udp_client.py` | Kirim heartbeat periodik via UDP |
| UI | `client/ui.py` | Terminal UI menggunakan library `rich` |
| Protocol | `client/protocol.py` | Shared protocol definition (sama dengan server) |

#### Load Test
| Komponen | File | Tanggung Jawab |
|---|---|---|
| Bot Client | `load_test/bot_client.py` | Spawn N bot client, ukur latency dan throughput |

### 3.3 Struktur Direktori Lengkap

```
classsync/
├── server/
│   ├── main.py
│   ├── tcp_handler.py
│   ├── udp_handler.py
│   ├── session_manager.py
│   ├── quiz_engine.py
│   ├── protocol.py
│   └── logger.py
│
├── client/
│   ├── main.py
│   ├── tcp_client.py
│   ├── udp_client.py
│   ├── ui.py
│   └── protocol.py
│
├── load_test/
│   └── bot_client.py
│
├── docs/
│   ├── protocol_spec.md       ← dokumentasi protokol lengkap
│   └── architecture.md        ← dokumen ini
│
├── logs/                      ← server log output
├── requirements.txt
└── README.md
```

### 3.4 Alur Komunikasi End-to-End

#### Flow: Join Class
```
Client                          Server
  │                               │
  │── TCP: AUTH ──────────────────▶│
  │                               │ validasi kredensial
  │                               │ cek duplicate login
  │◀── TCP: AUTH_OK (token) ──────│
  │                               │
  │── TCP: JOIN_CLASS (code) ─────▶│
  │                               │ cari class by code
  │                               │ daftarkan client ke room
  │◀── TCP: CLASS_JOINED ─────────│ (slide index, participant list)
  │                               │
  │── UDP: HEARTBEAT (tiap 1s) ───▶│
  │                               │ update last_seen timestamp
```

#### Flow: Quiz Real-time
```
Host                  Server                    Participant(s)
  │                     │                            │
  │── QUIZ_START ───────▶│                            │
  │                     │── broadcast QUIZ_START ────▶│
  │                     │   (soal, pilihan, timer)    │
  │                     │                            │
  │                     │◀── SUBMIT_ANSWER ──────────│
  │                     │   validasi timestamp        │
  │                     │   hitung speed bonus        │
  │                     │── broadcast ANSWER_PROGRESS ▶│
  │                     │   (% sudah menjawab)        │
  │                     │                            │
  │                     │  [timer habis]              │
  │                     │── broadcast QUIZ_END ───────▶│
  │                     │   (jawaban benar, scores)   │
  │                     │── broadcast LEADERBOARD ────▶│
```

#### Flow: Reconnect Handling
```
Client                          Server
  │                               │
  │  [koneksi putus]              │
  │                               │ detect via heartbeat miss 3x
  │                               │ simpan session token 30 detik
  │                               │
  │── TCP: AUTH (token lama) ─────▶│
  │                               │ token masih valid? → rejoin
  │◀── TCP: CLASS_JOINED ─────────│ (state terkini)
```

---

## 4. Desain Protokol Aplikasi

### 4.1 Alasan Pemilihan Format

Semua message menggunakan **JSON yang di-serialize** dengan **4-byte length prefix framing**.

**Kenapa JSON?**
- Human-readable → mudah di-debug dan dijelaskan di laporan
- Native support di Python (`json` module, no dependencies)
- Fleksibel untuk berbagai tipe message

**Kenapa 4-byte length prefix?**
- TCP adalah protokol stream, bukan message-based. Tanpa framing, satu `recv()` bisa mendapatkan setengah message atau dua message sekaligus (TCP fragmentation dan coalescing).
- 4 byte (unsigned int 32-bit) mendukung payload hingga ~4 GB — lebih dari cukup.
- Ini adalah pola framing yang digunakan di banyak protokol nyata (Redis, MySQL wire protocol).

### 4.2 Format Packet TCP

```
┌─────────────────────────────────────────────────────┐
│  4 bytes          │  N bytes                        │
│  Length Header    │  JSON Payload                   │
│  (big-endian      │  {"type": "AUTH",               │
│   uint32)         │   "username": "...", ...}        │
└─────────────────────────────────────────────────────┘
```

**Implementasi framing:**
```python
import struct, json, asyncio

def encode_message(msg: dict) -> bytes:
    payload = json.dumps(msg).encode('utf-8')
    header  = struct.pack('>I', len(payload))   # big-endian uint32
    return header + payload

async def read_message(reader: asyncio.StreamReader) -> dict:
    header  = await reader.readexactly(4)
    length  = struct.unpack('>I', header)[0]
    payload = await reader.readexactly(length)
    return json.loads(payload.decode('utf-8'))
```

### 4.3 Format Packet UDP

UDP tidak butuh framing (setiap `sendto()` adalah satu datagram utuh).
Payload langsung JSON tanpa header.

```json
{"type": "HEARTBEAT", "username": "alice", "session_token": "tok_abc123"}
```

### 4.4 Katalog Message Lengkap

#### Client → Server (TCP)

| `type` | Kapan dikirim | Field wajib | Field opsional |
|---|---|---|---|
| `AUTH` | Saat login | `username`, `password` | `session_token` (untuk reconnect) |
| `CREATE_CLASS` | Host buat kelas | `class_name` | `max_participants` |
| `JOIN_CLASS` | Participant join | `class_code` | — |
| `LEAVE_CLASS` | Keluar dari kelas | — | — |
| `SUBMIT_ANSWER` | Jawab soal | `question_id`, `answer` | — |
| `SLIDE_CMD` | Pindah slide | `direction` (`next`/`prev`) | — |
| `QUIZ_LAUNCH` | Host mulai soal | `question`, `choices[]`, `duration_sec` | `correct_answer` |

#### Server → Client (TCP)

| `type` | Kapan dikirim | Field yang dikirim |
|---|---|---|
| `AUTH_OK` | Login berhasil | `session_token`, `username` |
| `AUTH_FAIL` | Login gagal | `reason` |
| `CLASS_CREATED` | Kelas berhasil dibuat | `class_code` |
| `CLASS_JOINED` | Berhasil join | `class_code`, `slide_index`, `participants[]` |
| `PARTICIPANT_UPDATE` | Ada yang join/leave | `participants[]`, `event` (`joined`/`left`) |
| `SLIDE_UPDATE` | Slide pindah | `slide_index` |
| `QUIZ_START` | Soal diluncurkan | `question_id`, `question`, `choices[]`, `duration_sec` |
| `ANSWER_PROGRESS` | Update % yang menjawab | `answered`, `total` |
| `QUIZ_END` | Soal selesai | `correct_answer`, `answer_stats{}` |
| `LEADERBOARD` | Update ranking | `rankings[{username, score, streak, last_delta}]` |
| `DUPLICATE_LOGIN` | Username sudah login | `reason` |
| `KICK` | Client di-kick/timeout | `reason` |
| `ERROR` | Respons error umum | `code`, `message` |

#### Client → Server (UDP)

| `type` | Kapan dikirim | Field wajib |
|---|---|---|
| `HEARTBEAT` | Tiap 1 detik | `username`, `session_token` |

#### Server → Client (UDP)

| `type` | Kapan dikirim | Field yang dikirim |
|---|---|---|
| `PRESENCE` | Tiap 2 detik | `online[]` (list username aktif) |

### 4.5 Error Code

| Code | Nama | Kondisi |
|---|---|---|
| `4001` | `UNAUTHORIZED` | Request sebelum AUTH berhasil |
| `4002` | `DUPLICATE_LOGIN` | Username sudah punya sesi aktif |
| `4003` | `CLASS_NOT_FOUND` | Kode kelas tidak ditemukan |
| `4004` | `PERMISSION_DENIED` | Aksi host dilakukan oleh non-host |
| `4005` | `MALFORMED_PACKET` | JSON tidak valid atau field wajib tidak ada |
| `4006` | `ANSWER_TOO_LATE` | Jawaban dikirim setelah timer habis |
| `4007` | `NOT_IN_CLASS` | Aksi membutuhkan status dalam kelas |

### 4.6 Contoh Message Lengkap

**AUTH (login dengan session token untuk reconnect):**
```json
{
  "type": "AUTH",
  "username": "alice",
  "password": "hashed_pass",
  "session_token": "tok_abc123xyz"
}
```

**QUIZ_START (dari server ke semua participant):**
```json
{
  "type": "QUIZ_START",
  "question_id": "q_001",
  "question": "Apa kepanjangan dari TCP?",
  "choices": [
    "A. Transmission Control Protocol",
    "B. Transfer Communication Protocol",
    "C. Transmission Communication Packet",
    "D. Transfer Control Protocol"
  ],
  "duration_sec": 20,
  "timestamp": 1717344000.123
}
```

**LEADERBOARD (dari server setelah tiap soal):**
```json
{
  "type": "LEADERBOARD",
  "rankings": [
    {"rank": 1, "username": "alice", "score": 850, "streak": 3, "last_delta": "+150"},
    {"rank": 2, "username": "bob",   "score": 700, "streak": 2, "last_delta": "+100"},
    {"rank": 3, "username": "carol", "score": 500, "streak": 0, "last_delta": "+0"}
  ]
}
```

**ERROR (malformed packet):**
```json
{
  "type": "ERROR",
  "code": 4005,
  "message": "Malformed packet: missing required field 'answer'"
}
```

---

## 5. Teknologi

### 5.1 Stack Utama

| Komponen | Teknologi | Versi | Alasan |
|---|---|---|---|
| Bahasa | Python | 3.11+ | Wajib dari ketentuan FP |
| TCP Server | `asyncio` (stdlib) | — | I/O multiplexing, no dependency |
| UDP Server | `asyncio.DatagramProtocol` (stdlib) | — | Satu event loop untuk TCP + UDP |
| Serialization | `json` + `struct` (stdlib) | — | Framing dan encoding message |
| Client UI | `rich` | latest | Terminal UI yang layak untuk demo |
| Logging | `logging` (stdlib) | — | Server log ke file dan stdout |

### 5.2 Tidak Menggunakan

| Yang tidak dipakai | Alasan |
|---|---|
| `socketio`, `websockets`, `twisted` | Semua networking diimplementasikan sendiri dari raw socket |
| `threading.Thread` per client | Diganti asyncio event loop — lebih scalable, tidak ada race condition |
| Database | Tidak diperlukan; state disimpan in-memory di Session Manager |
| Framework web (Flask, FastAPI) | Bukan web app; murni socket-based |

### 5.3 Library Eksternal (Minimal)

```
rich>=13.0        # terminal UI client
pytest>=7.0       # unit testing (opsional)
```

Semua logic jaringan menggunakan **Python standard library** — tidak ada dependency jaringan eksternal.

### 5.4 Lingkungan Pengembangan

- OS: Linux / macOS / Windows (WSL direkomendasikan untuk Windows)
- Python: 3.11+
- Jaringan: localhost untuk development, LAN untuk demo

---

## 6. Konsep Jaringan yang Diimplementasikan

Berikut pemetaan konsep jaringan dari tujuan pembelajaran FP ke implementasi konkret dalam proyek ini.

### 6.1 Konsep Sistem Komputer dan Client-Server

ClassSync menggunakan arsitektur **client-server murni**:
- Server bersifat stateful — menyimpan seluruh state kelas, peserta, dan skor
- Client bersifat stateless — hanya render state yang diterima dari server
- Server adalah satu-satunya sumber kebenaran (*single source of truth*); semua validasi terjadi di server, bukan client

### 6.2 Layering Jaringan dan Internet Protocol Stack

Proyek ini beroperasi di **Application Layer** di atas transport layer TCP/UDP:

```
┌─────────────────────────────────┐
│   Application Layer             │
│   ClassSync Protocol            │  ← yang kita rancang
│   (JSON + 4-byte framing)       │
├─────────────────────────────────┤
│   Transport Layer               │
│   TCP (port 8888)               │  ← reliable, ordered
│   UDP (port 8889)               │  ← connectionless, low-overhead
├─────────────────────────────────┤
│   Internet Layer                │
│   IPv4                          │
├─────────────────────────────────┤
│   Network Access Layer          │
│   Ethernet / Wi-Fi              │
└─────────────────────────────────┘
```

### 6.3 Protokol Application Layer

ClassSync mendefinisikan **custom application-layer protocol** sendiri, meliputi:
- Format message (JSON dengan field `type` sebagai opcode)
- Mekanisme framing untuk TCP stream (4-byte length prefix)
- Urutan handshake (AUTH → JOIN_CLASS → ready state)
- Katalog pesan lengkap dengan semantik yang terdokumentasi
- Error code dan mekanisme penanganan kesalahan

Ini analog dengan cara HTTP mendefinisikan method, header, dan status code di atas TCP.

### 6.4 Perancangan Protokol Komunikasi Aplikasi

Protocol dirancang dengan prinsip:
- **Stateless authentication via token** — setelah AUTH_OK, setiap request tidak perlu kirim password lagi
- **Server-authoritative** — client tidak bisa manipulasi state; semua aksi divalidasi server
- **Idempotent reconnect** — JOIN_CLASS dengan session token yang valid menghasilkan state yang sama
- **Versioning-ready** — field `version` bisa ditambahkan di header message untuk backward compatibility

### 6.5 Parsing dan Format Data Jaringan

Dua level parsing diimplementasikan:

**Level 1 — Framing (binary):**
```python
header = await reader.readexactly(4)
length = struct.unpack('>I', header)[0]   # big-endian uint32
```

**Level 2 — Payload (JSON):**
```python
payload = await reader.readexactly(length)
msg = json.loads(payload.decode('utf-8'))
msg_type = msg.get('type')
```

**Validasi malformed packet:**
```python
try:
    msg = json.loads(payload)
    assert 'type' in msg
except (json.JSONDecodeError, AssertionError):
    await send_error(writer, 4005, "Malformed packet")
    return
```

### 6.6 TCP dan UDP Socket Programming

**TCP digunakan untuk:**
- AUTH, JOIN_CLASS, LEAVE_CLASS
- QUIZ_START, SUBMIT_ANSWER, QUIZ_END
- LEADERBOARD_UPDATE, SLIDE_CMD, SLIDE_UPDATE
- Semua data yang butuh keandalan pengiriman dan urutan yang benar

**UDP digunakan untuk:**
- HEARTBEAT — client → server tiap 1 detik
- PRESENCE — server → semua client tiap 2 detik

**Alasan pemilihan TCP vs UDP:**

| Kriteria | TCP | UDP |
|---|---|---|
| Jawaban quiz | Ya — hilang = skor tidak tercatat | Tidak cocok |
| Update slide | Ya — urutan penting | Tidak cocok |
| Heartbeat | Tidak — overhead terlalu besar untuk 1 detik | Ya — best-effort cukup |
| Presence | Tidak — data stale OK jika hilang | Ya — loss tidak masalah |

Kehilangan satu UDP heartbeat tidak masalah — server baru disconnect client setelah **3 heartbeat berturut-turut tidak datang** (toleransi 3 detik).

### 6.7 Multithreading dan Concurrency

ClassSync menggunakan **asyncio** (cooperative multitasking) sebagai model concurrency:

```python
async def handle_client(reader, writer):
    while True:
        msg = await read_message(reader)   # yield ke event loop saat menunggu I/O
        await process_message(msg, writer)  # jalankan logic

async def main():
    tcp_server = await asyncio.start_server(handle_client, HOST, TCP_PORT)
    udp_transport, _ = await loop.create_datagram_endpoint(
        UDPHandler, local_addr=(HOST, UDP_PORT)
    )
    async with tcp_server:
        await tcp_server.serve_forever()
```

Ketika satu coroutine `await`-ing I/O, event loop menjalankan coroutine lain — ini adalah implementasi **cooperative multitasking** yang menghindari overhead thread dan race condition.

### 6.8 I/O Multiplexing

asyncio di Python menggunakan `epoll` (Linux), `kqueue` (macOS), atau `IOCP` (Windows) di bawahnya — mekanisme yang sama dengan `select`/`poll` tapi lebih efisien untuk banyak file descriptor.

Satu event loop dapat memonitor ratusan koneksi TCP dan satu socket UDP secara bersamaan tanpa blocking, yang merupakan inti dari I/O multiplexing.

Untuk keperluan laporan dan demonstrasi konsep, hubungan antara asyncio dan select/poll dijelaskan:
- `select(fd_list, timeout)` → monitor multiple socket dalam satu panggilan
- `asyncio` → abstraksi di atas select/epoll dengan syntax `async/await`

### 6.9 Pengukuran Performa Jaringan

Metrik yang diukur menggunakan `bot_client.py`:

| Metrik | Cara Ukur | Target |
|---|---|---|
| Round-trip latency | `time.time()` sebelum kirim dan saat terima response | < 50ms (localhost) |
| Throughput | Jumlah message per detik yang diproses server | > 500 msg/s |
| Message drop rate | Heartbeat yang tidak ter-acknowledge | < 1% |
| Concurrent client capacity | Jumlah bot yang bisa terhubung stabil | ≥ 50 client |

### 6.10 Pengujian dan Simulasi Beban Server

**Skenario load test:**

```
Skenario 1: Ramp-up test
  - 10 bot join → tunggu stabil → tambah 10 → ... → 50 bot
  - Ukur latency di tiap tahap

Skenario 2: Burst test
  - 50 bot join sekaligus dalam 1 detik
  - Ukur berapa yang berhasil AUTH dan JOIN_CLASS

Skenario 3: Quiz stress test
  - 30 bot dalam kelas
  - Host launch quiz → semua bot submit jawaban dalam waktu bersamaan
  - Ukur latency dari SUBMIT_ANSWER ke LEADERBOARD broadcast
```

**Output load test** berupa grafik latency vs jumlah client yang dimasukkan ke laporan.

### 6.11 Distribusi dan Balancing Beban Server (Bonus)

Sebagai bonus, diimplementasikan **simple load balancer** menggunakan Python:

```
Client → Load Balancer (:8080) → Server Instance A (:8888)
                               → Server Instance B (:8898)
```

Algoritma: **round-robin** — setiap koneksi baru diarahkan bergantian ke instance A atau B.

Ini bukan distributed system — kedua instance berdiri sendiri, tidak berbagi state. Load balancer hanya mendistribusikan koneksi awal. Fokusnya adalah mendemonstrasikan konsep distribusi beban pada lapisan jaringan.

### 6.12 Analisis Latency pada Sistem Client-Server

Laporan akan menyertakan analisis latency berdasarkan data load test:

- **Latency breakdown**: network transit + server processing + broadcast time
- **Bottleneck identification**: apakah bottleneck di parsing, di broadcasting, atau di I/O
- **Grafik**: latency (ms) vs jumlah concurrent client (10, 20, 30, 50)
- **Perbandingan**: latency TCP vs persentase UDP heartbeat loss

---

## 7. Ringkasan Pemetaan ke Rubrik Penilaian

| Aspek | Bobot | Implementasi dalam ClassSync |
|---|---|---|
| Implementasi Pemrograman Jaringan | 30% | asyncio TCP+UDP, custom framing, serialization, protocol design, edge case handling |
| Demo | 20% | Flow lengkap quiz, simulasi disconnect, reconnect, load test 50 bot |
| Stabilitas Sistem | 20% | Reconnect, duplicate login, timeout, malformed packet, heartbeat-based presence |
| Kualitas Kode | 10% | Modular (7 module server), separation of concerns, async code yang readable |
| Ide dan Keaslian | 10% | Hybrid TCP+UDP, speed bonus, anti-cheat timestamp, server-authoritative design |
| Dokumentasi | 10% | Protocol spec, README, laporan dengan grafik latency, komentar kode |

---

## 8. Kalimat Deskripsi untuk Portofolio

> **ClassSync** adalah sistem kelas interaktif berbasis jaringan yang dibangun dari raw socket Python menggunakan arsitektur client-server dengan **custom application-layer protocol**. Server mengimplementasikan **I/O multiplexing via asyncio** (single event loop, tanpa thread-per-client) untuk menangani 50+ concurrent clients. Komunikasi menggunakan **hybrid TCP/UDP** — TCP dengan 4-byte length-prefix framing untuk data kritis (quiz, leaderboard, slide sync), dan UDP untuk heartbeat serta presence tracking. Server meng-enforce seluruh rule aplikasi: timer soal, duplicate login detection, reconnect via session token, dan validasi malformed packet. Dilengkapi **load testing** dengan analisis latency pada 10–50 concurrent bot clients.
