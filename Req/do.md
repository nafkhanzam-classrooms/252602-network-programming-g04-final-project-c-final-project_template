# Rencana Pengerjaan Anggota 1 — Server Core & Protocol

## 1. Identitas Bagian

**Project:** ClassSync — Sistem Kelas Interaktif Berbasis Jaringan dengan Hybrid TCP/UDP Protocol
**Role:** Anggota 1 — Server Core & Protocol
**Fokus Utama:** Implementasi inti server jaringan, desain protokol TCP, framing message, logging, dan dokumentasi protokol.
**Konsep yang harus terlihat:** `asyncio`, TCP socket programming, UDP server initialization, TCP framing, JSON serialization, I/O multiplexing, error handling jaringan.

---

## 2. Scope Pekerjaan Anggota 1

Bagian ini bertanggung jawab terhadap file berikut:

```text
server/
├── main.py
├── tcp_handler.py
├── protocol.py
└── logger.py

docs/
└── protocol_spec.md
```

Batas tanggung jawab Anggota 1:

1. Membuat server dapat berjalan dengan `asyncio event loop`.
2. Menginisiasi TCP server pada port `8888`.
3. Menginisiasi UDP server pada port `8889`.
4. Membuat protokol TCP berbasis JSON + 4-byte length prefix.
5. Membuat mekanisme encode/decode message.
6. Membuat error code standar.
7. Membuat handler awal untuk message:

   * `AUTH`
   * `JOIN_CLASS`
   * `LEAVE_CLASS`
   * `SLIDE_CMD`
8. Membuat server logging.
9. Membuat dokumentasi protokol untuk laporan dan README.

Bagian yang tidak menjadi fokus utama Anggota 1, tetapi harus disiapkan interface-nya:

1. Logic detail session, class, participant, score, dan reconnect.
2. Logic quiz, leaderboard, streak, dan speed bonus.
3. Logic detail heartbeat dan timeout.
4. Load testing bot client.

Bagian-bagian tersebut akan dikerjakan oleh anggota lain, tetapi file Anggota 1 harus sudah menyediakan jalur integrasi yang rapi.

---

## 3. Target Akhir Bagian Anggota 1

Setelah bagian Anggota 1 selesai, sistem minimal harus mampu:

1. Server dijalankan dari `server/main.py`.
2. TCP server aktif di port `8888`.
3. UDP endpoint aktif di port `8889`.
4. Client dapat mengirim message TCP dengan format framing 4-byte header.
5. Server dapat membaca, decode, validasi, dan memproses message TCP.
6. Server dapat merespons message dengan format protocol yang sama.
7. Server dapat mengembalikan error response ketika packet rusak atau field tidak lengkap.
8. Server mencatat aktivitas ke terminal dan file log.
9. Dokumentasi protokol tersedia di `docs/protocol_spec.md`.

---

# 4. Full Step Pengerjaan

## Step 0 — Setup Struktur Dasar Project

### Tujuan

Menyiapkan struktur folder agar pengerjaan file server tidak bercampur dengan client, load test, atau dokumentasi.

### Output

```text
classsync/
├── server/
│   ├── __init__.py
│   ├── main.py
│   ├── tcp_handler.py
│   ├── protocol.py
│   └── logger.py
│
├── docs/
│   └── protocol_spec.md
│
├── logs/
│   └── server.log
│
└── requirements.txt
```

### Checklist

* [ ] Folder `server/` dibuat.
* [ ] Folder `docs/` dibuat.
* [ ] Folder `logs/` dibuat.
* [ ] File kosong awal dibuat.
* [ ] Import antar-module sudah disiapkan dengan struktur yang konsisten.

---

## Step 1 — Membuat `server/protocol.py`

### Tujuan

Membuat fondasi utama protocol ClassSync. File ini menjadi pusat definisi format message, framing TCP, decoding, encoding, validasi message, dan error code.

### Isi Utama File

```text
server/protocol.py
├── MessageType
├── ErrorCode
├── ProtocolError
├── encode_message()
├── decode_payload()
├── read_message()
├── send_message()
├── send_error()
├── validate_message_type()
└── validate_required_fields()
```

### Komponen yang Dibuat

#### 1. Constant Protocol

* `MAX_PAYLOAD_SIZE`
* `HEADER_SIZE = 4`
* `ENCODING = "utf-8"`

#### 2. Message Type

Message type awal yang harus didefinisikan:

```text
AUTH
AUTH_OK
AUTH_FAIL
JOIN_CLASS
CLASS_JOINED
LEAVE_CLASS
SLIDE_CMD
SLIDE_UPDATE
ERROR
DUPLICATE_LOGIN
KICK
```

Message type pendukung yang disiapkan untuk anggota lain:

```text
CREATE_CLASS
CLASS_CREATED
PARTICIPANT_UPDATE
QUIZ_LAUNCH
QUIZ_START
SUBMIT_ANSWER
ANSWER_PROGRESS
QUIZ_END
LEADERBOARD
HEARTBEAT
PRESENCE
```

#### 3. Error Code

Error code yang harus tersedia:

```text
4001 UNAUTHORIZED
4002 DUPLICATE_LOGIN
4003 CLASS_NOT_FOUND
4004 PERMISSION_DENIED
4005 MALFORMED_PACKET
4006 ANSWER_TOO_LATE
4007 NOT_IN_CLASS
4008 INVALID_MESSAGE_TYPE
4009 PAYLOAD_TOO_LARGE
5000 INTERNAL_SERVER_ERROR
```

#### 4. TCP Framing

Format TCP message:

```text
[4 bytes length header][JSON payload]
```

Contoh logika:

```text
1. Dict Python diubah menjadi JSON.
2. JSON di-encode menjadi bytes.
3. Panjang payload dihitung.
4. Panjang payload dimasukkan ke header 4-byte big-endian.
5. Header + payload dikirim melalui TCP.
```

#### 5. Validasi Packet

Server harus dapat menangani:

* JSON tidak valid.
* Header tidak lengkap.
* Payload terlalu besar.
* Field `type` tidak ada.
* Message type tidak dikenal.
* Required field tidak lengkap.

### Acceptance Criteria

* [ ] `encode_message()` menghasilkan bytes dengan header 4 byte.
* [ ] `read_message()` dapat membaca satu message utuh dari TCP stream.
* [ ] Packet JSON invalid menghasilkan error `4005`.
* [ ] Message tanpa field `type` menghasilkan error `4005`.
* [ ] Message type tidak dikenal menghasilkan error `4008`.
* [ ] Payload terlalu besar menghasilkan error `4009`.

---

## Step 2 — Membuat `server/logger.py`

### Tujuan

Membuat sistem logging server agar semua aktivitas jaringan dapat ditelusuri saat debugging, pengujian, dan demo.

### Isi Utama File

```text
server/logger.py
├── setup_logger()
├── get_logger()
└── log_event()
```

### Format Log

Format log yang digunakan:

```text
[2026-06-01 10:15:23] [INFO] TCP client connected: 127.0.0.1:50122
[2026-06-01 10:15:25] [INFO] AUTH success username=alice
[2026-06-01 10:15:30] [WARNING] Malformed packet from 127.0.0.1
[2026-06-01 10:15:45] [ERROR] Connection reset by client username=bob
```

### Output Log

Log harus muncul di:

1. Terminal atau stdout.
2. File:

```text
logs/server.log
```

### Acceptance Criteria

* [ ] Logger bisa dipanggil dari `main.py`.
* [ ] Logger bisa dipanggil dari `tcp_handler.py`.
* [ ] Log tampil di terminal.
* [ ] Log tersimpan ke `logs/server.log`.
* [ ] Format timestamp dan level log konsisten.

---

## Step 3 — Membuat Kerangka `server/tcp_handler.py`

### Tujuan

Membuat TCP connection handler yang akan menerima koneksi client, membaca message dengan protocol framing, memproses message berdasarkan `type`, lalu mengirim response.

### Isi Utama File

```text
server/tcp_handler.py
├── TCPHandler
│   ├── handle_client()
│   ├── dispatch_message()
│   ├── handle_auth()
│   ├── handle_join_class()
│   ├── handle_leave_class()
│   ├── handle_slide_cmd()
│   └── close_client()
```

### Message yang Ditangani di Tahap Ini

#### 1. `AUTH`

Fungsi:

* Menerima username dan password.
* Memvalidasi field wajib.
* Meneruskan proses autentikasi ke `session_manager`.
* Mengirim `AUTH_OK` atau `AUTH_FAIL`.

Required field:

```text
username
password
```

Response sukses:

```json
{
  "type": "AUTH_OK",
  "session_token": "tok_xxx",
  "username": "alice",
  "role": "participant"
}
```

Response gagal:

```json
{
  "type": "AUTH_FAIL",
  "reason": "Invalid username or password"
}
```

---

#### 2. `JOIN_CLASS`

Fungsi:

* Menerima class code dari participant.
* Memvalidasi apakah client sudah login.
* Meneruskan join class ke `session_manager`.
* Mengirim state kelas terkini jika berhasil.

Required field:

```text
class_code
```

Response sukses:

```json
{
  "type": "CLASS_JOINED",
  "class_code": "ITS-4829",
  "slide_index": 0,
  "participants": ["alice", "bob"]
}
```

Response gagal:

```json
{
  "type": "ERROR",
  "code": 4003,
  "message": "Class not found"
}
```

---

#### 3. `LEAVE_CLASS`

Fungsi:

* Mengeluarkan client dari class.
* Membersihkan state client.
* Mengirim konfirmasi leave.
* Menyiapkan broadcast participant update untuk anggota lain.

Response:

```json
{
  "type": "LEAVE_CLASS",
  "status": "ok"
}
```

---

#### 4. `SLIDE_CMD`

Fungsi:

* Menerima perintah slide dari host.
* Memastikan hanya host yang dapat menjalankan perintah.
* Menolak command dari participant biasa.
* Meneruskan update slide ke `session_manager`.
* Menyiapkan broadcast `SLIDE_UPDATE`.

Required field:

```text
direction
```

Nilai valid:

```text
next
prev
```

Response broadcast:

```json
{
  "type": "SLIDE_UPDATE",
  "slide_index": 2
}
```

Error jika bukan host:

```json
{
  "type": "ERROR",
  "code": 4004,
  "message": "Permission denied: host only"
}
```

### Acceptance Criteria

* [ ] Server menerima banyak koneksi TCP secara concurrent.
* [ ] Setiap client ditangani oleh coroutine terpisah.
* [ ] `AUTH` dapat diproses.
* [ ] `JOIN_CLASS` dapat diproses.
* [ ] `LEAVE_CLASS` dapat diproses.
* [ ] `SLIDE_CMD` dapat diproses.
* [ ] Packet rusak tidak membuat server crash.
* [ ] Client disconnect tidak membuat server mati.
* [ ] Semua aktivitas tercatat di log.

---

## Step 4 — Membuat Interface Integrasi dengan `session_manager`

### Tujuan

Karena detail `session_manager.py` akan dikerjakan oleh bagian lain, Anggota 1 perlu menyiapkan kontrak method yang akan dipanggil oleh `tcp_handler.py`.

### Interface yang Dibutuhkan

```text
session_manager.authenticate(username, password, writer)
session_manager.join_class(session_token, class_code)
session_manager.leave_class(session_token)
session_manager.handle_slide_command(session_token, direction)
session_manager.disconnect_client(session_token)
session_manager.get_client_by_writer(writer)
session_manager.broadcast_to_class(class_code, message)
```

### Data yang Diharapkan dari `session_manager`

#### Auth Result

```python
{
    "success": True,
    "username": "alice",
    "role": "participant",
    "session_token": "tok_abc123"
}
```

#### Join Class Result

```python
{
    "success": True,
    "class_code": "ITS-4829",
    "slide_index": 0,
    "participants": ["alice", "bob"]
}
```

#### Slide Command Result

```python
{
    "success": True,
    "class_code": "ITS-4829",
    "slide_index": 2
}
```

### Acceptance Criteria

* [ ] `tcp_handler.py` tidak menyimpan terlalu banyak logic state.
* [ ] Logic state diarahkan ke `session_manager`.
* [ ] Handler tetap bisa dites menggunakan fake/mock session manager.
* [ ] Kontrak method jelas agar anggota lain bisa integrasi tanpa bingung.

---

## Step 5 — Membuat `server/main.py`

### Tujuan

Membuat entry point server yang menjalankan TCP dan UDP server dalam satu `asyncio event loop`.

### Isi Utama File

```text
server/main.py
├── HOST
├── TCP_PORT
├── UDP_PORT
├── start_tcp_server()
├── start_udp_server()
├── main()
└── graceful_shutdown()
```

### Port yang Digunakan

```text
TCP : 8888
UDP : 8889
```

### Fungsi Utama

#### 1. Setup logger

Logger harus aktif sejak server pertama kali dijalankan.

#### 2. Setup session manager

`session_manager` akan menjadi state pusat server.

#### 3. Start TCP server

Menggunakan:

```python
asyncio.start_server()
```

#### 4. Start UDP server

Menggunakan:

```python
loop.create_datagram_endpoint()
```

#### 5. Run forever

Server tetap berjalan sampai dihentikan secara manual.

#### 6. Graceful shutdown

Ketika server dihentikan, server harus:

* Menutup TCP server.
* Menutup UDP transport.
* Menulis log shutdown.
* Membersihkan resource.

### Acceptance Criteria

* [ ] `python -m server.main` dapat menjalankan server.
* [ ] TCP server listen di port `8888`.
* [ ] UDP endpoint listen di port `8889`.
* [ ] Server menampilkan log startup.
* [ ] Server dapat dihentikan dengan `Ctrl+C` tanpa traceback besar.
* [ ] Semua server berjalan dalam satu event loop.

---

## Step 6 — Membuat UDP Bootstrap Minimal

### Tujuan

Walaupun detail heartbeat akan dikerjakan lebih lanjut, Anggota 1 perlu memastikan UDP server sudah bisa diinisiasi dari `main.py`.

### Minimal Behavior

UDP server minimal harus bisa:

1. Menerima datagram JSON.
2. Decode JSON.
3. Mengenali message `HEARTBEAT`.
4. Mencatat heartbeat ke log.
5. Menolak packet UDP yang malformed tanpa crash.

### Catatan

File detail yang ideal:

```text
server/udp_handler.py
```

Namun untuk scope Anggota 1, minimal `main.py` sudah menyiapkan inisiasi UDP endpoint dan kontrak integrasi dengan handler UDP.

### Acceptance Criteria

* [ ] UDP port `8889` aktif.
* [ ] Packet UDP malformed tidak membuat server crash.
* [ ] Datagram valid dapat dicatat di log.
* [ ] Integrasi UDP siap dilanjutkan oleh bagian session/heartbeat.

---

## Step 7 — Error Handling dan Defensive Networking

### Tujuan

Membuat server tahan terhadap kondisi jaringan yang tidak ideal.

### Kondisi yang Harus Ditangani

#### 1. Client disconnect normal

Contoh:

```text
Client menutup koneksi dengan benar.
```

Server harus:

* Menulis log disconnect.
* Membersihkan writer.
* Tidak crash.

#### 2. Client force close

Contoh:

```text
Client dihentikan dengan Ctrl+C.
```

Server harus:

* Menangkap `ConnectionResetError`.
* Membersihkan state client.
* Tidak crash.

#### 3. Packet rusak

Contoh:

```text
Header tidak lengkap.
JSON tidak valid.
Field type tidak ada.
```

Server harus:

* Mengirim error response jika koneksi masih valid.
* Menulis log warning.
* Lanjut menerima message berikutnya atau menutup koneksi sesuai tingkat error.

#### 4. Payload terlalu besar

Server harus:

* Menolak packet.
* Mengirim error `4009`.
* Menutup koneksi jika perlu.

#### 5. Unauthorized request

Contoh:

```text
Client mengirim JOIN_CLASS sebelum AUTH.
```

Server harus:

* Mengirim error `4001`.
* Tidak memproses request.

#### 6. Permission denied

Contoh:

```text
Participant mengirim SLIDE_CMD.
```

Server harus:

* Mengirim error `4004`.
* Tidak mengubah slide state.

### Acceptance Criteria

* [ ] Server tidak mati ketika menerima input salah.
* [ ] Semua error dikembalikan dalam format protocol.
* [ ] Error tercatat di log.
* [ ] Handling tidak merusak koneksi client lain.

---

## Step 8 — Manual Testing untuk Bagian Anggota 1

### Tujuan

Memastikan bagian server core dan protocol berjalan sebelum digabung dengan client UI dan quiz engine.

### Test 1 — Server Startup

Command:

```bash
python -m server.main
```

Ekspektasi:

```text
ClassSync server starting...
TCP server listening on 0.0.0.0:8888
UDP server listening on 0.0.0.0:8889
```

---

### Test 2 — Protocol Encode/Decode

Tujuan:

* Memastikan `encode_message()` menghasilkan packet valid.
* Memastikan `read_message()` dapat membaca kembali packet tersebut.

Ekspektasi:

```text
Header 4 byte terbaca.
Payload JSON valid.
Message type sama dengan input.
```

---

### Test 3 — AUTH Valid

Input:

```json
{
  "type": "AUTH",
  "username": "alice",
  "password": "123"
}
```

Ekspektasi:

```json
{
  "type": "AUTH_OK",
  "session_token": "...",
  "username": "alice"
}
```

---

### Test 4 — AUTH Missing Field

Input:

```json
{
  "type": "AUTH",
  "username": "alice"
}
```

Ekspektasi:

```json
{
  "type": "ERROR",
  "code": 4005,
  "message": "Malformed packet: missing required field 'password'"
}
```

---

### Test 5 — JOIN_CLASS Sebelum AUTH

Input:

```json
{
  "type": "JOIN_CLASS",
  "class_code": "ITS-4829"
}
```

Ekspektasi:

```json
{
  "type": "ERROR",
  "code": 4001,
  "message": "Unauthorized"
}
```

---

### Test 6 — SLIDE_CMD oleh Participant

Input:

```json
{
  "type": "SLIDE_CMD",
  "direction": "next"
}
```

Ekspektasi:

```json
{
  "type": "ERROR",
  "code": 4004,
  "message": "Permission denied: host only"
}
```

---

### Test 7 — Malformed Packet

Input:

```text
bytes random atau JSON tidak lengkap
```

Ekspektasi:

```json
{
  "type": "ERROR",
  "code": 4005,
  "message": "Malformed packet"
}
```

---

## Step 9 — Membuat `docs/protocol_spec.md`

### Tujuan

Menyusun dokumentasi protokol aplikasi yang bisa langsung dipakai untuk laporan, README, dan penjelasan demo.

### Struktur Dokumen

```text
# ClassSync Protocol Specification

## 1. Overview
## 2. Transport Layer Design
## 3. TCP Message Framing
## 4. UDP Datagram Format
## 5. Message Type Catalog
## 6. Error Code
## 7. Communication Flow
## 8. Protocol Design Rationale
## 9. Failure Handling
## 10. Example Messages
```

### Isi Wajib

#### 1. Overview

Menjelaskan bahwa ClassSync menggunakan custom application-layer protocol di atas TCP dan UDP.

#### 2. Transport Layer Design

Menjelaskan:

* TCP untuk message kritis.
* UDP untuk heartbeat dan presence.
* Alasan teknis pemilihan masing-masing protokol.

#### 3. TCP Message Framing

Menjelaskan format:

```text
[4-byte length header][JSON payload]
```

#### 4. UDP Datagram Format

Menjelaskan bahwa UDP langsung membawa JSON tanpa header tambahan.

#### 5. Message Catalog

Mencantumkan seluruh message:

* Client to Server TCP
* Server to Client TCP
* Client to Server UDP
* Server to Client UDP

#### 6. Error Code

Mencantumkan error code `4001` sampai `5000`.

#### 7. Communication Flow

Minimal memuat flow:

* AUTH
* JOIN_CLASS
* SLIDE_CMD
* DISCONNECT
* MALFORMED_PACKET

#### 8. Rationale

Menjelaskan alasan:

* Mengapa tidak memakai framework jaringan.
* Mengapa memakai JSON.
* Mengapa memakai 4-byte framing.
* Mengapa memakai asyncio.
* Mengapa TCP dan UDP dipisah berdasarkan tingkat kritikalitas data.

### Acceptance Criteria

* [ ] Dokumen menjelaskan protokol secara teknis.
* [ ] Dokumen bisa dimasukkan ke laporan bagian “Desain Protokol Aplikasi”.
* [ ] Dokumen bisa dipakai saat demo untuk menjelaskan arsitektur komunikasi.
* [ ] Format message dan error code konsisten dengan `server/protocol.py`.

---

## Step 10 — Integrasi Awal dan Smoke Test

### Tujuan

Memastikan seluruh file Anggota 1 dapat berjalan bersama secara minimal.

### Alur Smoke Test

1. Jalankan server.
2. Kirim message `AUTH`.
3. Kirim message `JOIN_CLASS`.
4. Kirim message `SLIDE_CMD`.
5. Kirim packet salah.
6. Cek response.
7. Cek isi log.

### Output yang Diharapkan

```text
Server tidak crash.
Semua message diproses sesuai type.
Error packet ditangani.
Log tercatat rapi.
```

### Acceptance Criteria

* [ ] `main.py` berhasil menjalankan TCP dan UDP.
* [ ] `tcp_handler.py` berhasil membaca message dari protocol.
* [ ] `protocol.py` berhasil encode/decode.
* [ ] `logger.py` mencatat seluruh event.
* [ ] `protocol_spec.md` selaras dengan implementasi.

---

# 5. Urutan Pengerjaan Bertahap

Urutan pengerjaan yang disarankan:

```text
Tahap 1  → Setup struktur folder dan file
Tahap 2  → Implementasi server/protocol.py
Tahap 3  → Implementasi server/logger.py
Tahap 4  → Implementasi kerangka server/tcp_handler.py
Tahap 5  → Implementasi server/main.py
Tahap 6  → Tambah UDP bootstrap minimal
Tahap 7  → Tambah error handling dan defensive networking
Tahap 8  → Manual testing protocol dan TCP handler
Tahap 9  → Buat docs/protocol_spec.md
Tahap 10 → Integrasi awal dengan session_manager
```

Prioritas utama:

```text
protocol.py → logger.py → tcp_handler.py → main.py → protocol_spec.md
```

Alasan prioritas:

1. `protocol.py` harus selesai lebih dulu karena semua komunikasi bergantung pada encode/decode message.
2. `logger.py` diperlukan sebelum debugging TCP handler.
3. `tcp_handler.py` membutuhkan protocol dan logger.
4. `main.py` baru efektif setelah handler siap.
5. `protocol_spec.md` dibuat setelah format final protokol stabil.

---

# 6. Risiko Teknis dan Antisipasi

## Risiko 1 — TCP Stream Fragmentation

### Masalah

Satu kali `recv()` tidak selalu sama dengan satu message.

### Solusi

Gunakan 4-byte length prefix framing.

---

## Risiko 2 — Packet Malformed Membuat Server Crash

### Masalah

Client bisa mengirim JSON rusak atau field tidak lengkap.

### Solusi

Semua parsing dibungkus error handling dan dikembalikan sebagai `ERROR 4005`.

---

## Risiko 3 — Handler Terlalu Banyak Menyimpan State

### Masalah

`tcp_handler.py` bisa menjadi terlalu berat jika menyimpan semua state class dan user.

### Solusi

`tcp_handler.py` hanya menerima, validasi awal, dispatch, dan memanggil `session_manager`.

---

## Risiko 4 — Integrasi dengan Anggota Lain Tidak Sinkron

### Masalah

Nama method, return format, dan message type bisa berbeda.

### Solusi

Buat kontrak integrasi sejak awal dan tulis di dokumentasi.

---

## Risiko 5 — Server Tidak Bisa Shutdown Rapi

### Masalah

`Ctrl+C` menghasilkan traceback panjang.

### Solusi

Tambahkan graceful shutdown di `main.py`.

---

# 7. Definisi Selesai untuk Bagian Anggota 1

Bagian Anggota 1 dianggap selesai apabila:

* [ ] `server/protocol.py` sudah lengkap untuk framing, encoding, decoding, dan error code.
* [ ] `server/logger.py` sudah mencatat log ke terminal dan file.
* [ ] `server/tcp_handler.py` sudah bisa handle `AUTH`, `JOIN_CLASS`, `LEAVE_CLASS`, dan `SLIDE_CMD`.
* [ ] `server/main.py` sudah bisa menjalankan TCP dan UDP server dalam satu asyncio event loop.
* [ ] Packet malformed tidak membuat server crash.
* [ ] Unauthorized dan permission denied ditangani dengan error code.
* [ ] Kontrak integrasi dengan `session_manager` jelas.
* [ ] `docs/protocol_spec.md` selesai sebagai dokumentasi protokol.
* [ ] Smoke test awal berhasil dijalankan.
* [ ] File siap digabung dengan bagian quiz engine, session manager, client, dan load test.

---

# 8. Step Pengerjaan Pertama yang Akan Dikerjakan Setelah Rencana Ini

Tahap pertama yang dikerjakan adalah:

```text
Step 1 — Setup struktur project dan implementasi awal server/protocol.py
```

Fokusnya:

1. Membuat struktur folder.
2. Membuat constant protocol.
3. Membuat daftar message type.
4. Membuat daftar error code.
5. Membuat `encode_message()`.
6. Membuat `read_message()`.
7. Membuat `send_message()`.
8. Membuat `send_error()`.
9. Membuat validasi field wajib.
10. Membuat handling malformed packet.
