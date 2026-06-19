# ClassSync Protocol Specification

**Versi:** v1.0
**Transport:** TCP port **8888** (kontrol & state) · UDP port **8889** (heartbeat & presence)
**Encoding payload:** JSON UTF-8

---

## Section 1: Overview

**ClassSync** adalah *Sistem Kelas Interaktif* berbasis raw socket Python (`asyncio`)
yang memakai **custom application-layer protocol** di atas TCP dan UDP. Protokol ini
mendefinisikan bagaimana client (host/peserta) dan server bertukar pesan untuk
autentikasi, bergabung ke kelas, mengendalikan slide, menjalankan kuis, dan memantau
kehadiran peserta secara real-time.

- **Nama protokol:** ClassSync Application Protocol
- **Versi:** v1.0
- **Tujuan:** menyediakan kanal komunikasi yang andal untuk aksi kritis (AUTH, JOIN,
  SLIDE, kuis) dan kanal ringan untuk sinyal periodik (heartbeat/presence).
- **Scope:** mencakup framing TCP, format datagram UDP, katalog message dua arah,
  kode error, alur komunikasi, dan strategi penanganan kegagalan. Tidak mencakup logika
  state internal (session/class/quiz engine) yang berada di modul lain.

Protokol dirancang **dari scratch** karena kebutuhan ClassSync bersifat *message-based*
sementara TCP hanyalah *byte stream* tanpa batas pesan — sehingga dibutuhkan skema
framing eksplisit (length-prefix) yang tidak disediakan TCP secara bawaan. Selain itu,
ClassSync mencampur dua karakter trafik yang berbeda (aksi kritis vs sinyal periodik
yang boleh hilang), sehingga satu protokol kustom yang menjembatani TCP dan UDP lebih
tepat daripada protokol generik yang ada.

---

## Section 2: Transport Layer Design

ClassSync memilih transport per **kategori message** berdasarkan trade-off antara
*reliability* dan *overhead*.

| Kategori message | Contoh type | Transport | Alasan teknis |
|---|---|---|---|
| Autentikasi | `AUTH` → `AUTH_OK`/`AUTH_FAIL` | **TCP** | Wajib sampai & berurutan; kegagalan harus terdeteksi pasti. |
| Manajemen kelas | `JOIN_CLASS`, `LEAVE_CLASS`, `CREATE_CLASS` | **TCP** | Mengubah state server; tidak boleh hilang atau tertukar urutan. |
| Kontrol slide | `SLIDE_CMD` → `SLIDE_UPDATE` | **TCP** | Slide index harus konsisten di semua peserta; kehilangan paket merusak sinkronisasi. |
| Kuis | `QUIZ_LAUNCH`, `QUIZ_START`, `SUBMIT_ANSWER`, `ANSWER_PROGRESS`, `QUIZ_END`, `LEADERBOARD` | **TCP** | Jawaban & skor bersifat *exactly-once*; kehilangan jawaban = nilai salah. |
| Notifikasi sesi | `PARTICIPANT_UPDATE`, `DUPLICATE_LOGIN`, `KICK`, `ERROR` | **TCP** | Harus sampai utuh ke client yang tepat. |
| Heartbeat / presence | `HEARTBEAT`, `PRESENCE` | **UDP** | Dikirim berkala & cepat; cukup yang terbaru, kehilangan satu paket tidak fatal. |

**Mengapa heartbeat cocok di UDP.** Heartbeat dikirim periodik dan hanya bertujuan
memberi tahu "saya masih hidup". Yang relevan hanyalah heartbeat **terbaru** — jika satu
datagram hilang, datagram berikutnya beberapa detik kemudian sudah menggantikannya.
Memakai TCP untuk ini justru menambah overhead (handshake, ACK, retransmit, head-of-line
blocking) tanpa manfaat, sementara sifat *connectionless* dan *fire-and-forget* UDP
sangat pas. UDP juga memungkinkan server mendeteksi *ketiadaan* heartbeat sebagai sinyal
disconnect.

**Mengapa quiz answer harus di TCP.** Jawaban kuis bersifat kritis dan tidak boleh
hilang: satu `SUBMIT_ANSWER` yang menguap berarti peserta kehilangan poin secara tidak
adil, dan urutan kedatangan (untuk skor berbasis kecepatan) bisa kacau. TCP menjamin
*reliable, in-order delivery* sehingga setiap jawaban dijamin sampai tepat satu kali dan
dievaluasi terhadap timer (lihat error `ANSWER_TOO_LATE` 4006).

---

## Section 3: TCP Framing

### Masalah: TCP adalah stream, bukan message

TCP tidak mengenal batas pesan. Satu `recv()` bisa mengembalikan **setengah** message,
**satu** message utuh, atau **beberapa** message yang menempel (fenomena
*fragmentation* / *coalescing*). Tanpa penanda batas, penerima tidak tahu di mana satu
message berakhir dan yang berikutnya dimulai.

### Solusi: length-prefix 4-byte big-endian

Setiap message TCP dibingkai dengan header **4 byte** berisi panjang payload sebagai
`uint32` big-endian (`struct` format `">I"`), diikuti payload JSON UTF-8 sepanjang nilai
itu. Konstanta di `protocol.py`: `HEADER_SIZE = 4`, `ENCODING = "utf-8"`,
`MAX_PAYLOAD_SIZE = 1 MiB` (1.048.576 byte).

```
 0               1               2               3               4
 +---------------+---------------+---------------+---------------+
 |                  LENGTH (uint32, big-endian)                  |   <- 4-byte header
 +---------------+---------------+---------------+---------------+
 |                                                               |
 |        PAYLOAD: JSON UTF-8, tepat LENGTH byte                 |   <- N byte
 |        contoh: {"type":"AUTH","username":"...", ...}          |
 |                                                               |
 +---------------------------------------------------------------+

 Total bytes on wire = 4 + LENGTH
 LENGTH dibatasi <= MAX_PAYLOAD_SIZE (1 MiB); jika lebih -> PAYLOAD_TOO_LARGE (4009)
```

### Pseudocode (mencerminkan `protocol.py`)

```text
function encode_message(msg):                      # -> bytes ber-frame
    try:
        payload = utf8( json_dumps(msg) )
    except serialize_error as e:
        raise ProtocolError(INTERNAL_SERVER_ERROR /*5000*/, "Failed to serialize: " + e)

    if length(payload) > MAX_PAYLOAD_SIZE:          # 1 MiB
        raise ProtocolError(PAYLOAD_TOO_LARGE /*4009*/, "Outgoing payload exceeds limit")

    header = pack_uint32_be( length(payload) )      # struct ">I" -> 4 byte
    return header + payload


async function read_message(reader):               # -> message dict tervalidasi
    header = await reader.readexactly(HEADER_SIZE)  # tepat 4 byte
    length = unpack_uint32_be(header)

    if length > MAX_PAYLOAD_SIZE:                   # cek SEBELUM membaca payload
        raise ProtocolError(PAYLOAD_TOO_LARGE /*4009*/, "Declared payload exceeds limit")

    payload = await reader.readexactly(length)      # tepat `length` byte
    return decode_payload(payload)                  # validasi JSON + field 'type'


function decode_payload(payload):
    try:
        msg = json_loads( utf8_decode(payload) )
    except json_error or unicode_error as e:
        raise ProtocolError(MALFORMED_PACKET /*4005*/, "Invalid JSON payload: " + e)
    if not is_object(msg):
        raise ProtocolError(MALFORMED_PACKET /*4005*/, "Payload must be a JSON object")
    if "type" not in msg:
        raise ProtocolError(MALFORMED_PACKET /*4005*/, "Missing required field 'type'")
    return msg
```

Penggunaan `readexactly` memastikan handler selalu membaca **persis** jumlah byte yang
membentuk satu message utuh, sehingga kebal terhadap fragmentation/coalescing. Cek
`length > MAX_PAYLOAD_SIZE` dilakukan **sebelum** membaca payload agar client jahat tidak
bisa memaksa server mengalokasikan memori besar.

---

## Section 4: UDP Format

Berbeda dari TCP, **UDP tidak butuh framing**: setiap datagram sudah merupakan satu unit
utuh — satu `sendto()` = satu message. Payload berisi **JSON UTF-8 langsung tanpa header
panjang**. `decode_datagram()` memvalidasi bahwa data adalah JSON valid, berupa objek,
dan punya field `type`; jika tidak, datagram diabaikan (UDP tidak punya jalur balik error
yang andal).

UDP bersifat *connectionless* dan boleh hilang — dapat diterima untuk heartbeat karena
hanya yang terbaru yang relevan.

**Contoh payload JSON heartbeat (UDP, port 8889):**

```json
{
  "type": "HEARTBEAT",
  "username": "siti"
}
```

**Contoh payload presence (UDP, port 8889):**

```json
{
  "type": "PRESENCE",
  "username": "siti"
}
```

> Datagram di atas dikirim apa adanya (UTF-8) tanpa 4-byte length prefix. Server membaca
> seluruh datagram sebagai satu pesan.

---

## Section 5: Message Catalog (Client → Server)

Semua `type` arah client→server yang terdaftar di `MessageType.ALL` dan **aktif**
di-*dispatch* server core. Field wajib ditegakkan oleh `validate_required_fields()`.

| type | Kapan dikirim | Field wajib | Field opsional |
|---|---|---|---|
| `AUTH` | Saat client pertama tersambung untuk login | `username`, `password` | `session_token` (diabaikan server) |
| `CREATE_CLASS` | Host membuat kelas baru (pemanggil jadi host) | — | `class_code` (kode kelas yang diminta; bila kosong server membuat acak) |
| `JOIN_CLASS` | Setelah AUTH, untuk masuk ke kelas | `class_code` | — |
| `LEAVE_CLASS` | Saat client keluar dari kelas | *(hanya butuh status AUTH)* | — |
| `SLIDE_CMD` | Host menggeser slide | `direction` (`"next"` \| `"prev"`) | — |
| `QUIZ_LAUNCH` | Host meluncurkan kuis | `question`, `choices`, `duration_sec`, `correct_answer` | — |
| `SUBMIT_ANSWER` | Peserta mengirim jawaban kuis | `question_id`, `answer` | — |
| `LEADERBOARD` | Client **meminta** leaderboard kelas (dipakai sebagai request) | *(hanya butuh status AUTH + sudah join)* | — |

> Catatan: tidak ada type `GET_LEADERBOARD` di protokol. Permintaan leaderboard dari
> client dikirim memakai type `LEADERBOARD`; server menanggapinya dengan mem-broadcast
> message `LEADERBOARD` (arah server→client) ke seluruh peserta kelas.
>
> `SLIDE_CMD` menolak `direction` selain `"next"`/`"prev"` dengan `MALFORMED_PACKET`
> (4005) dan menuntut pemanggil berstatus host (`PERMISSION_DENIED` 4004). `QUIZ_LAUNCH`
> juga host-only. `CREATE_CLASS` mengirim field `class_code` (dibaca `handle_create_class`).
>
> **Host bukan peserta kuis.** `SUBMIT_ANSWER` dari host ditolak dengan
> `PERMISSION_DENIED` (4004) — host tidak masuk `ANSWER_PROGRESS.total`, scoring,
> maupun `LEADERBOARD`. Host tetap menerima seluruh broadcast kuis (QUIZ_START,
> ANSWER_PROGRESS, QUIZ_END, LEADERBOARD) agar dapat memantau jalannya kuis.

---

## Section 6: Message Catalog (Server → Client)

Semua `type` arah server→client yang terdaftar di `MessageType.ALL`. Type bertanda
**(reserved)** masih belum diproduksi server core. Sisanya aktif.

| type | Kapan dikirim | Field yang dikirim |
|---|---|---|
| `AUTH_OK` | AUTH berhasil | `session_token`, `username`, `role` |
| `AUTH_FAIL` | AUTH gagal kredensial (username/password salah) | `reason` |
| `DUPLICATE_LOGIN` | AUTH ditolak karena username sudah punya sesi aktif | `code` (4002), `message` |
| `CLASS_CREATED` | `CREATE_CLASS` berhasil | `class_code`, `slide_index`, `participants` |
| `CLASS_JOINED` | `JOIN_CLASS` berhasil | `class_code`, `slide_index`, `participants` |
| `SLIDE_UPDATE` | Broadcast ke peserta setelah host menggeser slide | `slide_index` |
| `LEAVE_CLASS` | Konfirmasi client keluar kelas | `status` (`"ok"`) |
| `QUIZ_START` | Server memulai kuis ke seluruh peserta | `question_id`, `question`, `choices`, `duration_sec`, `server_timestamp` |
| `ANSWER_PROGRESS` | Update jumlah jawaban masuk | `answered`, `total` (jumlah **participant**, host tidak dihitung) |
| `QUIZ_END` | Kuis selesai (timer habis) | `correct_answer`, `answer_stats` (`{username: {answer, score_delta, speed_bonus}}`) |
| `LEADERBOARD` | Peringkat skor (otomatis setelah `QUIZ_END` atau saat diminta) | `rankings` (list `{rank, username, score, streak, last_delta}`) |
| `ERROR` | Request ditolak / packet rusak | `code`, `message` |
| `KICK` | Server mengeluarkan client (heartbeat timeout) — dikirim via TCP | `reason` |
| `PARTICIPANT_UPDATE` *(reserved)* | Daftar peserta kelas berubah | *belum diproduksi server core* |

> Catatan: pada AUTH gagal karena **duplicate login**, server mengirim `DUPLICATE_LOGIN`
> (dengan `code` 4002), **bukan** `AUTH_FAIL`. `AUTH_FAIL` hanya untuk kredensial salah.

---

## Section 7: Error Code Reference

Range **4xxx** = kesalahan sisi client, **5xxx** = kesalahan internal server. Semua kode
didefinisikan di `ErrorCode` (`protocol.py`). Error dikirim sebagai message `ERROR`
melalui `send_error()` dengan field `type`, `code`, dan `message`.

| code | Nama konstanta | Kondisi trigger | Contoh response JSON |
|---|---|---|---|
| 4001 | `UNAUTHORIZED` | Request dikirim sebelum AUTH berhasil | `{"type":"ERROR","code":4001,"message":"Unauthorized"}` |
| 4002 | `DUPLICATE_LOGIN` | Username sudah punya sesi aktif | `{"type":"ERROR","code":4002,"message":"Duplicate login detected"}` |
| 4003 | `CLASS_NOT_FOUND` | Kode kelas tidak ditemukan | `{"type":"ERROR","code":4003,"message":"Class not found"}` |
| 4004 | `PERMISSION_DENIED` | Aksi host dilakukan oleh non-host | `{"type":"ERROR","code":4004,"message":"Permission denied"}` |
| 4005 | `MALFORMED_PACKET` | JSON invalid / bukan objek / field wajib hilang | `{"type":"ERROR","code":4005,"message":"Malformed packet"}` |
| 4006 | `ANSWER_TOO_LATE` | Jawaban dikirim setelah timer kuis habis | `{"type":"ERROR","code":4006,"message":"Answer rejected: timer expired"}` |
| 4007 | `NOT_IN_CLASS` | Aksi butuh status di dalam kelas | `{"type":"ERROR","code":4007,"message":"You are not in a class"}` |
| 4008 | `INVALID_MESSAGE_TYPE` | Field `type` tidak dikenal / belum ditangani core | `{"type":"ERROR","code":4008,"message":"Unknown message type"}` |
| 4009 | `PAYLOAD_TOO_LARGE` | Payload melebihi `MAX_PAYLOAD_SIZE` (1 MiB) | `{"type":"ERROR","code":4009,"message":"Payload too large"}` |
| 5000 | `INTERNAL_SERVER_ERROR` | Kesalahan tak terduga / gagal serialize di server | `{"type":"ERROR","code":5000,"message":"Internal server error"}` |

> `message` dapat berisi pesan default (`DEFAULT_MESSAGES`) atau pesan spesifik yang
> diberikan pemanggil `ProtocolError` / `send_error`.

---

## Section 8: Communication Flow

### 8a. AUTH + JOIN_CLASS (termasuk penolakan duplicate login)

```
   Client A                         Server                         Client B (login kembar)
      |                                |                                |
      |  AUTH {username,password}      |                                |
      |------------------------------->|  authenticate()                |
      |                                |--- ok ---                       |
      |  AUTH_OK {session_token,        |                                |
      |          username, role}        |                                |
      |<-------------------------------|                                |
      |                                |                                |
      |  JOIN_CLASS {class_code}        |                                |
      |------------------------------->|  join_class()                  |
      |  CLASS_JOINED {class_code,      |                                |
      |   slide_index, participants}    |                                |
      |<-------------------------------|                                |
      |                                |                                |
      |                                |  AUTH {username(sama),password} |
      |                                |<-------------------------------|
      |                                |  authenticate() -> duplicate    |
      |                                |  DUPLICATE_LOGIN {code:4002,     |
      |                                |                   message:...}   |
      |                                |------------------------------->|
      |                                |  (sesi lama Client A TIDAK terganggu)
```

### 8b. QUIZ_START → SUBMIT_ANSWER → LEADERBOARD

```
   Host                  Server                  Peserta-1            Peserta-2
    |   QUIZ_LAUNCH {..}   |                         |                    |
    |-------------------->|  start quiz + timer      |                    |
    |                     |   QUIZ_START {..}        |                    |
    |                     |------------------------->|                    |
    |                     |   QUIZ_START {..}        |                    |
    |                     |---------------------------------------------->|
    |                     |                          |  SUBMIT_ANSWER {..}|
    |                     |<-------------------------|                    |
    |                     |  catat jawaban + skor    |                    |
    |   ANSWER_PROGRESS    |                          |                    |
    |<--------------------|                          | SUBMIT_ANSWER {..} |
    |                     |<----------------------------------------------|
    |                     |  (jika timer habis -> ERROR 4006 ANSWER_TOO_LATE)
    |                     |   timer habis -> QUIZ_END                     |
    |   QUIZ_END           |   QUIZ_END               |  QUIZ_END          |
    |<--------------------|------------------------->|------------------->|
    |   LEADERBOARD        |   LEADERBOARD            |  LEADERBOARD       |
    |<--------------------|------------------------->|------------------->|
```

### 8c. Deteksi disconnect via UDP heartbeat miss → KICK

```
   Client                         Server (TCP loop)        Server (UDP :8889 + timeout)
     |  HEARTBEAT {username}  (t0) |                              |
     |---------------------------- UDP --------------------------->|  record_heartbeat()
     |  HEARTBEAT {username}  (t1) |                              |  last_seen = t1
     |---------------------------- UDP --------------------------->|
     |                             |                              |
     X  (client mati / jaringan putus — heartbeat berhenti)       |
     |                             |                              |  now - last_seen > timeout
     |                             |   <-- tandai stale -->        |
     |                             |  KICK {..}  (via TCP)         |
     |<----------------------------|                              |
     |                             |  disconnect_client(token)    |
     |                             |  tutup koneksi TCP            |
```

> Catatan: pada server core saat ini, datagram `HEARTBEAT` dicatat ke log dan
> diteruskan ke `session_manager.record_heartbeat(username, addr)` bila method tersebut
> tersedia. Logika timeout → `KICK` diselesaikan oleh modul session (anggota lain).

---

## Section 9: Failure Handling & Rationale

Server dirancang agar **tidak pernah jatuh karena satu koneksi/datagram bermasalah** —
semua error per-koneksi ditangani lokal.

| Skenario | Penanganan | Kode error |
|---|---|---|
| **Truncated packet** (koneksi putus di tengah header/payload) | `read_message` melempar `asyncio.IncompleteReadError`. Jika `exc.partial` berisi byte → di-log "Truncated packet"; jika kosong → dianggap disconnect bersih. Loop berhenti & koneksi dibersihkan. | *(tidak ada respon — koneksi sudah putus)* |
| **Malformed JSON** (payload bukan JSON valid / bukan objek / tanpa `type`) | `decode_payload` melempar `ProtocolError(MALFORMED_PACKET)`. Handler mengirim `ERROR` lalu `continue` (koneksi tetap hidup). | **4005** `MALFORMED_PACKET` |
| **Payload terlalu besar** (`length` di header > 1 MiB) | `read_message` menolak **sebelum** membaca payload, melempar `ProtocolError(PAYLOAD_TOO_LARGE)`. Handler mengirim `ERROR` lalu **menutup koneksi** karena stream sudah tidak sinkron. | **4009** `PAYLOAD_TOO_LARGE` |
| **Koneksi putus tiba-tiba** (reset peer) | `ConnectionResetError` / `BrokenPipeError` / `ConnectionAbortedError` ditangkap; di-log "Connection reset", `finally` menjalankan `close_client` (lepas state via `disconnect_client`, tutup writer). | *(tidak ada respon)* |
| **UDP packet rusak** (datagram non-JSON / bukan objek / tanpa `type`) | `decode_datagram` melempar `ValueError`; `datagram_received` mencatat warning dan **mengabaikan** datagram (UDP tak punya jalur balik error andal). Server tetap jalan. | *(tidak ada respon — diabaikan)* |
| **Error tak terduga saat dispatch** | Exception umum ditangkap di boundary; di-log `log.exception`, client menerima `ERROR` internal. | **5000** `INTERNAL_SERVER_ERROR` |
| **Request sebelum AUTH** | `_require_auth` melempar `ProtocolError(UNAUTHORIZED)`. | **4001** `UNAUTHORIZED` |
| **Type tidak dikenal / belum ditangani core** | `validate_message_type` atau dispatcher melempar `ProtocolError(INVALID_MESSAGE_TYPE)`. | **4008** `INVALID_MESSAGE_TYPE` |

**Rationale: mengapa `asyncio`, bukan threading/`select` manual.** ClassSync menangani
banyak koneksi yang sebagian besar waktunya *idle* menunggu I/O (menunggu input client,
menunggu heartbeat). Model `asyncio` memungkinkan ribuan koneksi ditangani satu event
loop tanpa overhead memori/konteks-switch per-thread dan tanpa kerumitan locking yang
rawan race condition seperti pada threading; sekaligus jauh lebih ringkas dan mudah
dipelihara dibanding mengelola `select()`/`poll()` manual beserta state machine I/O
non-blocking sendiri. Primitive seperti `StreamReader.readexactly`, `start_server`, dan
`create_datagram_endpoint` memberi abstraksi framing TCP dan endpoint UDP secara langsung
di atas satu loop, sehingga TCP dan UDP berjalan berdampingan di proses yang sama dengan
kode yang lugas dan dapat diuji.

---

## Section 10: Example Messages

### 10.1 — AUTH berhasil

**Request (Client → Server, TCP):**
```json
{
  "type": "AUTH",
  "username": "siti",
  "password": "rahasia123"
}
```

**Response (Server → Client, TCP):**
```json
{
  "type": "AUTH_OK",
  "session_token": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
  "username": "siti",
  "role": "student"
}
```

### 10.2 — DUPLICATE_LOGIN (kode 4002)

**Request (Client → Server, TCP):**
```json
{
  "type": "AUTH",
  "username": "siti",
  "password": "rahasia123"
}
```

**Response (Server → Client, TCP):**
```json
{
  "type": "DUPLICATE_LOGIN",
  "code": 4002,
  "message": "Username already logged in"
}
```

> Username `siti` sudah memiliki sesi aktif. `authenticate()` mengembalikan
> `status="duplicate"`, sehingga handler mengirim `DUPLICATE_LOGIN` (bukan `AUTH_FAIL`).
> Sesi lama tidak terganggu.

### 10.3 — QUIZ_START dari server

**Push (Server → Client, TCP):**
```json
{
  "type": "QUIZ_START",
  "question_id": "6f1c2e7a-...-uuid",
  "question": "Ibukota Indonesia?",
  "choices": ["Jakarta", "Bandung", "Surabaya", "Medan"],
  "duration_sec": 20,
  "server_timestamp": 1718000000.123
}
```

> Di-broadcast `QuizEngine.launch_quiz` ke seluruh peserta kelas. `question_id` adalah
> UUID yang harus disertakan client saat `SUBMIT_ANSWER`.

### 10.4 — SUBMIT_ANSWER valid dan QUIZ_END

**Request (Client → Server, TCP):**
```json
{
  "type": "SUBMIT_ANSWER",
  "question_id": "6f1c2e7a-...-uuid",
  "answer": "Jakarta"
}
```

**Response akhir (Server → Client, TCP) saat kuis selesai (di-broadcast):**
```json
{
  "type": "QUIZ_END",
  "correct_answer": "Jakarta",
  "answer_stats": {
    "siti": {"answer": "Jakarta", "score_delta": 150, "speed_bonus": 50},
    "budi": {"answer": "Bandung", "score_delta": 0, "speed_bonus": 0}
  }
}
```

> Jawaban benar = `100 + speed_bonus`. Jika jawaban tiba setelah timer habis, server
> menolaknya dengan `ERROR` kode **4006** `ANSWER_TOO_LATE`. Setelah `QUIZ_END`, server
> juga mem-broadcast `LEADERBOARD` (`rankings` terurut menurun).

### 10.5 — Malformed packet dan ERROR (kode 4005)

**Request (Client → Server, TCP) — payload bukan JSON valid:**
```text
{ "type": "AUTH", "username": "siti",     <-- JSON terpotong / tidak valid
```

**Response (Server → Client, TCP):**
```json
{
  "type": "ERROR",
  "code": 4005,
  "message": "Malformed packet"
}
```

> `decode_payload` gagal mem-parse JSON dan melempar `ProtocolError(MALFORMED_PACKET)`;
> server mengirim `ERROR` 4005 lalu tetap mempertahankan koneksi (`continue`).
