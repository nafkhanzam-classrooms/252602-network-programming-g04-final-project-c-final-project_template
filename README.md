[![Review Assignment Due Date](https://classroom.github.com/assets/deadline-readme-button-22041afd0340ce965d47ae6ef1cefeee28c7c493a6346c4f15d667ab976d596c.svg)](https://classroom.github.com/a/90Mprfp5)
# ClassSync — Network Programming Final Project [G04]

## Anggota Kelompok
| Nama           | NRP        | Kelas     |
| ---            | ---        | ----------|
|                |            |           |
|                |            |           |

## Link Youtube (Unlisted)
```

```

## Deskripsi Singkat
**ClassSync** adalah Sistem Kelas Interaktif berbasis terminal menggunakan Python
`asyncio` dengan **custom application-layer protocol** di atas **TCP** (kontrol: auth,
kelas, slide, kuis) dan **UDP** (heartbeat/presence). Host membuat kelas, participant
bergabung memakai class code, host meluncurkan kuis, participant menjawab, lalu skor &
leaderboard disiarkan secara real-time.

## Requirements
- **Python 3.11+** (memakai `loop.sock_sendto` untuk heartbeat UDP)
- **rich** (UI terminal client)

## Setup
```bash
pip install -r requirements.txt   # rich, pytest
```

## Cara Menjalankan

### 1. Server
```bash
python -m server.main
```
TCP listen di port **8888**, UDP di port **8889**.

### 2. Client — Host
```bash
python -m client.main
```
- Pilih **[1] Host**
- Login `host` / `host123`
- **Catat CLASS CODE** yang ditampilkan (dibutuhkan participant & load test)
- Menu host: next/prev slide, launch quiz, show leaderboard, exit

### 3. Client — Participant
```bash
python -m client.main
```
- Pilih **[2] Participant**
- Login `alice` / `alice123` (atau `bob` / `bob123`)
- Masukkan **CLASS CODE** dari host
- Otomatis menerima slide update, kuis, dan leaderboard

### 4. Load Test
```bash
python load_test/bot_client.py --bots 30 --class-code <CLASS_CODE> --duration 60
```
Menjalankan 30 bot concurrent yang auth, join, heartbeat, dan menjawab kuis acak,
lalu mencetak ringkasan metrik beban.

## Akun Demo
| Username        | Password    |
| ---             | ---         |
| host            | host123     |
| alice           | alice123    |
| bob             | bob123      |
| bot_0 .. bot_99 | botpass123  |

## Fitur Utama
- **TCP framing** 4-byte big-endian length prefix + payload JSON
- **UDP heartbeat** (presence keep-alive)
- **Duplicate login protection** (`DUPLICATE_LOGIN`, kode 4002)
- **Create / Join class**
- **Slide sync** (broadcast `SLIDE_UPDATE`)
- **Quiz launch** (host-only)
- **Submit answer** (dengan speed bonus)
- **Scoring + leaderboard**
- **Load test** (bot client asyncio)

## Catatan Demo
- Jalankan **server dulu** sebelum client / load test.
- **Class code bersifat in-memory** — semua state (kelas, skor) ter-reset saat server
  restart; buat kelas baru setelah restart.
- Untuk **menguji KICK**: hentikan heartbeat/putuskan client dan tunggu **±8 detik**
  (heartbeat timeout server). Saat normal, client/bot mengirim heartbeat tiap 1 detik
  sehingga tidak ter-kick.
