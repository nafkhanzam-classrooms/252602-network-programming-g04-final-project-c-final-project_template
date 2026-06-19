# ClassSync — Web Gateway (UI Browser)

UI web minimalist untuk ClassSync **tanpa mengubah** core server socket. Gateway
ini hanyalah "klien biasa": untuk tiap tab browser ia membuka **koneksi TCP
sungguhan** ke server ClassSync (port 8888) dan mengirim **heartbeat UDP**
(port 8889), lalu meneruskan event server ke browser lewat **WebSocket**.

```
Browser UI  <--WebSocket-->  Web Gateway  <--TCP 8888 / UDP 8889-->  ClassSync Server
```

- Core TCP/UDP server (`server/`) **tidak disentuh**.
- Client terminal (`client/`) & `load_test/` tetap berfungsi seperti biasa.
- **Tanpa dependency baru** — gateway memakai `asyncio` + stdlib saja
  (WebSocket di-handshake/parse sendiri di `web_gateway/ws.py`). Jadi
  `requirements.txt` tidak berubah.

## Cara Menjalankan (1 laptop, localhost)

Butuh **3 hal** berjalan: server ClassSync, web gateway, lalu buka browser.

### 1. Jalankan server ClassSync (seperti biasa)
```bash
python -m server.main
```
TCP **8888**, UDP **8889**.

### 2. Jalankan web gateway (terminal terpisah)
```bash
python -m web_gateway.gateway
```
atau lewat skrip pendek:
```bash
python run_gateway.py
```
Gateway listen di **http://127.0.0.1:8000**.

### 3. Buka browser
Buka **http://127.0.0.1:8000**.

- **Host:** pilih role *Host*, login `host` / `host123`, klik **Create Class**,
  catat **class code**, lalu pakai **Next/Prev** slide & **Launch Quiz**.
- **Participant:** buka **tab/jendela browser lain**, pilih role *Participant*,
  login (`alice`/`alice123`, `bob`/`bob123`, `bot_0`/`botpass123`, …), masukkan
  **class code**, lalu jawab quiz. Bisa ≥ 4 tab participant sekaligus.

> Akun demo sama dengan client terminal (lihat README utama). State in-memory:
> class code & skor ter-reset saat server restart.

## Yang Tampil di UI
Status koneksi · username · role · class code · **slide image + nomor slide** ·
daftar participant · tombol next/prev (host) · **upload slide (host)** ·
pertanyaan + pilihan ganda (participant) · progress jawaban (host, mis. **2/4**
— host tidak ikut dihitung) · leaderboard.

## Slide Deck Lokal (tanpa database)

Host bisa meng-upload beberapa gambar slide; participant melihat gambar yang
sama, dan saat host menekan **Next/Prev** semua tab berpindah ke slide yang
sama (memakai `slide_index` yang sudah ada lewat TCP — tidak ada sistem slide
kedua).

- **Format didukung:** `.png`, `.jpg`, `.jpeg`, `.webp`.
- **Penyimpanan:** file disimpan lokal di
  `web_gateway/uploads/slides/<class_code>/` beserta `manifest.json` (urutan
  slide). **Tidak ada database.** Re-upload mengganti deck kelas tsb.
- **Default slides:** bila host belum upload, UI memakai placeholder
  `web_gateway/static/default_slides/slide_1..3.png`.
- **Keamanan upload:** validasi ekstensi + *magic bytes*, nama file
  di-generate aman (`slide_001.png` — nama asli client tak dipakai sebagai
  path), `class_code` di-sanitasi (anti path-traversal), batas ukuran 8MB/file
  & 40MB/upload.

### Menyiapkan slide dari PowerPoint (PPT/PPTX)

PPT/PPTX **tidak** dikonversi otomatis (menghindari dependency berat yang rawan
gagal saat demo). Export dulu jadi gambar, lalu upload gambarnya:

- **PowerPoint:** *File → Export / Save As* → pilih **PNG** atau **JPEG** →
  saat ditanya, pilih **"All Slides"**. Tiap slide jadi satu gambar.
- **Google Slides:** *File → Download → PNG (.png)* per slide, atau download
  **PDF** lalu export tiap halaman PDF ke PNG.
- **LibreOffice Impress:** *File → Export* → PNG/JPEG per slide.

Setelah punya `slide_1.png, slide_2.png, …`, di UI host: pilih semua gambar di
**Upload slide images** (urutan = urutan file) lalu klik **Upload Slides**.

## Catatan
- Jalankan **server dulu**, baru gateway. Jika server belum jalan, UI akan
  menampilkan pesan "Tidak bisa terhubung ke server ClassSync".
- Daftar participant ditampilkan dari respons `CLASS_CREATED`/`CLASS_JOINED`
  (server core belum mem-push `PARTICIPANT_UPDATE`); tekan **Refresh** pada
  leaderboard untuk melihat peserta yang sudah berskor.
- Port web (`8000`), TCP (`8888`), UDP (`8889`) dapat diubah di
  `web_gateway/gateway.py`.
