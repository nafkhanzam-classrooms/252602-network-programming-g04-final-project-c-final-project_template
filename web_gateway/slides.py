"""Slide deck lokal untuk ClassSync (tanpa database).

Menyimpan gambar slide hasil upload host ke folder lokal per kelas:

    web_gateway/uploads/slides/<class_code>/slide_001.png
    web_gateway/uploads/slides/<class_code>/manifest.json   <- urutan slide

Tidak ada DB: ``manifest.json`` adalah satu-satunya "indeks". Modul ini hanya
mengurus penyimpanan & validasi file (lihat keamanan di :func:`save_deck`);
sinkronisasi posisi slide tetap memakai ``slide_index`` lewat protokol TCP yang
sudah ada (SLIDE_CMD / SLIDE_UPDATE).
"""

from __future__ import annotations

import base64
import json
import os
import re
import time
from typing import Any, Dict, List, Optional, Tuple

# Folder akar penyimpanan (web_gateway/uploads/slides).
UPLOAD_ROOT = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "uploads", "slides"
)

#: Ekstensi gambar yang diizinkan (item 5).
ALLOWED_EXT = {".png", ".jpg", ".jpeg", ".webp"}

#: Ekstensi presentasi yang TIDAK didukung langsung (item 6) — pesan jelas.
PRESENTATION_EXT = {".ppt", ".pptx", ".pdf", ".key", ".odp"}

#: Batas ukuran (item 14). Wajar untuk demo 1 laptop.
MAX_IMAGE_BYTES = 8 * 1024 * 1024      # 8 MB / gambar
MAX_TOTAL_BYTES = 40 * 1024 * 1024     # 40 MB / upload

#: class_code aman: huruf/angka/dash/underscore saja (cegah path traversal).
_CLASS_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")

#: Magic bytes per format untuk memastikan isi benar-benar gambar.
_PNG_SIG = b"\x89PNG\r\n\x1a\n"
_JPG_SIG = b"\xff\xd8\xff"


def sanitize_class_code(code: Any) -> Optional[str]:
    """Kembalikan class_code bila aman dipakai sebagai nama folder, else None."""
    if not isinstance(code, str):
        return None
    code = code.strip()
    return code if _CLASS_RE.match(code) else None


def _decode_data(data: Any) -> Optional[bytes]:
    """Decode field ``data`` (boleh ``data:...;base64,`` atau base64 polos)."""
    if not isinstance(data, str) or not data:
        return None
    if data.startswith("data:") and "," in data:
        data = data.split(",", 1)[1]
    try:
        return base64.b64decode(data, validate=True)
    except (ValueError, base64.binascii.Error):  # type: ignore[attr-defined]
        return None


def _magic_ok(ext: str, raw: bytes) -> bool:
    """Verifikasi ringan bahwa byte awal cocok dengan ekstensi gambar."""
    if ext == ".png":
        return raw.startswith(_PNG_SIG)
    if ext in (".jpg", ".jpeg"):
        return raw.startswith(_JPG_SIG)
    if ext == ".webp":
        return len(raw) >= 12 and raw[:4] == b"RIFF" and raw[8:12] == b"WEBP"
    return False


def _folder(class_code: str) -> str:
    return os.path.join(UPLOAD_ROOT, class_code)


def _reset_folder(folder: str) -> None:
    """Kosongkan slide lama (file yang kita kelola) lalu pastikan folder ada."""
    os.makedirs(folder, exist_ok=True)
    for name in os.listdir(folder):
        if name == "manifest.json" or name.startswith("slide_"):
            try:
                os.remove(os.path.join(folder, name))
            except OSError:
                pass


def save_deck(class_code: Any, files: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Validasi & simpan satu deck (mengganti deck lama untuk kelas tsb).

    Keamanan (item 14): validasi ekstensi + magic bytes, batasi ukuran, nama
    file di-*generate* aman (``slide_001.ext`` — nama asli client tidak pernah
    dipakai sebagai path), dan class_code di-sanitasi agar tak bisa traversal.

    Returns dict manifest (``ok=True``) atau ``{"ok": False, "error": ...}``.
    """
    safe = sanitize_class_code(class_code)
    if not safe:
        return {"ok": False, "error": "class_code tidak valid"}
    if not isinstance(files, list) or not files:
        return {"ok": False, "error": "Tidak ada file untuk diupload"}

    decoded: List[Tuple[str, bytes]] = []
    total = 0
    for f in files:
        name = str((f or {}).get("name", ""))
        ext = os.path.splitext(name)[1].lower()

        if ext in PRESENTATION_EXT:
            return {"ok": False, "error": (
                f"Format {ext} tidak didukung langsung. Export dulu ke gambar "
                "(PNG/JPG) per slide, lalu upload gambarnya.")}
        if ext not in ALLOWED_EXT:
            return {"ok": False, "error": f"Ekstensi tidak didukung: {name or '(kosong)'}"}

        raw = _decode_data((f or {}).get("data"))
        if raw is None:
            return {"ok": False, "error": f"Data gambar rusak/invalid: {name}"}
        if len(raw) > MAX_IMAGE_BYTES:
            return {"ok": False, "error": f"File terlalu besar (maks 8MB): {name}"}
        if not _magic_ok(ext, raw):
            return {"ok": False, "error": f"Isi file bukan gambar {ext} valid: {name}"}

        total += len(raw)
        if total > MAX_TOTAL_BYTES:
            return {"ok": False, "error": "Total upload melebihi batas (40MB)"}
        decoded.append((ext, raw))

    folder = _folder(safe)
    _reset_folder(folder)

    slides: List[str] = []
    for i, (ext, raw) in enumerate(decoded, start=1):
        fn = f"slide_{i:03d}{ext}"
        with open(os.path.join(folder, fn), "wb") as fh:
            fh.write(raw)
        slides.append(fn)

    manifest = {
        "class_code": safe,
        "slides": slides,
        "count": len(slides),
        "updated": time.time(),
    }
    with open(os.path.join(folder, "manifest.json"), "w", encoding="utf-8") as fh:
        json.dump(manifest, fh, ensure_ascii=False)
    return {"ok": True, **manifest}


def read_manifest(class_code: Any) -> Optional[Dict[str, Any]]:
    """Baca manifest deck sebuah kelas, atau ``None`` bila belum ada."""
    safe = sanitize_class_code(class_code)
    if not safe:
        return None
    path = os.path.join(_folder(safe), "manifest.json")
    if not os.path.isfile(path):
        return None
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, json.JSONDecodeError):
        return None


def resolve_upload_path(rel_path: str) -> Optional[str]:
    """Resolusi aman path file di bawah UPLOAD_ROOT (cegah traversal)."""
    full = os.path.normpath(os.path.join(UPLOAD_ROOT, rel_path))
    root = os.path.normpath(UPLOAD_ROOT)
    if full != root and not full.startswith(root + os.sep):
        return None
    return full if os.path.isfile(full) else None
