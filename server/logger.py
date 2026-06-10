"""ClassSync server logging (Anggota 1 — Step 2).

Menyediakan logging terpusat agar seluruh aktivitas jaringan (koneksi masuk,
AUTH, packet rusak, disconnect, dll.) dapat ditelusuri saat debugging,
pengujian, dan demo.

Log diarahkan ke dua tujuan sekaligus:
    1. Terminal / stdout  — untuk pemantauan real-time saat server berjalan.
    2. File ``logs/server.log`` — untuk audit & lampiran laporan.

Format baris log konsisten:

    [2026-06-01 10:15:23] [INFO] TCP client connected: 127.0.0.1:50122

Pemakaian dari module lain (main.py, tcp_handler.py, ...):

    from server.logger import setup_logger, get_logger

    setup_logger()                 # dipanggil sekali di awal (main.py)
    log = get_logger()             # ambil logger di module mana pun
    log.info("AUTH success username=alice")
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Optional, Union

#: Nama logger global ClassSync. get_logger() mengembalikan logger ini.
LOGGER_NAME: str = "classsync"

#: Lokasi default file log, relatif terhadap root project (folder di atas
#: package `server`). Menghasilkan <root>/logs/server.log.
DEFAULT_LOG_FILE: Path = Path(__file__).resolve().parent.parent / "logs" / "server.log"

#: Format pesan dan timestamp — dipakai sama persis untuk stdout & file.
_LOG_FORMAT = "[%(asctime)s] [%(levelname)s] %(message)s"
_DATE_FORMAT = "%Y-%m-%d %H:%M:%S"


def setup_logger(
    log_file: Optional[Union[str, Path]] = None,
    level: int = logging.INFO,
    to_console: bool = True,
) -> logging.Logger:
    """Inisialisasi logger global ClassSync.

    Dipanggil sekali saat server start (dari ``main.py``). Idempotent: bila
    dipanggil lebih dari sekali, handler lama dibersihkan dulu agar tidak ada
    log ganda.

    Args:
        log_file: path file log. Bila ``None`` dipakai DEFAULT_LOG_FILE.
            Folder induknya dibuat otomatis bila belum ada.
        level: level minimum yang dicatat (default ``logging.INFO``).
        to_console: bila ``True`` log juga ditampilkan ke stdout.

    Returns:
        logging.Logger: logger yang sudah dikonfigurasi.
    """
    logger = logging.getLogger(LOGGER_NAME)
    logger.setLevel(level)
    logger.propagate = False  # jangan teruskan ke root logger (hindari dobel)

    # Bersihkan handler lama supaya pemanggilan ulang tidak menambah handler.
    for handler in list(logger.handlers):
        logger.removeHandler(handler)
        handler.close()

    formatter = logging.Formatter(_LOG_FORMAT, datefmt=_DATE_FORMAT)

    # --- File handler ---
    path = Path(log_file) if log_file is not None else DEFAULT_LOG_FILE
    path.parent.mkdir(parents=True, exist_ok=True)
    file_handler = logging.FileHandler(path, encoding="utf-8")
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)

    # --- Console handler ---
    if to_console:
        console_handler = logging.StreamHandler()
        console_handler.setFormatter(formatter)
        logger.addHandler(console_handler)

    return logger


def get_logger() -> logging.Logger:
    """Ambil logger global ClassSync.

    Aman dipanggil sebelum :func:`setup_logger`; bila belum di-setup, logger
    akan otomatis diinisialisasi dengan konfigurasi default agar pemanggil
    tidak crash dan log tetap tertangkap.
    """
    logger = logging.getLogger(LOGGER_NAME)
    if not logger.handlers:
        setup_logger()
    return logger


def log_event(event: str, level: int = logging.INFO, **fields: object) -> None:
    """Catat satu event dengan field key=value yang seragam.

    Mempermudah logging terstruktur tanpa harus merangkai string manual,
    misalnya::

        log_event("AUTH success", username="alice", addr="127.0.0.1:50122")
        # -> [..] [INFO] AUTH success username=alice addr=127.0.0.1:50122

    Args:
        event: deskripsi singkat event.
        level: level logging (default INFO).
        **fields: pasangan key=value tambahan yang ikut dicatat.
    """
    logger = get_logger()
    if fields:
        suffix = " ".join(f"{key}={value}" for key, value in fields.items())
        logger.log(level, "%s %s", event, suffix)
    else:
        logger.log(level, "%s", event)
