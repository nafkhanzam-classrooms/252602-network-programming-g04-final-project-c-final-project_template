"""Shortcut menjalankan ClassSync Web Gateway.

Sama dengan ``python -m web_gateway.gateway``. Pastikan server ClassSync sudah
berjalan (``python -m server.main``), lalu buka http://127.0.0.1:8000.
"""

from web_gateway.gateway import run

if __name__ == "__main__":
    run()
