"""ClassSync client entry point.

Jalankan dengan::

    python -m client.main

Hanya entry point — seluruh logika ada di :mod:`client.ui`. Tidak ada logika
aplikasi lain di sini.
"""

from __future__ import annotations

try:  # dukung `python -m client.main` maupun run dari dalam folder client/
    from client import ui
except ImportError:  # pragma: no cover
    import ui  # type: ignore


def main() -> None:
    """Jalankan UI client; tangani Ctrl+C tanpa traceback.

    Catatan: ``ui.main()`` bersifat **sinkron** dan sudah memiliki event loop
    sendiri (memanggil ``asyncio.run`` di dalamnya, karena mode dipilih lewat
    ``Prompt.ask`` sebelum loop dibuat). Jadi di sini cukup memanggil
    ``ui.main()`` langsung — membungkusnya dengan ``asyncio.run`` justru error
    (ui.main bukan coroutine).
    """
    try:
        ui.main()
    except KeyboardInterrupt:
        print("Disconnected.")


if __name__ == "__main__":
    main()
