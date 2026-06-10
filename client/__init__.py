"""ClassSync client package (TCP control client + UDP heartbeat).

Berdiri sendiri — tidak meng-import apa pun dari paket ``server``. Modul
``client.protocol`` adalah salinan kompatibel dari ``server/protocol.py`` (framing
4-byte length-prefix + JSON), sehingga client bisa di-deploy/di-zip terpisah.
"""
