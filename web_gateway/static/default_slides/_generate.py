"""Generator slide default ClassSync (PNG murni stdlib — tanpa Pillow).

Membuat slide_1.png .. slide_3.png: latar berwarna beda + angka besar putih,
sebagai placeholder saat host belum upload deck. Jalankan ulang bila perlu:

    python web_gateway/static/default_slides/_generate.py
"""
import os
import struct
import zlib

W, H = 960, 540

# Font blok 5x7 untuk digit yang dipakai (1,2,3).
DIGITS = {
    "1": ["00100", "01100", "00100", "00100", "00100", "00100", "01110"],
    "2": ["01110", "10001", "00001", "00010", "00100", "01000", "11111"],
    "3": ["01110", "10001", "00001", "00110", "00001", "10001", "01110"],
}
BG = {  # warna latar per slide (R, G, B)
    "1": (43, 76, 158),
    "2": (32, 122, 96),
    "3": (140, 64, 120),
}


def _draw_digit(px, char, ox, oy, scale, color):
    pat = DIGITS[char]
    for r, row in enumerate(pat):
        for c, bit in enumerate(row):
            if bit == "1":
                for dy in range(scale):
                    for dx in range(scale):
                        x, y = ox + c * scale + dx, oy + r * scale + dy
                        if 0 <= x < W and 0 <= y < H:
                            px[y * W + x] = color


def make_png(path, char):
    bg = BG[char]
    px = [bg] * (W * H)

    # Bingkai putih tipis biar terlihat seperti slide.
    border = (235, 238, 250)
    for x in range(W):
        for t in range(6):
            px[t * W + x] = border
            px[(H - 1 - t) * W + x] = border
    for y in range(H):
        for t in range(6):
            px[y * W + t] = border
            px[y * W + (W - 1 - t)] = border

    # Angka besar di tengah.
    scale = 40
    dw, dh = 5 * scale, 7 * scale
    _draw_digit(px, char, (W - dw) // 2, (H - dh) // 2, scale, (245, 247, 255))

    # Encode PNG (truecolor 8-bit).
    raw = bytearray()
    for y in range(H):
        raw.append(0)  # filter type 0
        for x in range(W):
            r, g, b = px[y * W + x]
            raw += bytes((r, g, b))
    comp = zlib.compress(bytes(raw), 9)

    def chunk(tag, data):
        out = struct.pack(">I", len(data)) + tag + data
        return out + struct.pack(">I", zlib.crc32(tag + data) & 0xFFFFFFFF)

    ihdr = struct.pack(">IIBBBBB", W, H, 8, 2, 0, 0, 0)
    png = b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", ihdr) + chunk(b"IDAT", comp) + chunk(b"IEND", b"")
    with open(path, "wb") as fh:
        fh.write(png)
    print("wrote", path, f"({len(png)} bytes)")


if __name__ == "__main__":
    here = os.path.dirname(os.path.abspath(__file__))
    for n in ("1", "2", "3"):
        make_png(os.path.join(here, f"slide_{n}.png"), n)
