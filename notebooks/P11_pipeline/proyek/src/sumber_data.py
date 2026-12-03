"""Simulasi sistem sumber — Pertemuan 11 (Data Pipeline)

Berperan sebagai "sistem kasir marketplace" yang setiap hari mengekspor satu file CSV:
    data/sumber/transaksi_YYYY-MM-DD.csv

Seperti data dunia nyata, file ini sengaja KOTOR:
    - nama wilayah tidak seragam ("dki jakarta", "BALI", "Banten  ")
    - harga kadang ditulis "Rp125.000", kadang "125000"
    - sekitar 1% baris terkirim dua kali (duplikat transaksi_id)
    - jumlah 0 atau negatif, rating kosong atau bernilai 9

Data dibangkitkan secara deterministik: tanggal yang sama selalu menghasilkan isi file yang sama.

Pemakaian (dari folder proyek/):
    python src/sumber_data.py --mulai 2025-01-01 --sampai 2025-03-31
"""

import argparse
import os
from datetime import date, timedelta
from pathlib import Path

import duckdb

# Default: folder data/ di akar proyek (satu tingkat di atas src/)
DATA_DIR = Path(os.environ.get("PIPELINE_DATA_DIR", Path(__file__).resolve().parents[1] / "data"))

WILAYAH = {
    "DKI Jakarta": 0.20, "Jawa Barat": 0.18, "Jawa Timur": 0.15, "Jawa Tengah": 0.12, "Banten": 0.08,
    "Sumatera Utara": 0.08, "DI Yogyakarta": 0.05, "Bali": 0.05, "Sulawesi Selatan": 0.05, "Kalimantan Timur": 0.04,
}
KATEGORI = {  # bobot, harga dasar (Rp)
    "Fashion": (0.25, 90_000), "Elektronik": (0.12, 850_000), "Rumah Tangga": (0.18, 120_000),
    "Kecantikan": (0.17, 75_000), "Makanan & Minuman": (0.20, 40_000), "Hobi & Olahraga": (0.08, 210_000),
}
METODE_BAYAR = {"E-Wallet": 0.38, "Transfer Bank": 0.22, "COD": 0.18, "Kartu Kredit": 0.10, "Paylater": 0.12}


def _pilih(u: str, bobot: dict) -> str:
    """CASE berbobot: u adalah kolom bilangan acak 0..1."""
    batas, bagian = 0.0, []
    for nama, b in bobot.items():
        batas += b
        bagian.append(f"WHEN {u} < {batas:.4f} THEN '{nama}'")
    return "CASE " + " ".join(bagian) + f" ELSE '{nama}' END"


def jumlah_baris(tanggal: date) -> int:
    """Volume harian: tren naik sepanjang kuartal, akhir pekan 25% lebih ramai."""
    n = 4_000 * (1 + 0.3 * (tanggal.timetuple().tm_yday / 90))
    return int(n * (1.25 if tanggal.weekday() >= 5 else 1.0))


def buat_file_harian(tanggal: date, folder: Path) -> Path:
    """Tulis satu file CSV ekspor harian (kotor, deterministik)."""
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"transaksi_{tanggal.isoformat()}.csv"
    harga_dasar = "CASE kategori " + " ".join(f"WHEN '{k}' THEN {h}" for k, (_, h) in KATEGORI.items()) + " END"

    con = duckdb.connect()
    con.execute("SET threads = 1")          # urutan random() tetap -> hasil deterministik
    con.execute("SET enable_progress_bar = false")
    con.execute("SELECT setseed(?)", [(tanggal.toordinal() % 997) / 997])
    con.execute(f"""
        COPY (
            WITH acak AS (
                SELECT i, random() AS u1, random() AS u2, random() AS u3, random() AS u4, random() AS u5,
                       random() AS u6, random() AS u7, random() AS u8, random() AS u9, random() AS u10
                FROM range({jumlah_baris(tanggal)}) t(i)
            ),
            dasar AS (
                SELECT i, u1, u2, u3, u8, u9, u10,
                       {_pilih('u4', WILAYAH)} AS wilayah_baku,
                       {_pilih('u5', {k: b for k, (b, _) in KATEGORI.items()})} AS kategori,
                       {_pilih('u6', METODE_BAYAR)} AS metode_bayar,
                       CASE WHEN u1 < 0.35 THEN 19 + floor(u2 * 4) ELSE floor(u2 * 24) END::INT AS jam,
                       u7
                FROM acak
            ),
            baris AS (
                SELECT
                    printf('TRX-%s-%06d', strftime(DATE '{tanggal}', '%Y%m%d'), i + 1) AS transaksi_id,
                    strftime(DATE '{tanggal}' + to_hours(jam) + to_seconds(floor(u3 * 3600)::BIGINT),
                             '%Y-%m-%d %H:%M:%S') AS waktu,
                    CASE WHEN u8 < 0.05 THEN lower(wilayah_baku)
                         WHEN u8 < 0.08 THEN wilayah_baku || '  '
                         WHEN u8 < 0.10 THEN upper(wilayah_baku)
                         ELSE wilayah_baku END AS wilayah,
                    kategori,
                    metode_bayar,
                    CASE WHEN u9 < 0.004 THEN 0
                         WHEN u9 < 0.006 THEN -1
                         ELSE 1 + floor(pow(u7, 3) * 5)::INT END AS jumlah,
                    round({harga_dasar} * (0.5 + pow(u10, 2) * 2) / 500)::BIGINT * 500 AS harga,
                    CASE WHEN u9 > 0.94 THEN 'Rp' || replace(format('{{:,}}', harga), ',', '.')
                         ELSE harga::VARCHAR END AS harga_satuan,
                    CASE WHEN u1 > 0.92 THEN ''
                         WHEN u1 > 0.917 THEN '9'
                         WHEN u10 < 0.05 THEN '1' WHEN u10 < 0.12 THEN '2' WHEN u10 < 0.27 THEN '3'
                         WHEN u10 < 0.60 THEN '4' ELSE '5' END AS rating,
                    u2 AS u_duplikat
                FROM dasar
            ),
            dengan_duplikat AS (
                SELECT * FROM baris
                UNION ALL
                SELECT * FROM baris WHERE u_duplikat > 0.99   -- ±1% terkirim dua kali
            )
            SELECT transaksi_id, waktu, wilayah, kategori, metode_bayar, jumlah, harga_satuan, rating
            FROM dengan_duplikat
            ORDER BY waktu, transaksi_id
        ) TO '{path.as_posix()}' (HEADER, DELIMITER ',')
    """)
    con.close()
    return path


def buat_sumber(mulai: date, sampai: date, data_dir: Path = DATA_DIR, timpa: bool = False) -> list[Path]:
    """Bangkitkan file ekspor harian untuk rentang tanggal (file yang sudah ada tidak ditimpa)."""
    folder = Path(data_dir) / "sumber"
    hasil, t = [], mulai
    while t <= sampai:
        path = folder / f"transaksi_{t.isoformat()}.csv"
        if timpa or not path.exists():
            buat_file_harian(t, folder)
        hasil.append(path)
        t += timedelta(days=1)
    return hasil


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Bangkitkan file ekspor harian (simulasi sistem sumber).")
    p.add_argument("--mulai", type=date.fromisoformat, default=date(2025, 1, 1))
    p.add_argument("--sampai", type=date.fromisoformat, default=date(2025, 3, 31))
    p.add_argument("--timpa", action="store_true", help="tulis ulang file yang sudah ada")
    a = p.parse_args()
    files = buat_sumber(a.mulai, a.sampai, timpa=a.timpa)
    print(f"{len(files)} file sumber siap di {DATA_DIR / 'sumber'}")
