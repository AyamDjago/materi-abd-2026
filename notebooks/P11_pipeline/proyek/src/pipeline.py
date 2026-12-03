"""Pipeline ELT harian — Pertemuan 11 (Data Pipeline dan Orkestrasi)

Alur per tanggal (pola ELT + arsitektur berlapis):

    sumber/transaksi_YYYY-MM-DD.csv          (file ekspor sistem kasir, kotor)
      │  EXTRACT + LOAD : salin apa adanya, semua kolom teks
      ▼
    raw/tanggal=YYYY-MM-DD/part-0.parquet     (lapisan RAW / bronze)
      │  TRANSFORM (SQL DuckDB) : dedup, normalisasi, ketik ulang, aturan kualitas
      ▼
    bersih/tanggal=.../part-0.parquet         (lapisan BERSIH / silver)
    ditolak/tanggal=.../part-0.parquet        (karantina + alasan penolakan)
      │  AGREGASI : dibangun ulang dari seluruh lapisan bersih
      ▼
    agregat/omzet_harian.parquet              (lapisan AGREGAT / gold, dibaca dashboard)

Sifat penting:
    - Idempoten  : menjalankan ulang dengan input sama tidak mengubah hasil (partisi ditimpa utuh).
    - Inkremental: tanggal yang file sumbernya tidak berubah (cek sha256 di manifest.json) dilewati.
    - Fail fast  : skema berubah atau terlalu banyak baris ditolak -> berhenti dengan kode keluar != 0.
    - Atomik     : setiap file ditulis ke *.tmp lalu di-rename, jadi tidak ada file setengah jadi.

Pemakaian (dari folder proyek/, di container kelas atau di image Docker pipeline):
    python src/pipeline.py                         # proses semua file sumber yang baru/berubah
    python src/pipeline.py --sampai 2025-01-31     # batasi rentang tanggal
    python src/pipeline.py --paksa                 # proses ulang walaupun sumber tidak berubah

Kode keluar: 0 sukses, 1 error lain (mis. file tidak ada), 2 skema sumber berubah, 3 kualitas data gagal.
Konfigurasi lewat environment variable: PIPELINE_DATA_DIR, PIPELINE_MAKS_DITOLAK (default 0.05).
"""

import argparse
import hashlib
import json
import logging
import os
import sys
import time
from datetime import date, datetime
from pathlib import Path

import duckdb

LOG = logging.getLogger("pipeline")

# Default: folder data/ di akar proyek (satu tingkat di atas src/)
DATA_DIR = Path(os.environ.get("PIPELINE_DATA_DIR", Path(__file__).resolve().parents[1] / "data"))
MAKS_DITOLAK = float(os.environ.get("PIPELINE_MAKS_DITOLAK", "0.05"))

KOLOM_WAJIB = ["transaksi_id", "waktu", "wilayah", "kategori", "metode_bayar", "jumlah", "harga_satuan", "rating"]
WILAYAH = ["DKI Jakarta", "Jawa Barat", "Jawa Timur", "Jawa Tengah", "Banten", "Sumatera Utara",
           "DI Yogyakarta", "Bali", "Sulawesi Selatan", "Kalimantan Timur"]
KATEGORI = ["Fashion", "Elektronik", "Rumah Tangga", "Kecantikan", "Makanan & Minuman", "Hobi & Olahraga"]


class SkemaBerubah(Exception):
    """Kolom wajib hilang dari file sumber (schema drift)."""
    kode_keluar = 2


class KualitasGagal(Exception):
    """Proporsi baris ditolak melewati ambang: kemungkinan ada masalah di sistem sumber."""
    kode_keluar = 3


# ---------------------------------------------------------------------------
# Utilitas lokasi, manifest, dan penulisan atomik
# ---------------------------------------------------------------------------
class Lokasi:
    def __init__(self, data_dir: Path):
        self.root = Path(data_dir)
        self.sumber = self.root / "sumber"
        self.manifest = self.root / "manifest.json"
        self.agregat = self.root / "agregat" / "omzet_harian.parquet"

    def partisi(self, lapisan: str, tanggal: date) -> Path:
        return self.root / lapisan / f"tanggal={tanggal.isoformat()}" / "part-0.parquet"

    def file_sumber(self, tanggal: date) -> Path:
        return self.sumber / f"transaksi_{tanggal.isoformat()}.csv"

    def tanggal_tersedia(self) -> list[date]:
        return sorted(date.fromisoformat(p.stem.removeprefix("transaksi_"))
                      for p in self.sumber.glob("transaksi_*.csv"))


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for blok in iter(lambda: f.read(1 << 20), b""):
            h.update(blok)
    return h.hexdigest()


def baca_manifest(lok: Lokasi) -> dict:
    return json.loads(lok.manifest.read_text()) if lok.manifest.exists() else {}


def tulis_manifest(lok: Lokasi, manifest: dict) -> None:
    tmp = lok.manifest.with_suffix(".tmp")
    tmp.write_text(json.dumps(dict(sorted(manifest.items())), indent=2))
    os.replace(tmp, lok.manifest)


def copy_atomik(con: duckdb.DuckDBPyConnection, select_sql: str, tujuan: Path, params=None) -> None:
    """COPY hasil SELECT ke Parquet lewat file sementara, lalu rename (atomik)."""
    tujuan.parent.mkdir(parents=True, exist_ok=True)
    tmp = tujuan.with_suffix(".tmp")
    con.execute(f"COPY ({select_sql}) TO '{tmp.as_posix()}' (FORMAT parquet, COMPRESSION zstd)", params)
    os.replace(tmp, tujuan)


# ---------------------------------------------------------------------------
# Tahap E + L: ekstrak file sumber, muat apa adanya ke lapisan raw
# ---------------------------------------------------------------------------
def extract_load(con: duckdb.DuckDBPyConnection, lok: Lokasi, tanggal: date) -> int:
    src = lok.file_sumber(tanggal)
    if not src.exists():
        raise FileNotFoundError(f"File sumber tidak ditemukan: {src}")

    baca = f"read_csv('{src.as_posix()}', header = true, all_varchar = true)"
    kolom = [r[0] for r in con.execute(f"DESCRIBE SELECT * FROM {baca}").fetchall()]
    hilang = [k for k in KOLOM_WAJIB if k not in kolom]
    if hilang:
        raise SkemaBerubah(f"{src.name}: kolom wajib hilang {hilang}. Kolom yang ada: {kolom}")

    copy_atomik(con, f"SELECT *, '{src.name}' AS _file_sumber, now() AS _dimuat_pada FROM {baca}",
                lok.partisi("raw", tanggal))
    return con.execute(f"SELECT count(*) FROM {baca}").fetchall()[0][0]


# ---------------------------------------------------------------------------
# Tahap T: transformasi SQL di DuckDB (raw -> bersih + ditolak)
# ---------------------------------------------------------------------------
SQL_TRANSFORM = """
CREATE OR REPLACE TEMP TABLE stg AS
WITH raw AS (
    SELECT * FROM read_parquet(?)
),
unik AS (                                   -- 1. buang duplikat transaksi_id
    SELECT * FROM raw
    QUALIFY row_number() OVER (PARTITION BY transaksi_id ORDER BY _dimuat_pada) = 1
),
diketik AS (                                -- 2. normalisasi teks + ketik ulang tipe data
    SELECT
        u.transaksi_id,
        try_strptime(u.waktu, '%Y-%m-%d %H:%M:%S')                                   AS waktu,
        w.nama                                                                        AS wilayah,
        u.wilayah                                                                     AS wilayah_asli,
        trim(u.kategori)                                                              AS kategori,
        trim(u.metode_bayar)                                                          AS metode_bayar,
        try_cast(u.jumlah AS INTEGER)                                                 AS jumlah,
        try_cast(nullif(regexp_replace(u.harga_satuan, '[^0-9]', '', 'g'), '') AS BIGINT) AS harga_satuan,
        try_cast(nullif(trim(u.rating), '') AS INTEGER)                               AS rating
    FROM unik u
    LEFT JOIN ref_wilayah w ON upper(trim(u.wilayah)) = upper(w.nama)
)
SELECT *,                                   -- 3. aturan kualitas: alasan pertama yang dilanggar
    CASE
        WHEN waktu IS NULL OR CAST(waktu AS DATE) <> ?        THEN 'waktu tidak valid'
        WHEN wilayah IS NULL                                  THEN 'wilayah tidak dikenal'
        WHEN kategori NOT IN (SELECT nama FROM ref_kategori)  THEN 'kategori tidak dikenal'
        WHEN jumlah IS NULL OR jumlah <= 0                    THEN 'jumlah tidak positif'
        WHEN harga_satuan IS NULL OR harga_satuan <= 0        THEN 'harga tidak valid'
        WHEN rating IS NOT NULL AND rating NOT BETWEEN 1 AND 5 THEN 'rating di luar 1-5'
    END AS alasan_ditolak
FROM diketik
"""


def siapkan_referensi(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE OR REPLACE TEMP TABLE ref_wilayah (nama VARCHAR)")
    con.executemany("INSERT INTO ref_wilayah VALUES (?)", [[w] for w in WILAYAH])
    con.execute("CREATE OR REPLACE TEMP TABLE ref_kategori (nama VARCHAR)")
    con.executemany("INSERT INTO ref_kategori VALUES (?)", [[k] for k in KATEGORI])


def transform(con: duckdb.DuckDBPyConnection, lok: Lokasi, tanggal: date, maks_ditolak: float) -> dict:
    con.execute(SQL_TRANSFORM, [lok.partisi("raw", tanggal).as_posix(), tanggal])
    n_raw = con.execute("SELECT count(*) FROM read_parquet(?)", [lok.partisi("raw", tanggal).as_posix()]).fetchall()[0][0]
    n_unik, n_ditolak = con.execute(
        "SELECT count(*), count(alasan_ditolak) FROM stg").fetchall()[0]

    rasio = n_ditolak / n_unik if n_unik else 1.0
    if rasio > maks_ditolak:                # quality gate: jangan terbitkan data yang mencurigakan
        rincian = con.execute("""SELECT alasan_ditolak, count(*) FROM stg WHERE alasan_ditolak IS NOT NULL
                                 GROUP BY 1 ORDER BY 2 DESC""").fetchall()
        raise KualitasGagal(f"{tanggal}: {rasio:.1%} baris ditolak (ambang {maks_ditolak:.0%}). Rincian: {rincian}")

    copy_atomik(con, """
        SELECT transaksi_id, waktu, wilayah, kategori, metode_bayar, jumlah, harga_satuan,
               jumlah * harga_satuan AS total, rating
        FROM stg WHERE alasan_ditolak IS NULL ORDER BY waktu
    """, lok.partisi("bersih", tanggal))
    copy_atomik(con, "SELECT * EXCLUDE (wilayah) FROM stg WHERE alasan_ditolak IS NOT NULL",
                lok.partisi("ditolak", tanggal))
    return {"baris_sumber": n_raw, "duplikat": n_raw - n_unik, "ditolak": n_ditolak,
            "bersih": n_unik - n_ditolak}


# ---------------------------------------------------------------------------
# Lapisan agregat (gold): tabel kecil siap pakai untuk dashboard
# ---------------------------------------------------------------------------
def bangun_agregat(con: duckdb.DuckDBPyConnection, lok: Lokasi) -> int:
    pola = (lok.root / "bersih" / "*" / "*.parquet").as_posix()
    copy_atomik(con, f"""
        SELECT tanggal, wilayah, kategori,
               count(*)                AS jumlah_transaksi,
               sum(total)::BIGINT      AS omzet,
               round(avg(rating), 3)   AS rata_rating
        FROM read_parquet('{pola}', hive_partitioning = true)
        GROUP BY ALL ORDER BY ALL
    """, lok.agregat)
    return con.execute(f"SELECT count(*) FROM '{lok.agregat.as_posix()}'").fetchall()[0][0]


# ---------------------------------------------------------------------------
# Orkestrasi sederhana: urutan tahap, inkremental, dan manifest
# ---------------------------------------------------------------------------
def jalankan(mulai: date | None = None, sampai: date | None = None, paksa: bool = False,
             data_dir: Path = DATA_DIR, maks_ditolak: float = MAKS_DITOLAK) -> dict:
    lok = Lokasi(data_dir)
    tanggal_list = [t for t in lok.tanggal_tersedia()
                    if (mulai is None or t >= mulai) and (sampai is None or t <= sampai)]
    if not tanggal_list:
        raise FileNotFoundError(f"Tidak ada file sumber di {lok.sumber} untuk rentang yang diminta")

    manifest = baca_manifest(lok)
    con = duckdb.connect()
    con.execute("SET enable_progress_bar = false")
    siapkan_referensi(con)

    ringkasan = {"diproses": 0, "dilewati": 0}
    LOG.info("Mulai: %d tanggal (%s s.d. %s), data di %s", len(tanggal_list),
             tanggal_list[0], tanggal_list[-1], lok.root)
    for t in tanggal_list:
        kunci, cek = t.isoformat(), sha256(lok.file_sumber(t))
        if not paksa and manifest.get(kunci, {}).get("sha256") == cek and lok.partisi("bersih", t).exists():
            ringkasan["dilewati"] += 1
            LOG.debug("%s dilewati (sumber tidak berubah)", kunci)
            continue

        t0 = time.perf_counter()
        extract_load(con, lok, t)
        hasil = transform(con, lok, t, maks_ditolak)
        manifest[kunci] = {"sha256": cek, **hasil, "diproses_pada": datetime.now().isoformat(timespec="seconds")}
        tulis_manifest(lok, manifest)       # simpan progres setiap tanggal
        ringkasan["diproses"] += 1
        LOG.info("%s | sumber %6d | duplikat %4d | ditolak %4d | bersih %6d | %.2f s", kunci,
                 hasil["baris_sumber"], hasil["duplikat"], hasil["ditolak"], hasil["bersih"],
                 time.perf_counter() - t0)

    ringkasan["baris_agregat"] = bangun_agregat(con, lok)
    con.close()
    LOG.info("Selesai: %d diproses, %d dilewati, agregat %d baris -> %s", ringkasan["diproses"],
             ringkasan["dilewati"], ringkasan["baris_agregat"], lok.agregat)
    return ringkasan


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Pipeline ELT harian transaksi e-commerce.")
    p.add_argument("--mulai", type=date.fromisoformat, help="tanggal awal (YYYY-MM-DD)")
    p.add_argument("--sampai", type=date.fromisoformat, help="tanggal akhir (YYYY-MM-DD)")
    p.add_argument("--paksa", action="store_true", help="proses ulang walaupun sumber tidak berubah")
    p.add_argument("--data-dir", type=Path, default=DATA_DIR, help="folder data (default: PIPELINE_DATA_DIR)")
    p.add_argument("--verbose", action="store_true", help="tampilkan log DEBUG")
    a = p.parse_args(argv)

    logging.basicConfig(level=logging.DEBUG if a.verbose else logging.INFO, stream=sys.stdout, force=True,
                        format="%(asctime)s %(levelname)-7s %(message)s", datefmt="%H:%M:%S")
    try:
        jalankan(a.mulai, a.sampai, a.paksa, data_dir=a.data_dir)
    except (SkemaBerubah, KualitasGagal) as e:
        LOG.error("%s: %s", type(e).__name__, e)
        return e.kode_keluar
    except FileNotFoundError as e:
        LOG.error("%s", e)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
