"""Lapisan kueri (backend) dashboard Pertemuan 11.

Pola yang sama dengan queries.py Pertemuan 10: semua filter dan agregasi dikerjakan DuckDB,
dan app.py hanya menerima hasil ringkas. Bedanya, yang dibaca di sini adalah LAPISAN AGREGAT
buatan pipeline (ribuan baris), bukan transaksi mentah.

Modul ini sengaja tidak meng-import streamlit sehingga bisa diuji di notebook atau pytest.

Sumber data dipilih lewat environment variable HF_DATASET:
    - diisi (di Space)  -> hf://datasets/<HF_DATASET>/agregat/omzet_harian.parquet
    - kosong (lokal)    -> ../data/agregat/omzet_harian.parquet
"""

import os
from pathlib import Path

import duckdb

LOKAL = Path(__file__).resolve().parents[1] / "data" / "agregat" / "omzet_harian.parquet"


def sumber_agregat() -> str:
    hf_dataset = os.environ.get("HF_DATASET", "").strip()
    return f"hf://datasets/{hf_dataset}/agregat/omzet_harian.parquet" if hf_dataset else LOKAL.as_posix()


# ---------------------------------------------------------------------------
# 1. Koneksi
# ---------------------------------------------------------------------------
def buat_koneksi(sumber: str | None = None) -> duckdb.DuckDBPyConnection:
    """Koneksi DuckDB in-memory dengan TABEL `agregat`.

    Tabelnya kecil, jadi disalin sekali ke memori. Dengan begitu kueri berikutnya tidak
    mengunduh ulang file dari HuggingFace setiap kali filter berubah.
    """
    con = duckdb.connect()
    con.execute("CREATE TABLE agregat AS SELECT * FROM read_parquet(?)", [sumber or sumber_agregat()])
    return con


def _jalankan(con: duckdb.DuckDBPyConnection, sql: str, params: list | None = None):
    # cursor() = koneksi turunan yang aman dipakai di thread berbeda (setiap sesi Streamlit = 1 thread)
    cur = con.cursor()
    try:
        return cur.sql(sql, params=params or None).df()
    finally:
        cur.close()


# ---------------------------------------------------------------------------
# 2. Filter sebagai klausa WHERE berparameter (aman dari SQL injection)
# ---------------------------------------------------------------------------
def bangun_filter(wilayah=None, kategori=None) -> tuple[str, list]:
    syarat, params = [], []
    if wilayah:
        syarat.append(f"wilayah IN ({', '.join('?' * len(wilayah))})")
        params += list(wilayah)
    if kategori:
        syarat.append(f"kategori IN ({', '.join('?' * len(kategori))})")
        params += list(kategori)
    where = ("WHERE " + " AND ".join(syarat)) if syarat else ""
    return where, params


# ---------------------------------------------------------------------------
# 3. Kueri dashboard
# ---------------------------------------------------------------------------
def opsi_filter(con) -> dict:
    return _jalankan(con, """
        SELECT list(DISTINCT wilayah ORDER BY wilayah)   AS wilayah,
               list(DISTINCT kategori ORDER BY kategori) AS kategori
        FROM agregat
    """).iloc[0].to_dict()


def query_kpi(con, where: str, params: list) -> dict:
    return _jalankan(con, f"""
        SELECT coalesce(sum(jumlah_transaksi), 0)::BIGINT AS jumlah_transaksi,
               coalesce(sum(omzet), 0)::BIGINT            AS omzet,
               count(DISTINCT tanggal)                    AS jumlah_hari,
               max(tanggal)                               AS tanggal_terakhir
        FROM agregat {where}
    """, params).iloc[0].to_dict()


def query_tren(con, where: str, params: list):
    return _jalankan(con, f"""
        SELECT tanggal, sum(omzet)::BIGINT AS omzet
        FROM agregat {where}
        GROUP BY 1 ORDER BY 1
    """, params)


def query_per_dimensi(con, where: str, params: list, dimensi: str):
    if dimensi not in {"wilayah", "kategori"}:
        raise ValueError("dimensi tidak dikenal")
    return _jalankan(con, f"""
        SELECT {dimensi}, sum(omzet)::BIGINT AS omzet
        FROM agregat {where}
        GROUP BY 1 ORDER BY omzet
    """, params)
