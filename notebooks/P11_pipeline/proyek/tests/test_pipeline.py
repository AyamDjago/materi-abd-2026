"""Test otomatis pipeline — Pertemuan 11

Jalankan dari folder proyek/ (bukan dari tests/):
    python -m pytest -q

Modul di src/ bisa di-import karena pyproject.toml berisi `pythonpath = ["src"]`.

Setiap test memakai folder sementara (tmp_path), sehingga tidak menyentuh data/ milik notebook.
Test yang sama dijalankan GitHub Actions setiap push dan pull request (lihat .github/workflows/pipeline.yml).
"""

from datetime import date

import duckdb
import pytest

import pipeline
from sumber_data import buat_sumber

TGL = [date(2025, 1, 1), date(2025, 1, 2), date(2025, 1, 3)]


@pytest.fixture
def data_dir(tmp_path):
    buat_sumber(TGL[0], TGL[-1], tmp_path)
    return tmp_path


def baca_bersih(data_dir):
    return duckdb.sql(f"""
        SELECT * FROM read_parquet('{(data_dir / "bersih" / "*" / "*.parquet").as_posix()}',
                                   hive_partitioning = true)
    """)


def test_hasil_bersih_memenuhi_kontrak(data_dir):
    pipeline.jalankan(data_dir=data_dir)
    rel = baca_bersih(data_dir)
    n, n_unik, wilayah_asing, jumlah_buruk, rating_buruk = rel.aggregate(f"""
        count(*), count(DISTINCT transaksi_id),
        count(*) FILTER (wilayah NOT IN {tuple(pipeline.WILAYAH)}),
        count(*) FILTER (jumlah <= 0),
        count(*) FILTER (rating NOT BETWEEN 1 AND 5)
    """).fetchall()[0]
    assert n > 10_000
    assert n == n_unik, "transaksi_id harus unik setelah dedup"
    assert wilayah_asing == 0, "semua wilayah harus sudah dibakukan"
    assert jumlah_buruk == 0 and rating_buruk == 0


def test_harga_format_rupiah_terbaca(tmp_path):
    (tmp_path / "sumber").mkdir()
    (tmp_path / "sumber" / "transaksi_2025-01-01.csv").write_text(
        "transaksi_id,waktu,wilayah,kategori,metode_bayar,jumlah,harga_satuan,rating\n"
        "T1,2025-01-01 10:00:00,  bali ,Fashion,COD,2,Rp125.000,5\n"
        "T2,2025-01-01 11:00:00,DKI Jakarta,Fashion,COD,1,90000,\n"
    )
    pipeline.jalankan(data_dir=tmp_path, maks_ditolak=1.0)
    hasil = baca_bersih(tmp_path).order("transaksi_id").fetchall()
    assert [(r[2], r[6], r[7]) for r in hasil] == [("Bali", 125_000, 250_000), ("DKI Jakarta", 90_000, 90_000)]
    assert hasil[1][8] is None, "rating kosong menjadi NULL, bukan ditolak"


def test_idempoten_dan_inkremental(data_dir):
    pertama = pipeline.jalankan(data_dir=data_dir)
    agregat_1 = duckdb.sql(f"SELECT * FROM '{pipeline.Lokasi(data_dir).agregat}' ORDER BY ALL").fetchall()

    kedua = pipeline.jalankan(data_dir=data_dir)
    agregat_2 = duckdb.sql(f"SELECT * FROM '{pipeline.Lokasi(data_dir).agregat}' ORDER BY ALL").fetchall()

    assert (pertama["diproses"], kedua["diproses"], kedua["dilewati"]) == (3, 0, 3)
    assert agregat_1 == agregat_2, "menjalankan ulang tidak boleh mengubah hasil"

    # file sumber satu tanggal dikoreksi -> hanya tanggal itu yang diproses ulang
    src = pipeline.Lokasi(data_dir).file_sumber(TGL[1])
    src.write_text(src.read_text().replace("Fashion", "Fashion "))
    ketiga = pipeline.jalankan(data_dir=data_dir)
    assert ketiga["diproses"] == 1 and ketiga["dilewati"] == 2


def test_skema_berubah_menghentikan_pipeline(data_dir):
    src = pipeline.Lokasi(data_dir).file_sumber(TGL[2])
    src.write_text(src.read_text().replace("harga_satuan", "harga", 1))
    with pytest.raises(pipeline.SkemaBerubah, match="harga_satuan"):
        pipeline.jalankan(data_dir=data_dir)
    # dua tanggal sebelumnya tetap tersimpan, sehingga run berikutnya melanjutkan dari tanggal yang gagal
    assert len(pipeline.baca_manifest(pipeline.Lokasi(data_dir))) == 2


def test_quality_gate_tidak_menerbitkan_partisi(data_dir):
    with pytest.raises(pipeline.KualitasGagal):
        pipeline.jalankan(data_dir=data_dir, maks_ditolak=0.001)
    assert not pipeline.Lokasi(data_dir).partisi("bersih", TGL[0]).exists()


def test_kode_keluar_cli(data_dir):
    assert pipeline.main(["--data-dir", str(data_dir)]) == 0
    src = pipeline.Lokasi(data_dir).file_sumber(TGL[0])
    src.write_text(src.read_text().replace("rating", "ulasan", 1))
    assert pipeline.main(["--data-dir", str(data_dir)]) == 2
    assert pipeline.main(["--data-dir", str(data_dir / "tidak_ada")]) == 1
