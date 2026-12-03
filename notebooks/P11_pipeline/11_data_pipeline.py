# ---
# Pertemuan 11: Data Pipeline dan Orkestrasi
# Kuliah Analisis Big Data - Semester Ganjil 2026
# Dosen Pengampu: Yuda Munarko
# ---
#
# Notebook ini adalah panduan hands-on lab untuk Pertemuan 11.
# Silakan jalankan cell di bawah ini secara berurutan.

# %% [markdown]
# # Pertemuan 11: Data Pipeline dan Orkestrasi
#
# ## Capaian Pembelajaran Pertemuan (Sub-CPMK 4 - Kognitif K3, K6):
# 1. Membedakan pendekatan **ETL** dan **ELT**, serta arsitektur berlapis **raw → bersih → agregat**.
# 2. Mengubah kode notebook menjadi **skrip pipeline** yang bisa dijalankan dari terminal (CLI, logging, kode keluar).
# 3. Merancang pipeline yang **idempoten**, **inkremental**, dan memiliki **quality gate**.
# 4. Mengemas pipeline dalam **image Docker** agar reprodusibel di komputer mana pun.
# 5. Menulis **test otomatis** dan menjalankannya lewat **GitHub Actions (CI)**, termasuk penjadwalan (`cron`).
# 6. Melakukan **troubleshooting** pipeline: membaca log, kode keluar, dan pesan error.
#
# ## Isi folder `P11_pipeline/`
#
# Kode pipeline dipisah dari notebook, di subfolder **`proyek/`** yang disusun seperti repositori sungguhan (lihat `proyek/README.md`):
#
# | File | Fungsi |
# |---|---|
# | Notebook ini | Menjalankan, memeriksa, dan merusak pipeline dengan sengaja |
# | `proyek/src/sumber_data.py` | Simulasi sistem kasir: setiap hari mengekspor 1 file CSV **kotor** |
# | `proyek/src/pipeline.py` | Pipeline ELT: CSV → raw → bersih/ditolak → agregat (CLI) |
# | `proyek/tests/test_pipeline.py` | Test otomatis (`pytest`) |
# | `proyek/Dockerfile` | Image kecil khusus pipeline (bukan JupyterLab) |
# | `proyek/.github/workflows/pipeline.yml` | GitHub Actions: lint + test setiap push, pipeline terjadwal, rilis ke HuggingFace |
# | `proyek/dashboard/` | Dashboard Streamlit yang dirilis ke HF Space: `app.py` (tampilan) + `queries.py` (kueri), pola P10 |
#
# ## Persiapan (sekali, dari terminal laptop di folder `bigdata-kuliah`)
# ```bash
# git pull                                     # ambil materi P11
# docker compose up --build --force-recreate   # perbarui image (menambah pytest dan ruff)
# ```

# %% [markdown]
# ---
# ## Bagian 1: Inisialisasi Lingkungan

# %%
import json
import os
import shutil
import subprocess
import sys
import time
from datetime import date
from pathlib import Path

import duckdb
import polars as pl

# Notebook bekerja dari dalam proyek/, sama seperti terminal yang sudah `cd proyek`.
# Dengan begitu semua path relatif (data/, src/, Dockerfile) sama dengan yang dipakai di terminal dan CI.
if Path("proyek").is_dir():
    os.chdir("proyek")
sys.path.insert(0, "src")       # agar modul di src/ bisa di-import (pytest memakai pyproject.toml)

import pipeline  # noqa: E402
import sumber_data  # noqa: E402

DATA = Path("data")
print(f"Folder kerja : {Path.cwd().name}/")
print(f"Versi DuckDB : {duckdb.__version__}")
print(f"Versi Polars : {pl.__version__}")
try:
    import pytest
    print(f"Versi pytest : {pytest.__version__}")
except ImportError:
    print("pytest belum terpasang. Dari terminal laptop jalankan: docker compose up --build --force-recreate")


def jalankan_cli(*args, env=None, baris=6):
    """Jalankan src/pipeline.py seperti dari terminal, tampilkan potongan log dan kode keluarnya."""
    hasil = subprocess.run([sys.executable, "src/pipeline.py", *args], capture_output=True, text=True, check=False,
                           env=None if env is None else {**os.environ, **env})
    log = (hasil.stdout + hasil.stderr).strip().splitlines()
    tampil = log if len(log) <= 2 * baris else log[:baris] + [f"   ... ({len(log) - 2 * baris} baris log lain) ..."] + log[-baris:]
    print("\n".join(tampil))
    print(f"\n→ kode keluar: {hasil.returncode}")
    return hasil.returncode


# %% [markdown]
# ---
# ## Bagian 2: Sistem Sumber — Ekspor CSV Harian yang Kotor
#
# Di dunia nyata, data jarang datang sekali lalu selesai. Sistem kasir, sensor, atau portal BPS **terus menghasilkan data baru**. Kita menyimulasikan sistem kasir yang setiap hari mengekspor satu file:
#
# ```text
# data/sumber/transaksi_2025-01-01.csv
# data/sumber/transaksi_2025-01-02.csv
# ...
# ```
#
# Kita bangkitkan ekspor untuk **satu kuartal (90 hari, ±445 ribu baris)**. Cell berikut juga menghapus hasil olahan lama agar demo dimulai dari nol.

# %%
for lapisan in ["raw", "bersih", "ditolak", "agregat"]:
    shutil.rmtree(DATA / lapisan, ignore_errors=True)
(DATA / "manifest.json").unlink(missing_ok=True)
(DATA / "sumber" / "transaksi_2025-04-01.csv").unlink(missing_ok=True)   # sisa demo troubleshooting

t0 = time.perf_counter()
files = sumber_data.buat_sumber(date(2025, 1, 1), date(2025, 3, 31), timpa=True)
total_mb = sum(f.stat().st_size for f in files) / 1024**2
print(f"{len(files)} file, {total_mb:.1f} MB CSV, {time.perf_counter() - t0:.1f} detik")
print(files[0].read_text()[:500])

# %% [markdown]
# ### Profiling cepat: masalah apa saja yang ada di data sumber?
# DuckDB bisa langsung membaca **semua** CSV dengan pola `*`. Kita baca sebagai teks (`all_varchar`) agar tidak ada yang gagal diparse.

# %%
con = duckdb.connect()
con.execute("SET enable_progress_bar = false")
con.execute("""CREATE VIEW sumber AS
               SELECT * FROM read_csv('data/sumber/*.csv', header = true, all_varchar = true)""")

con.sql("""
    SELECT
        count(*)                                                     AS baris,
        count(*) - count(DISTINCT transaksi_id)                      AS duplikat,
        count(DISTINCT wilayah)                                      AS variasi_nama_wilayah,
        count(*) FILTER (harga_satuan LIKE 'Rp%')                    AS harga_format_rp,
        count(*) FILTER (try_cast(jumlah AS INT) <= 0)               AS jumlah_tidak_positif,
        count(*) FILTER (rating IS NULL OR trim(rating) = '')        AS rating_kosong,
        count(*) FILTER (rating = '9')                               AS rating_9
    FROM sumber
""").show()

con.sql("""
    SELECT upper(trim(wilayah)) AS kunci, list(DISTINCT '"' || wilayah || '"') AS ditulis_sebagai
    FROM sumber GROUP BY 1 ORDER BY 1 LIMIT 4
""").show(max_width=200)

# %% [markdown]
# **Temuan:** 10 provinsi ditulis dalam 40 cara berbeda, ±6% harga memakai format `Rp125.000`, ±1% transaksi terkirim dua kali, dan ada nilai yang jelas salah (jumlah ≤ 0, rating 9). Rating kosong **bukan** kesalahan: pembeli memang belum memberi rating, jadi nilainya menjadi NULL.

# %% [markdown]
# ---
# ## Bagian 3: ETL vs ELT dan Arsitektur Berlapis
#
# | | **ETL** (Extract → Transform → Load) | **ELT** (Extract → Load → Transform) |
# |---|---|---|
# | Kapan transformasi? | Sebelum data disimpan | Setelah data mentah disimpan |
# | Data mentah | Sering dibuang | **Disimpan** (bisa diproses ulang) |
# | Mesin transformasi | Skrip/alat ETL terpisah | Mesin analitik itu sendiri (SQL: DuckDB, BigQuery, Snowflake) |
# | Aturan berubah? | Harus ekstrak ulang dari sumber | Cukup jalankan ulang transformasi |
#
# `src/pipeline.py` memakai **ELT** dengan tiga lapisan (sering disebut *medallion*: bronze/silver/gold):
#
# ```text
# sumber/*.csv ──E+L──▶ raw/      (apa adanya, semua kolom teks)       ← bronze
#                       │
#                       └──T (SQL)──▶ bersih/   (tipe benar, baku, unik) ← silver
#                                   ▶ ditolak/  (karantina + alasan)
#                                        │
#                                        └──▶ agregat/omzet_harian.parquet ← gold (dibaca dashboard)
# ```
#
# Mari jalankan tahapnya **satu per satu** untuk satu tanggal.

# %%
lok = pipeline.Lokasi(DATA)
t = date(2025, 1, 1)
pipeline.siapkan_referensi(con)

n = pipeline.extract_load(con, lok, t)
print(f"E+L: {n} baris → {lok.partisi('raw', t)}")
con.sql(f"DESCRIBE SELECT * FROM '{lok.partisi('raw', t)}'").show()

# %% [markdown]
# Lapisan **raw** sengaja masih berupa teks semua, ditambah kolom jejak `_file_sumber` dan `_dimuat_pada` (*lineage*: dari mana dan kapan data ini masuk). Sekarang tahap **T**. SQL lengkapnya ada di `pipeline.SQL_TRANSFORM`:

# %%
print(pipeline.SQL_TRANSFORM)

# %%
hasil = pipeline.transform(con, lok, t, maks_ditolak=0.05)
print(hasil)
con.sql("""
    SELECT alasan_ditolak, count(*) AS n, any_value(transaksi_id) AS contoh
    FROM stg GROUP BY 1 ORDER BY n DESC
""").show()
con.sql(f"DESCRIBE SELECT * FROM '{lok.partisi('bersih', t)}'").show()

# %% [markdown]
# Perhatikan tiga keputusan desain:
# 1. **Baris buruk tidak dibuang diam-diam.** Baris dikarantina di `ditolak/` beserta alasannya, sehingga bisa dilaporkan ke pemilik sistem sumber.
# 2. **`try_cast` / `try_strptime`**: nilai yang gagal dikonversi menjadi NULL, lalu ditangkap oleh aturan kualitas. Dengan `CAST` biasa, satu nilai aneh akan menghentikan seluruh kueri.
# 3. **Normalisasi lewat tabel referensi** (`ref_wilayah`), bukan `initcap()`, karena `initcap('DKI JAKARTA')` menghasilkan `Dki Jakarta`.

# %% [markdown]
# ---
# ## Bagian 4: Menjalankan Pipeline dari Terminal — Idempoten & Inkremental
#
# Pipeline sungguhan **tidak** dijalankan dengan klik cell, tetapi dengan perintah:
# ```bash
# cd proyek
# python src/pipeline.py --sampai 2025-01-31
# ```
# sehingga bisa dijadwalkan (cron, GitHub Actions) dan dijalankan di container. Fungsi `jalankan_cli()` di Bagian 1 memanggil perintah yang sama dari notebook.
#
# ### 4a. Proses bulan Januari

# %%
jalankan_cli("--sampai", "2025-01-31")

# %% [markdown]
# ### 4b. Jalankan tanpa batas tanggal: hanya Februari–Maret yang diproses
# Pipeline membaca `manifest.json`. Tanggal yang **file sumbernya tidak berubah** (sidik jari `sha256` sama) dilewati.

# %%
jalankan_cli()

# %% [markdown]
# ### 4c. Jalankan sekali lagi: tidak ada yang berubah (idempoten)

# %%
jalankan_cli()
manifest = json.loads((DATA / "manifest.json").read_text())
print(json.dumps({k: manifest[k] for k in list(manifest)[:2]}, indent=2))

# %% [markdown]
# ### 4d. Sumber dikoreksi: hanya tanggal itu yang diproses ulang
# Misalkan sistem kasir mengirim ulang file 14 Februari karena ada koreksi. Isi file berubah sehingga sidik jarinya berubah.

# %%
f = lok.file_sumber(date(2025, 2, 14))
f.write_text(f.read_text().replace("COD", "Cash on Delivery"))     # simulasi koreksi
jalankan_cli()

print("\n--- kembalikan file asli, jalankan lagi ---")
sumber_data.buat_sumber(date(2025, 2, 14), date(2025, 2, 14), timpa=True)
jalankan_cli(baris=3)

# %% [markdown]
# > **Idempoten** berarti menjalankan pipeline 1 kali atau 10 kali dengan input yang sama memberi hasil yang **sama persis**. Kuncinya: setiap tanggal ditulis sebagai **partisi utuh yang ditimpa** (bukan `INSERT` yang menumpuk), dan penulisan bersifat **atomik** (`*.tmp` lalu `os.replace`). Kalau pipeline mati di tengah jalan, tidak ada file setengah jadi, dan run berikutnya melanjutkan dari tanggal yang belum selesai.

# %% [markdown]
# ---
# ## Bagian 5: Hasil Akhir — Lapisan Bersih dan Agregat
#
# Lapisan bersih disimpan per partisi `tanggal=YYYY-MM-DD/` (*Hive partitioning*). DuckDB membaca nama folder sebagai kolom `tanggal`, dan filter pada kolom itu hanya membuka folder yang cocok.

# %%
con.execute("""CREATE OR REPLACE VIEW bersih AS
               SELECT * FROM read_parquet('data/bersih/*/*.parquet', hive_partitioning = true)""")
con.sql("""SELECT count(*) AS baris, count(DISTINCT transaksi_id) AS unik,
                  count(DISTINCT wilayah) AS wilayah, min(tanggal), max(tanggal),
                  round(sum(total) / 1e9, 1) AS omzet_miliar
           FROM bersih""").show()

con.sql("""SELECT count(*) AS baris_ditolak, round(100 * count(*) / (SELECT count(*) FROM bersih), 2) AS persen
           FROM read_parquet('data/ditolak/*/*.parquet')""").show()

# %% [markdown]
# ### Mengapa perlu lapisan agregat?
# Dashboard P10 menjalankan kueri setiap kali filter berubah. Jika tabel ringkasan sudah disiapkan **oleh pipeline** (sekali sehari), dashboard cukup membaca ribuan baris, bukan ratusan ribu.

# %%
kueri = """
    SELECT date_trunc('month', tanggal) AS bulan, wilayah, sum({kolom})::BIGINT AS omzet
    FROM {sumber} GROUP BY ALL ORDER BY ALL
"""
for nama, sumber, kolom in [("bersih (semua transaksi)", "bersih", "total"),
                            ("agregat/omzet_harian", "'data/agregat/omzet_harian.parquet'", "omzet")]:
    t0 = time.perf_counter()
    for _ in range(20):
        hasil_q = con.sql(kueri.format(sumber=sumber, kolom=kolom)).pl()
    ms = (time.perf_counter() - t0) / 20 * 1000
    n_baris = con.sql(f"SELECT count(*) FROM {sumber}").fetchall()[0][0]
    print(f"{nama:28s}: membaca {n_baris:>7,} baris → {len(hasil_q)} baris hasil, {ms:5.1f} ms/kueri")

assert hasil_q.equals(con.sql(kueri.format(sumber="bersih", kolom="total")).pl()), "angka harus sama persis"
print("Hasil kedua cara identik ✓")

# %%
import plotly.express as px

harian = con.sql("""SELECT tanggal, sum(omzet) AS omzet FROM 'data/agregat/omzet_harian.parquet'
                    GROUP BY 1 ORDER BY 1""").pl()
px.line(harian, x="tanggal", y="omzet", title="Omzet harian Q1 2025 (dari lapisan agregat)",
        labels={"tanggal": "", "omzet": "Omzet (Rp)"})

# %% [markdown]
# Pola gigi gergaji adalah efek akhir pekan, dan trennya naik sepanjang kuartal. Grafik ini hanya membutuhkan 90 titik.

# %% [markdown]
# ---
# ## Bagian 6: Troubleshooting — Merusak Pipeline dengan Sengaja
#
# Pipeline yang baik **gagal dengan keras dan jelas**: berhenti, menulis log yang menjelaskan masalah, dan mengembalikan **kode keluar ≠ 0** agar penjadwal (cron, GitHub Actions) tahu ada yang salah.
#
# | Kode keluar | Arti di `src/pipeline.py` |
# |:-:|---|
# | 0 | Sukses |
# | 1 | Error lain, misalnya file sumber tidak ditemukan |
# | 2 | Skema sumber berubah (kolom wajib hilang) |
# | 3 | Kualitas data di bawah ambang (*quality gate*) |
# | 137 | (Docker) proses dibunuh karena kehabisan memori (OOM) |
#
# ### 6a. Skema berubah (*schema drift*)
# Tim sistem kasir mengganti nama kolom `harga_satuan` menjadi `harga` pada ekspor 1 April tanpa memberi tahu.

# %%
src_maret = lok.file_sumber(date(2025, 3, 31)).read_text()
lok.file_sumber(date(2025, 4, 1)).write_text(
    src_maret.replace("harga_satuan", "harga", 1).replace("2025-03-31", "2025-04-01").replace("20250331", "20250401"))
jalankan_cli()

# %% [markdown]
# Pesan error menyebut **file**, **kolom yang hilang**, dan **kolom yang ada**. Inilah gunanya validasi skema di tahap Extract. Tanpa validasi, error akan muncul jauh di dalam SQL sebagai `Binder Error: column "harga_satuan" not found`, yang jauh lebih sulit dilacak.
#
# Perbaikannya ada dua pilihan: minta sumber kembali ke skema lama, atau tambahkan pemetaan nama kolom di pipeline. Untuk demo, kita hapus file tersebut.

# %%
lok.file_sumber(date(2025, 4, 1)).unlink()
jalankan_cli()

# %% [markdown]
# ### 6b. Quality gate terlalu ketat? Konfigurasi lewat *environment variable*
# Ambang penolakan dibaca dari `PIPELINE_MAKS_DITOLAK` (default 5%). Kita uji dengan ambang 0,1% dan memaksa proses ulang 1 Januari.

# %%
jalankan_cli("--paksa", "--mulai", "2025-01-01", "--sampai", "2025-01-01",
             env={"PIPELINE_MAKS_DITOLAK": "0.001"})
print("Partisi lama tetap ada:", lok.partisi("bersih", date(2025, 1, 1)).exists())

# %% [markdown]
# Quality gate gagal **sebelum** partisi bersih ditimpa, sehingga data lama yang sudah benar tetap aman dan dashboard tidak menampilkan data rusak.
#
# > **Konfigurasi dan rahasia** (API key Kaggle, token HuggingFace, password database) **tidak boleh** ditulis di kode. Simpan di environment variable: berkas `.env` lokal yang masuk `.gitignore`, atau *Secrets* di GitHub/HF Spaces. `python-dotenv` sudah terpasang di container:
# > ```python
# > from dotenv import load_dotenv
# > load_dotenv()                       # baca .env (jika ada) ke os.environ
# > token = os.environ["HF_TOKEN"]      # gagal jelas jika belum di-set
# > ```

# %% [markdown]
# ### 6c. Daftar periksa troubleshooting
#
# | Gejala | Penyebab umum | Langkah pertama |
# |---|---|---|
# | `Exited (1)` / kode keluar ≠ 0 | Error di skrip | `docker logs <container>` atau baca log CI, cari baris `ERROR` / `Traceback` pertama |
# | `Tidak ada file sumber di /data/sumber` | Volume lupa dipasang atau path salah | Periksa `-v "$(pwd)/...:/data"` dan jalankan dari folder yang benar |
# | `ModuleNotFoundError` di Docker/CI | Paket tidak ada di image/`requirements.txt` | Tambahkan paket dengan versi terkunci, lalu build ulang |
# | `Exited (137)` | Kehabisan memori (OOM) | Proses per partisi, pakai DuckDB/Polars lazy, jangan `read_csv` semua ke RAM |
# | Berhasil di laptop, gagal di CI | Path absolut, file data tidak di-commit, versi berbeda | Pakai path relatif dan versi terkunci; data dibangkitkan atau diunduh di pipeline |
# | Angka dashboard dobel | Pipeline tidak idempoten (`INSERT` berulang) | Timpa partisi utuh, dedup berdasarkan kunci |

# %% [markdown]
# ---
# ## Bagian 7: Dockerization — Pipeline yang Reprodusibel
#
# Container JupyterLab kelas berukuran besar (±5 GB, berisi semua materi). Untuk menjalankan pipeline secara terjadwal, kita membuat **image kecil** yang hanya berisi Python, DuckDB, dan folder `src/`.

# %%
print(Path("Dockerfile").read_text())
print("--- .dockerignore ---")
print(Path(".dockerignore").read_text())

# %% [markdown]
# ### Build & run (dari terminal **laptop**, di folder `bigdata-kuliah`)
# Perintah `docker` tidak tersedia di dalam JupyterLab, jadi bagian ini dijalankan dari terminal laptop.
#
# ```bash
# # 1. Build image (±20 detik, ±300 MB)
# docker build -t pipeline-p11 notebooks/P11_pipeline/proyek
#
# # 2. Jalankan: folder data di laptop dipasang ke /data di container
# docker run --rm -v "$(pwd)/notebooks/P11_pipeline/proyek/data:/data" pipeline-p11 --paksa --mulai 2025-03-30
#
# # 3. Coba LUPA memasang volume → kode keluar 1, "Tidak ada file sumber di /data/sumber"
# docker run --rm pipeline-p11; echo "kode keluar: $?"
# ```
# Windows PowerShell: ganti `$(pwd)` dengan `${PWD}`, dan `echo $?` dengan `echo $LASTEXITCODE`.
#
# | Instruksi | Fungsi |
# |---|---|
# | `FROM python:3.12-slim` | Image dasar kecil (bukan `latest`, agar versi Python tetap) |
# | `WORKDIR /app` | Folder kerja di dalam container |
# | `COPY requirements.txt .` + `RUN pip install -r` | Pasang dependensi dengan **versi terkunci** (`duckdb==2.0.0`) |
# | `COPY src/ src/` | Salin kode, **bukan** data, test, atau dashboard (`.dockerignore`) |
# | `ENV PIPELINE_DATA_DIR=/data` | Konfigurasi lewat environment variable |
# | `ENTRYPOINT ["python", "src/pipeline.py"]` | Argumen `docker run ... --sampai X` diteruskan ke skrip |
#
# > **Urutan layer penting:** `pip install` diletakkan sebelum `COPY src/`. Jika hanya kode yang berubah, Docker memakai ulang layer `pip install` dari cache, sehingga build ulang hanya butuh beberapa detik.

# %% [markdown]
# ---
# ## Bagian 8: Test Otomatis dan CI dengan GitHub Actions
#
# `tests/test_pipeline.py` berisi 6 test yang memakai **folder sementara** (`tmp_path`), sehingga tidak mengganggu `data/`:
# - kontrak data bersih (unik, wilayah baku, nilai valid),
# - format `Rp125.000` terbaca dan rating kosong menjadi NULL,
# - idempoten dan inkremental,
# - skema berubah menghentikan pipeline,
# - quality gate tidak menerbitkan partisi,
# - kode keluar CLI.

# %%
# sama dengan mengetik di terminal (dari folder proyek/):  python -m pytest -q   lalu   ruff check .
r = subprocess.run([sys.executable, "-m", "pytest", "-q", "--color=no"],
                   capture_output=True, text=True, check=False)
print(r.stdout[-1500:] or r.stderr[-1500:])

r = subprocess.run(["ruff", "check", "--no-cache", "."],
                   capture_output=True, text=True, check=False, env={**os.environ, "NO_COLOR": "1"})
print("ruff:", (r.stdout or r.stderr).strip())

# %% [markdown]
# ### Workflow GitHub Actions
# File YAML di `.github/workflows/` dijalankan GitHub di mesin Ubuntu bersih setiap ada *push* atau *pull request*. Jika ada test gagal, PR diberi tanda ❌ sebelum di-merge.
#
# Proyek contoh sudah berisi workflow lengkap di `proyek/.github/workflows/pipeline.yml`:

# %%
print(Path(".github/workflows/pipeline.yml").read_text())

# %% [markdown]
# Hal yang perlu diperhatikan:
# - `cron` di GitHub Actions memakai **UTC**, jadi 08:00 WIB ditulis `0 1 * * *`. Jadwal bisa terlambat beberapa menit saat GitHub sibuk.
# - `needs: uji` membentuk **ketergantungan**: pipeline hanya jalan jika test lolos.
# - Token HF dibaca dari `secrets.HF_TOKEN`. Isi secret tidak pernah tampil di log. Nama dataset dan Space bukan rahasia, jadi disimpan di `vars` (tab *Variables*).
# - Mesin CI **kosong** setiap kali dijalankan, jadi data harus dibangkitkan atau diunduh di dalam workflow. Inilah alasan pipeline harus bisa dijalankan dari nol dengan satu perintah.
#
# > **Mengapa workflow ini tidak berjalan di repo kuliah?** GitHub hanya membaca `.github/workflows/` di **akar repositori**. Di sini foldernya berada di dalam `notebooks/P11_pipeline/proyek/`, jadi hanya menjadi contoh. Untuk melihatnya berjalan, salin `proyek/` menjadi repo sendiri: langkahnya ada di `proyek/README.md`.
#
# ### Rilis ke HuggingFace: data dan aplikasi dipisah
#
# Job `jalankan` merilis **dua hal** dengan dua perintah `hf upload`:
#
# | Yang dirilis | Tujuan | Berubah | Akibat |
# |---|---|---|---|
# | `data/agregat/` | HF **Datasets** (`--repo-type dataset`) | Setiap hari | Dashboard membaca data baru lewat `hf://`, tanpa build ulang |
# | `dashboard/` | HF **Space** (`--repo-type space`) | Saat kode dashboard diubah | Space membangun ulang image dari `dashboard/Dockerfile` |
#
# Dashboard mengikuti pola P10: `dashboard/app.py` berisi tampilan, `dashboard/queries.py` berisi kueri DuckDB dan tidak meng-import Streamlit, sehingga bisa dicoba langsung di notebook. Sumber data dipilih dari environment variable `HF_DATASET`. Variabel ini diisi di Space, dan kosong di laptop sehingga dashboard membaca hasil pipeline lokal:

# %%
sys.path.insert(0, "dashboard")
import queries as q  # noqa: E402

print("Sumber data:", Path(q.sumber_agregat()).relative_to(Path.cwd()))
con_dash = q.buat_koneksi()
where, params = q.bangun_filter(wilayah=["Bali"], kategori=["Fashion"])
print(where, params)
print(q.query_kpi(con_dash, where, params))

# %% [markdown]
# Coba dashboard secara lokal dari terminal JupyterLab, lalu buka http://localhost:8501:
# ```bash
# cd ~/work/notebooks/P11_pipeline/proyek
# streamlit run dashboard/app.py --server.port 8501 --server.address 0.0.0.0
# ```

# %% [markdown]
# ---
# ## Bagian 9: Orkestrasi — Dari Satu Skrip ke DAG
#
# Pipeline di dunia kerja terdiri dari banyak tugas yang saling bergantung. Ketergantungan itu digambarkan sebagai **DAG** (*Directed Acyclic Graph*): panah menunjukkan urutan, dan tidak boleh ada siklus.

# %%
import graphviz
from IPython.display import display

dag = graphviz.Digraph(graph_attr={"rankdir": "LR", "bgcolor": "transparent"},
                       node_attr={"shape": "box", "style": "rounded,filled", "fontname": "Helvetica",
                                  "fillcolor": "#eff6ff", "color": "#2c6496"})
for nama, label in [("unduh", "unduh\nCSV harian"), ("raw", "extract_load\n→ raw/"),
                    ("cek", "validasi skema"), ("trans", "transform\n→ bersih/ & ditolak/"),
                    ("gate", "quality gate"), ("agg", "bangun_agregat\n→ agregat/"),
                    ("upload", "hf upload agregat\n→ HF Datasets"), ("dash", "dashboard\ndi HF Space")]:
    dag.node(nama, label)
dag.node("test", "pytest + ruff\n(CI)", fillcolor="#fef9c3", color="#ca8a04")
dag.node("rilis", "hf upload dashboard/\n→ HF Space", fillcolor="#fef9c3", color="#ca8a04")
dag.edges([("unduh", "raw"), ("raw", "cek"), ("cek", "trans"), ("trans", "gate"), ("gate", "agg"),
           ("agg", "upload"), ("upload", "dash"), ("test", "unduh"), ("rilis", "dash")])
display(dag)

# %% [markdown]
# | Alat | Cara kerja | Cocok untuk |
# |---|---|---|
# | **cron** | Menjalankan perintah sesuai jadwal di satu server | Satu skrip sederhana |
# | **GitHub Actions** | Workflow YAML, `schedule` + `needs` | Proyek kecil di GitHub (Tugas 2) |
# | **Apache Airflow** | DAG dalam Python, scheduler + web UI | Standar industri, ratusan pipeline |
# | **Prefect / Dagster** | Dekorator `@flow`/`@task` atau `@asset` di Python | Tim data modern, mudah diuji lokal |
#
# Contoh pipeline yang sama dalam **Prefect** (tidak dijalankan, hanya ilustrasi):
# ```python
# from prefect import flow, task
#
# @task(retries=3, retry_delay_seconds=60)
# def unduh(tanggal): ...
#
# @task
# def proses(tanggal): pipeline.extract_load(...); pipeline.transform(...)
#
# @flow(log_prints=True)
# def harian(tanggal):
#     unduh(tanggal)
#     proses(tanggal)
#     pipeline.bangun_agregat(...)
# ```
# Orkestrator menambahkan *retry* otomatis, riwayat run, notifikasi saat gagal, dan *backfill* (memproses ulang rentang tanggal lama). Namun inti pipeline-nya tetap sama: **fungsi yang idempoten dengan input dan output yang jelas**.

# %% [markdown]
# ---
# ## Bagian 10: Tantangan Praktikum
#
# **Tantangan 1 — Aturan kualitas baru.**
# Tambahkan aturan `'metode bayar tidak dikenal'` di `SQL_TRANSFORM` (5 metode valid ada di `sumber_data.METODE_BAYAR`). Tulis test baru di `tests/test_pipeline.py` dengan CSV kecil berisi `metode_bayar = 'Bitcoin'`, lalu pastikan `python -m pytest -q` lolos.
#
# **Tantangan 2 — Tabel agregat kedua.**
# Tambahkan `agregat/pola_jam.parquet` (hari dalam minggu × jam → jumlah transaksi) di `bangun_agregat()`, tambahkan kuerinya di `dashboard/queries.py`, lalu tampilkan sebagai heatmap di `dashboard/app.py`.
#
# **Tantangan 3 — Backfill bulan April dengan Docker** (terminal laptop):
# ```bash
# # bangkitkan sumber April memakai image yang sama, dengan entrypoint lain
# docker run --rm -v "$(pwd)/notebooks/P11_pipeline/proyek/data:/data" --entrypoint python \
#     pipeline-p11 src/sumber_data.py --mulai 2025-04-01 --sampai 2025-04-30
# docker run --rm -v "$(pwd)/notebooks/P11_pipeline/proyek/data:/data" pipeline-p11
# ```
# Berapa tanggal yang diproses dan berapa yang dilewati? Jelaskan mengapa.
#
# **Tantangan 4 — Jalankan CI/CD sungguhan.**
# Ikuti `proyek/README.md`: salin `proyek/` menjadi repo GitHub sendiri, buat Dataset dan Space di HuggingFace, isi `HF_TOKEN`, `HF_DATASET`, dan `HF_SPACE`, lalu tekan **Run workflow**. Buka URL Space dari HP.

# %%
# Ruang kerja tantangan


# %% [markdown]
# ---
# ## Bagian 11: Penerapan ke Tugas 2 (Phase 2 → Phase 3)
#
# | `proyek/` P11 | Di repo Tugas 2 |
# |---|---|
# | `src/sumber_data.py` | Skrip unduh dataset tim (Kaggle/BPS/HF) → `data/raw/` |
# | `src/pipeline.py` | `src/pipeline.py`: bersihkan → Parquet terurut/berpartisi → tabel agregat |
# | `tests/test_pipeline.py` + `pyproject.toml` | `tests/test_pipeline.py`: minimal test kontrak data dan idempoten |
# | `.github/workflows/pipeline.yml` | `.github/workflows/lint_check.yml` (sudah ada di template) + `pytest` |
# | Lapisan agregat di HF Datasets | Dibaca `src/queries.py` dan dashboard di HF Spaces |
# | `dashboard/app.py` + `dashboard/queries.py` | `app.py` + `src/queries.py` |
# | `dashboard/` (Dockerfile, README ber-YAML) | Akar repo: di template Tugas 2, **seluruh repo** adalah isi Space |
#
# Karena di Tugas 2 akar repo adalah isi Space, langkah rilisnya menjadi `hf upload "$HF_SPACE" . . --repo-type space` (atau `git push` ke remote Space seperti di P10).
#
# `data/raw/` dan `data/processed/` sudah masuk `.gitignore` template. Yang di-commit adalah **skrip** untuk membuat data, bukan datanya.

# %% [markdown]
# ---
# ## Rangkuman
# 1. **ELT**: muat data mentah apa adanya, lalu transformasi dengan SQL. Data mentah bisa diproses ulang saat aturan berubah.
# 2. **Arsitektur berlapis**: raw → bersih (+ditolak) → agregat. Dashboard membaca lapisan agregat.
# 3. **Pipeline sebagai CLI**: argumen, logging ke stdout, dan **kode keluar** yang bermakna.
# 4. **Idempoten** (timpa partisi utuh, tulis atomik) dan **inkremental** (manifest + sha256).
# 5. **Fail fast**: validasi skema dan quality gate, baris buruk dikarantina dengan alasannya.
# 6. **Docker**: image kecil, versi terkunci, data dipasang lewat volume, konfigurasi lewat environment variable.
# 7. **CI/CD**: `pytest` + `ruff` di GitHub Actions setiap push, dan `schedule` untuk menjalankan pipeline harian, lalu merilis data ke HF Datasets dan dashboard ke HF Space.
