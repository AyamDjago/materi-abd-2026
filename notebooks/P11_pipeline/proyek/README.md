# Proyek Contoh: Pipeline ELT Transaksi Harian

Contoh proyek data pipeline untuk **Pertemuan 11**. Folder ini disusun seperti repositori sungguhan, sehingga bisa disalin menjadi repo GitHub sendiri untuk mencoba alur lengkapnya:

```text
push ke GitHub ─▶ GitHub Actions: ruff + pytest ─▶ pipeline terjadwal ─▶ agregat ke HF Datasets
                                                                      └▶ dashboard ke HF Space
```

## Struktur

```text
proyek/
├── .github/workflows/pipeline.yml   ← CI (lint + test) dan CD (pipeline harian + rilis ke HuggingFace)
├── src/
│   ├── sumber_data.py               ← simulasi sistem kasir: 1 file CSV kotor per hari
│   └── pipeline.py                  ← pipeline ELT: CSV → raw → bersih/ditolak → agregat
├── tests/test_pipeline.py           ← 6 test pytest
├── dashboard/                       ← isi HF Space (diunggah apa adanya)
│   ├── app.py                       ← tampilan Streamlit (frontend)
│   ├── queries.py                   ← kueri DuckDB ke lapisan agregat (backend), pola P10
│   ├── Dockerfile                   ← image dashboard (port 8501)
│   ├── requirements.txt
│   └── README.md                    ← blok YAML konfigurasi Space
├── Dockerfile                       ← image pipeline (±300 MB)
├── .dockerignore
├── requirements.txt                 ← dependensi pipeline, versi dikunci
├── pyproject.toml                   ← konfigurasi pytest dan ruff
├── .gitignore                       ← data/ dan .env tidak di-commit
└── data/                            ← dibuat pipeline: sumber/ raw/ bersih/ ditolak/ agregat/
```

Ada **dua Dockerfile** karena ada dua hal yang dirilis, dengan dependensi berbeda: pipeline (hanya DuckDB) dan dashboard (Streamlit + Plotly).

## Menjalankan secara lokal

Semua perintah dijalankan dari folder `proyek/`, di terminal JupyterLab container kelas:

```bash
cd ~/work/notebooks/P11_pipeline/proyek
python src/sumber_data.py                      # buat file sumber Jan–Mar 2025
python src/pipeline.py --sampai 2025-01-31     # proses sampai tanggal tertentu
python src/pipeline.py                         # proses sisanya (hanya yang baru/berubah)
python -m pytest -q                            # test
ruff check .                                   # lint
streamlit run dashboard/app.py --server.port 8501 --server.address 0.0.0.0
```

Image pipeline dibangun dari **terminal laptop** (perintah `docker` tidak ada di dalam JupyterLab), dari folder `bigdata-kuliah`:

```bash
docker build -t pipeline-p11 notebooks/P11_pipeline/proyek
docker run --rm -v "$(pwd)/notebooks/P11_pipeline/proyek/data:/data" pipeline-p11 --sampai 2025-01-31
```

## Mencoba alur GitHub Actions → HuggingFace

Workflow di `.github/workflows/` hanya dijalankan GitHub jika folder `.github/` berada di **akar repositori**. Di repo kuliah ini folder tersebut berada di dalam subfolder, jadi tidak pernah berjalan. Untuk mencobanya, jadikan `proyek/` repo tersendiri.

**1. Buat repo GitHub dari folder ini**

```bash
cp -r notebooks/P11_pipeline/proyek ~/pipeline-p11 && cd ~/pipeline-p11
rm -rf data
git init -b main && git add . && git commit -m "Proyek pipeline P11"
```

Buat repo kosong di GitHub, lalu `git remote add origin <url>` dan `git push -u origin main`. Job `uji` langsung berjalan di tab **Actions**.

**2. Siapkan HuggingFace**

1. Buat **Dataset** kosong, misalnya `username/transaksi-agregat` (Public).
2. Buat **Space**: SDK **Docker**, template *Blank*, misalnya `username/dashboard-transaksi`.
3. Di Space: **Settings → Variables and secrets → New variable**, nama `HF_DATASET`, nilai `username/transaksi-agregat`.
4. Buat token: **Settings → Access Tokens → Create new token**, tipe **Write**.

**3. Hubungkan GitHub ke HuggingFace**

Di repo GitHub: **Settings → Secrets and variables → Actions**.

| Tab | Nama | Nilai |
|---|---|---|
| Secrets | `HF_TOKEN` | token Write dari langkah 2 |
| Variables | `HF_DATASET` | `username/transaksi-agregat` |
| Variables | `HF_SPACE` | `username/dashboard-transaksi` |

Token adalah **rahasia** (Secrets, disamarkan di log). Nama dataset dan Space bukan rahasia (Variables).

**4. Jalankan**

Tab **Actions → Pipeline CI/CD → Run workflow**. Job `jalankan` akan menjalankan pipeline dari nol, mengunggah `data/agregat/` ke Dataset, lalu mengunggah isi `dashboard/` ke Space. Space membangun ulang image-nya secara otomatis (pantau tab **Logs** di Space). Setelah itu workflow berjalan sendiri setiap hari pukul 08:00 WIB.

## Yang perlu diperhatikan

- **Data dan aplikasi dirilis terpisah.** Data berubah setiap hari, kode dashboard jarang. Dashboard membaca Parquet langsung dari Dataset (`hf://`), jadi data baru tampil tanpa membangun ulang Space. `hf upload` tidak membuat commit jika isi `dashboard/` tidak berubah.
- **Mesin CI selalu kosong.** Tidak ada `data/` di sana, jadi pipeline harus bisa berjalan dari nol dengan satu perintah.
- **Jadwal `cron` memakai UTC** dan dihentikan GitHub jika repo tidak aktif selama 60 hari.
