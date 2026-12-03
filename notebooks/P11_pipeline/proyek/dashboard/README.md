---
title: Dashboard Omzet Harian
emoji: 📊
colorFrom: blue
colorTo: green
sdk: docker
app_port: 8501
pinned: false
---

# Dashboard Omzet Harian (contoh Pertemuan 11)

Dashboard Streamlit yang membaca **lapisan agregat** hasil pipeline (`omzet_harian.parquet`). Seperti di Pertemuan 10, kode dibagi dua: `app.py` untuk tampilan dan `queries.py` untuk kueri DuckDB.

Blok YAML di atas adalah konfigurasi HuggingFace Spaces dan harus tetap di baris paling atas.

Sumber data ditentukan oleh environment variable `HF_DATASET`:

| `HF_DATASET` | Data dibaca dari |
|---|---|
| diisi, misalnya `username/transaksi-agregat` | `hf://datasets/username/transaksi-agregat/agregat/omzet_harian.parquet` |
| kosong | file lokal `../data/agregat/omzet_harian.parquet` (hasil `python src/pipeline.py`) |

Di Space, isi variabel ini lewat **Settings → Variables and secrets → New variable**.
