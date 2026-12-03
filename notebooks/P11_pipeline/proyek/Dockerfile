# Image pipeline P11: kecil, hanya berisi yang dibutuhkan pipeline (bukan seluruh JupyterLab).
# Build & run dari terminal LAPTOP, di folder bigdata-kuliah:
#   docker build -t pipeline-p11 notebooks/P11_pipeline/proyek
#   docker run --rm -v "$(pwd)/notebooks/P11_pipeline/proyek/data:/data" pipeline-p11 --sampai 2025-01-31
FROM python:3.12-slim

WORKDIR /app

# Versi dikunci di requirements.txt agar hasil build hari ini sama dengan build bulan depan
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ src/

# Data TIDAK dimasukkan ke image: folder /data dipasang (mount) saat docker run
ENV PIPELINE_DATA_DIR=/data \
    PYTHONUNBUFFERED=1

ENTRYPOINT ["python", "src/pipeline.py"]
