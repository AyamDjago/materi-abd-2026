# Image dashboard untuk HuggingFace Spaces (SDK Docker, port 8501).
# Folder dashboard/ inilah yang diunggah ke Space oleh .github/workflows/pipeline.yml.
FROM python:3.12-slim

# HF Spaces menjalankan container sebagai user ber-UID 1000, bukan root
RUN useradd -m -u 1000 user
USER user
ENV HOME=/home/user \
    PATH=/home/user/.local/bin:$PATH
WORKDIR /home/user/app

COPY --chown=user requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Ekstensi DuckDB untuk membaca hf://, dipasang saat build agar start-up cepat
RUN python -c "import duckdb; duckdb.execute('INSTALL httpfs')"

COPY --chown=user . .

EXPOSE 8501

ENTRYPOINT ["streamlit", "run", "app.py", "--server.port=8501", "--server.address=0.0.0.0"]
