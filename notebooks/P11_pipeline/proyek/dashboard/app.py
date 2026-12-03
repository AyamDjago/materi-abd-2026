"""Dashboard omzet harian — Pertemuan 11 (contoh rilis ke HuggingFace Space)

Tampilan (frontend) saja: semua kueri ada di queries.py, seperti pola Pertemuan 10.

Mencoba secara lokal (terminal JupyterLab, dari folder proyek/, setelah pipeline dijalankan):
    streamlit run dashboard/app.py --server.port 8501 --server.address 0.0.0.0
"""

import duckdb
import plotly.express as px
import streamlit as st

import queries as q

st.set_page_config(page_title="Dashboard Omzet Harian", page_icon="📊", layout="wide")


@st.cache_resource(ttl="1h")    # pipeline berjalan harian: muat ulang lapisan agregat tiap 1 jam
def get_koneksi():
    return q.buat_koneksi()


st.title("📊 Dashboard Omzet Harian")
st.caption(f"Sumber data: `{q.sumber_agregat()}`")

try:
    con = get_koneksi()
except duckdb.Error as e:   # tampilkan pesan yang bisa ditindaklanjuti, bukan traceback
    st.error(f"Lapisan agregat belum bisa dibaca: {e}")
    st.info("Lokal: jalankan `python src/pipeline.py` dulu. Di Space: periksa variabel `HF_DATASET`.")
    st.stop()

opsi = q.opsi_filter(con)
wilayah = st.sidebar.multiselect("Wilayah", opsi["wilayah"], placeholder="Semua wilayah")
kategori = st.sidebar.multiselect("Kategori", opsi["kategori"], placeholder="Semua kategori")
where, params = q.bangun_filter(wilayah, kategori)

kpi = q.query_kpi(con, where, params)
k1, k2, k3, k4 = st.columns(4)
k1.metric("Omzet", f"Rp {kpi['omzet'] / 1e9:,.2f} M")
k2.metric("Transaksi", f"{kpi['jumlah_transaksi']:,}")
k3.metric("Hari tercakup", kpi["jumlah_hari"])
k4.metric("Data terakhir", str(kpi["tanggal_terakhir"].date()))

st.plotly_chart(px.line(q.query_tren(con, where, params), x="tanggal", y="omzet", title="Omzet harian",
                        labels={"tanggal": "", "omzet": "Omzet (Rp)"}), width="stretch")

kiri, kanan = st.columns(2)
for kolom, dimensi in [(kiri, "wilayah"), (kanan, "kategori")]:
    kolom.plotly_chart(px.bar(q.query_per_dimensi(con, where, params, dimensi), x="omzet", y=dimensi,
                              orientation="h", title=f"Omzet per {dimensi}",
                              labels={dimensi: "", "omzet": "Omzet (Rp)"}), width="stretch")
