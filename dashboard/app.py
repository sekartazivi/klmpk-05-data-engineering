import os

import altair as alt
import pandas as pd
import streamlit as st
from sqlalchemy import create_engine, text

st.set_page_config(page_title="Bank Syariah Data Platform", page_icon="🏦", layout="wide")


@st.cache_resource
def get_engine():
    return create_engine(os.environ["WAREHOUSE_DSN"], pool_pre_ping=True)


@st.cache_data(ttl=30)
def query(sql: str) -> pd.DataFrame:
    with get_engine().connect() as conn:
        return pd.read_sql(text(sql), conn)


def safe_query(sql: str) -> pd.DataFrame:
    try:
        return query(sql)
    except Exception:
        st.info("Tabel gold belum tersedia. Jalankan DAG medallion_pipeline di Airflow terlebih dahulu.")
        return pd.DataFrame()


def rupiah(n) -> str:
    return "Rp" + f"{float(n or 0):,.0f}".replace(",", ".")


st.sidebar.title("Bank Syariah Data Platform")
st.sidebar.caption("UTS Data Engineering - Kelompok 5")
menu = st.sidebar.radio("Menu", ["Ringkasan", "Transfer", "Aktivitas Layanan", "ML Anomali", "Tentang Pipeline"])
if st.sidebar.button("Muat ulang data"):
    st.cache_data.clear()
    st.rerun()

st.sidebar.divider()
st.sidebar.markdown(
    "**Sumber data**\n\nEvent dari aplikasi UTS Sistem Terdistribusi kelompok 5 "
    "(NATS) -> bronze -> silver -> gold -> warehouse PostgreSQL."
)

if menu == "Ringkasan":
    st.title("Ringkasan Operasional")
    st.caption("Pertanyaan bisnis: berapa volume dan nilai transfer per hari, dan apakah ada aktivitas tak wajar?")

    daily = safe_query("SELECT * FROM gold.daily_transfer_summary ORDER BY day")
    audit_actor = safe_query("SELECT * FROM gold.actor_activity ORDER BY jumlah_gagal DESC, jumlah_aksi DESC LIMIT 10")
    ml = safe_query("SELECT count(*) AS total, count(*) FILTER (WHERE is_anomaly) AS anomali FROM gold.ml_transfer_anomaly")

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Total transfer", int(daily["jumlah_transfer"].sum()) if not daily.empty else 0)
    c2.metric("Total nilai", rupiah(daily["total_nilai"].sum()) if not daily.empty else "Rp0")
    c3.metric("Hari aktif", len(daily))
    c4.metric("Anomali ML", int(ml["anomali"].iloc[0]) if not ml.empty else 0)

    if not daily.empty:
        daily["day"] = pd.to_datetime(daily["day"])
        nilai = (
            alt.Chart(daily)
            .mark_area(line={"color": "#1f7a4d"}, color=alt.Gradient(
                gradient="linear",
                stops=[alt.GradientStop(color="#bfe3cd", offset=0), alt.GradientStop(color="#ffffff", offset=1)],
                x1=1, x2=1, y1=1, y2=0,
            ))
            .encode(x=alt.X("day:T", title="Tanggal"), y=alt.Y("total_nilai:Q", title="Nilai transfer (Rp)"),
                    tooltip=["day:T", "jumlah_transfer:Q", "total_nilai:Q"])
            .properties(height=300, title="Nilai transfer per hari")
        )
        jumlah = (
            alt.Chart(daily)
            .mark_bar(color="#b98a2f")
            .encode(x=alt.X("day:T", title="Tanggal"), y=alt.Y("jumlah_transfer:Q", title="Jumlah transfer"))
            .properties(height=300, title="Jumlah transfer per hari")
        )
        st.altair_chart(nilai, use_container_width=True)
        st.altair_chart(jumlah, use_container_width=True)
        st.subheader("Tabel agregat harian")
        st.dataframe(daily, use_container_width=True)
    else:
        st.empty()

    if not audit_actor.empty:
        st.subheader("Aktor paling aktif (nama disamarkan, di-hash di silver)")
        st.dataframe(audit_actor, use_container_width=True)

elif menu == "Transfer":
    st.title("Analisis Transfer")
    st.caption("Pertanyaan bisnis: rekening mana yang paling aktif dan seberapa besar arus dananya?")

    flow = safe_query("SELECT * FROM gold.rekening_flow ORDER BY total_keluar DESC")
    fact = safe_query("SELECT * FROM gold.fact_transfer ORDER BY event_time DESC")

    if not flow.empty:
        top = flow.head(15).copy()
        top["rekening"] = top["rekening_id"].astype(str)
        chart = (
            alt.Chart(top)
            .transform_fold(["total_masuk", "total_keluar"], as_=["arah", "nilai"])
            .mark_bar()
            .encode(
                x=alt.X("rekening:N", sort="-y", title="Rekening"),
                y=alt.Y("nilai:Q", title="Nilai (Rp)"),
                color=alt.Color("arah:N", scale=alt.Scale(range=["#1f7a4d", "#b3372f"]), title="Arah"),
                xOffset="arah:N",
                tooltip=["rekening:N", "arah:N", "nilai:Q"],
            )
            .properties(height=320, title="15 rekening teraktif: dana masuk vs keluar")
        )
        st.altair_chart(chart, use_container_width=True)
        st.subheader("Arus per rekening")
        st.dataframe(flow, use_container_width=True)

    if not fact.empty:
        st.subheader("Jelajahi transfer")
        maks = int(fact["jumlah"].max())
        minimum = st.slider("Nilai minimum transfer", 0, maks, 0, step=max(1, maks // 50))
        st.dataframe(fact[fact["jumlah"] >= minimum], use_container_width=True)

elif menu == "Aktivitas Layanan":
    st.title("Aktivitas Layanan & Audit")
    st.caption("Pertanyaan bisnis: layanan mana yang paling sibuk dan di mana aksi gagal terjadi?")

    sa = safe_query("SELECT * FROM gold.service_activity ORDER BY day")
    actor = safe_query("SELECT * FROM gold.actor_activity ORDER BY day DESC, jumlah_aksi DESC")

    if not sa.empty:
        sa["day"] = pd.to_datetime(sa["day"])
        chart = (
            alt.Chart(sa)
            .mark_bar()
            .encode(
                x=alt.X("day:T", title="Tanggal"),
                y=alt.Y("total_aksi:Q", title="Jumlah aksi", stack="zero"),
                color=alt.Color("service:N", title="Layanan"),
                tooltip=["day:T", "service:N", "total_aksi:Q", "sukses:Q", "gagal:Q"],
            )
            .properties(height=320, title="Aksi per layanan per hari")
        )
        st.altair_chart(chart, use_container_width=True)

        gagal = sa.groupby("service", as_index=False)[["total_aksi", "gagal"]].sum().sort_values("gagal", ascending=False)
        st.subheader("Rekap kegagalan per layanan")
        st.dataframe(gagal, use_container_width=True)

    if not actor.empty:
        st.subheader("Aktivitas per aktor (hash)")
        st.dataframe(actor, use_container_width=True)

elif menu == "ML Anomali":
    st.title("Deteksi Anomali Transfer (ML)")
    st.caption("Isolation Forest dilatih dari data silver; skor disimpan ke gold.ml_transfer_anomaly.")
    ml = safe_query("SELECT * FROM gold.ml_transfer_anomaly ORDER BY anomaly_score DESC")
    if not ml.empty:
        c1, c2, c3 = st.columns(3)
        c1.metric("Transfer diskor", len(ml))
        c2.metric("Ditandai anomali", int(ml["is_anomaly"].sum()))
        c3.metric("Skor tertinggi", f"{ml['anomaly_score'].max():.3f}")

        scatter = (
            alt.Chart(ml)
            .mark_circle(size=90, opacity=0.75)
            .encode(
                x=alt.X("jumlah:Q", title="Nilai transfer (Rp)", scale=alt.Scale(type="log")),
                y=alt.Y("anomaly_score:Q", title="Skor anomali"),
                color=alt.Color("is_anomaly:N", scale=alt.Scale(domain=[True, False], range=["#b3372f", "#1f7a4d"]), title="Anomali"),
                tooltip=["transaksi_id:Q", "jumlah:Q", "anomaly_score:Q", "is_anomaly:N"],
            )
            .properties(height=340, title="Sebaran skor anomali (sumbu nilai log)")
        )
        st.altair_chart(scatter, use_container_width=True)

        hist = (
            alt.Chart(ml)
            .mark_bar(color="#1f7a4d")
            .encode(x=alt.X("anomaly_score:Q", bin=alt.Bin(maxbins=25), title="Skor anomali"), y=alt.Y("count():Q", title="Jumlah transfer"))
            .properties(height=260, title="Distribusi skor anomali")
        )
        st.altair_chart(hist, use_container_width=True)
        st.dataframe(ml, use_container_width=True)
    else:
        st.info("Belum ada skor ML. Jalankan DAG (task ml_anomaly) setelah ada beberapa transfer.")

elif menu == "Tentang Pipeline":
    st.title("Tentang Pipeline")
    st.markdown(
        """
**Sumber data:** event NATS dari aplikasi UTS Sistem Terdistribusi kelompok 5
(`transfer.completed` dan `audit.events`), ditangkap collector lalu ditulis ke data lake.

| Lapisan | Isi | Format |
|---|---|---|
| Bronze | event mentah apa adanya + `_ingested_at`, `_source`, `_batch_id` | JSON di MinIO |
| Silver | bersih, tipe benar, tanpa duplikat, kode standar, PII disamarkan | Parquet berpartisi tanggal |
| Gold | tabel analitik (star schema + agregat) dengan grain jelas | Parquet + warehouse PostgreSQL |

**Orkestrasi:** Apache Airflow, DAG `medallion_pipeline` setiap 15 menit:
`bronze_to_silver -> quality_checks -> silver_to_gold -> load_warehouse -> ml_anomaly`.
Bila salah satu uji quality gagal, gold tidak diperbarui.

**Data quality (minimal 5 uji):** null, duplikat, rentang nilai, integritas referensi,
kesegaran data, domain outcome, dan kelengkapan trace id.

**Transformasi:** Python + Polars. **Broker:** NATS. **Data lake:** MinIO.
**Warehouse:** PostgreSQL. **Dashboard:** Streamlit. **ML:** Isolation Forest (scikit-learn).

**Traceability:** setiap event membawa `request_id` dari aplikasi sumber, sehingga satu
transaksi bank bisa dilacak dari log aplikasi sampai dashboard data ini.
        """
    )

st.sidebar.divider()
st.sidebar.caption("Data demo - bukan data nasabah asli.")
