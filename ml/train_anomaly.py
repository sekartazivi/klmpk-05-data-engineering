"""
ML (nilai lebih): deteksi anomali transfer dengan Isolation Forest dari data silver,
lalu menyimpan skor ke warehouse (gold.ml_transfer_anomaly) dan model ke MinIO.
Dashboard menampilkan hasilnya.
"""
import io
import logging
import os

import joblib
import polars as pl
from sklearn.ensemble import IsolationForest
from sqlalchemy import create_engine, text

from transform.lake import buckets, read_parquet, s3_client

log = logging.getLogger(__name__)

SKEMA_KOSONG = {
    "transaksi_id": pl.Int64,
    "jumlah": pl.Int64,
    "anomaly_score": pl.Float64,
    "is_anomaly": pl.Boolean,
}


def run(min_rows=8):
    client = s3_client()
    b = buckets()
    t = read_parquet(client, b["silver"], "transfers/")
    engine = create_engine(os.environ["WAREHOUSE_DSN"])
    with engine.begin() as conn:
        conn.execute(text("CREATE SCHEMA IF NOT EXISTS gold"))

    if t is None or t.height < min_rows:
        log.warning("data transfer belum cukup (%s baris), ML dilewati", 0 if t is None else t.height)
        pl.DataFrame(schema=SKEMA_KOSONG).to_pandas().to_sql(
            "ml_transfer_anomaly", engine, schema="gold", if_exists="replace", index=False
        )
        return {"rows": 0}

    X = t.select(
        pl.col("jumlah").cast(pl.Float64).alias("jumlah"),
        pl.col("event_time").dt.hour().cast(pl.Float64).alias("jam"),
        (pl.col("jumlah").cast(pl.Float64) + 1).log().alias("log_jumlah"),
    ).to_numpy()

    model = IsolationForest(n_estimators=200, contamination="auto", random_state=42)
    model.fit(X)
    skor = -model.score_samples(X)  # makin tinggi = makin anomali
    prediksi = model.predict(X) == -1

    out = (
        t.select(["transaksi_id", "jumlah"])
        .with_columns(pl.Series("anomaly_score", skor), pl.Series("is_anomaly", prediksi))
        .sort("anomaly_score", descending=True)
    )
    out.to_pandas().to_sql("ml_transfer_anomaly", engine, schema="gold", if_exists="replace", index=False)

    buf = io.BytesIO()
    joblib.dump(model, buf)
    client.put_object(Bucket=b["state"], Key="models/isolation_forest.joblib", Body=buf.getvalue())
    log.info("ML selesai: %d transfer diskor, %d anomali", out.height, int(prediksi.sum()))
    return {"rows": out.height, "anomalies": int(prediksi.sum())}
