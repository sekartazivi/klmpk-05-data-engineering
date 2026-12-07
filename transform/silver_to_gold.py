"""
Silver -> Gold.

Membangun tabel siap analisis (agregat + star schema) dengan grain yang jelas:

- fact_transfer          : 1 baris per event transfer
- daily_transfer_summary : 1 baris per hari
- service_activity      : 1 baris per hari x layanan
- rekening_flow         : 1 baris per nomor rekening
- actor_activity        : 1 baris per hari x aktor (hash)
- dim_date, dim_service : dimensi

Idempoten: seluruh gold dibangun ulang dari silver.
"""
import json
import logging

import polars as pl

from .lake import buckets, clear_prefix, read_parquet, s3_client, write_parquet

log = logging.getLogger(__name__)

TRANSFER_EMPTY = {
    "transaksi_id": pl.Int64,
    "dari_rekening_id": pl.Int64,
    "ke_rekening_id": pl.Int64,
    "jumlah": pl.Int64,
    "request_id": pl.Utf8,
    "event_time": pl.Datetime("us", "UTC"),
}
AUDIT_EMPTY = {
    "service": pl.Utf8,
    "action": pl.Utf8,
    "outcome": pl.Utf8,
    "actor_hash": pl.Utf8,
    "ingested_at": pl.Datetime("us", "UTC"),
}


def run():
    client = s3_client()
    b = buckets()
    t = read_parquet(client, b["silver"], "transfers/")
    a = read_parquet(client, b["silver"], "audits/")
    if t is None:
        t = pl.DataFrame(schema=TRANSFER_EMPTY)
    if a is None:
        a = pl.DataFrame(schema=AUDIT_EMPTY)

    # ---- dimensi waktu ----
    if not t.is_empty():
        dmin = t["event_time"].min().date()
        dmax = t["event_time"].max().date()
        hari = pl.date_range(dmin, dmax, interval="1d", eager=True).alias("date_key")
        dim_date = hari.to_frame().with_columns(
            pl.col("date_key").dt.day().alias("day"),
            pl.col("date_key").dt.month().alias("month"),
            pl.col("date_key").dt.year().alias("year"),
            pl.col("date_key").dt.weekday().alias("weekday"),
            pl.col("date_key").dt.strftime("%A").alias("weekday_name"),
        )
    else:
        dim_date = pl.DataFrame(schema={"date_key": pl.Date, "day": pl.Int32, "month": pl.Int32, "year": pl.Int32, "weekday": pl.Int32, "weekday_name": pl.Utf8})

    dim_service = pl.DataFrame({"service_name": sorted(set(a["service"].drop_nulls().to_list()))}, schema={"service_name": pl.Utf8})

    # ---- fakta transfer ----
    fact_transfer = t.with_columns(pl.col("event_time").dt.date().alias("date_key")).select(
        pl.col("transaksi_id").alias("transfer_key"),
        "transaksi_id",
        "date_key",
        "dari_rekening_id",
        "ke_rekening_id",
        "jumlah",
        "request_id",
        "event_time",
    ).sort("transfer_key")

    daily = (
        t.with_columns(pl.col("event_time").dt.date().alias("day"))
        .group_by("day")
        .agg(
            pl.len().alias("jumlah_transfer"),
            pl.col("jumlah").sum().alias("total_nilai"),
            pl.col("jumlah").mean().round(2).alias("rata_rata_nilai"),
            pl.col("jumlah").max().alias("nilai_maksimum"),
            pl.col("dari_rekening_id").n_unique().alias("rekening_asal_unik"),
            pl.col("ke_rekening_id").n_unique().alias("rekening_tujuan_unik"),
        )
        .sort("day")
    )

    service_activity = (
        a.with_columns(pl.col("ingested_at").dt.date().alias("day"))
        .group_by(["day", "service"])
        .agg(
            pl.len().alias("total_aksi"),
            (pl.col("outcome") == "SUCCESS").sum().alias("sukses"),
            (pl.col("outcome") == "FAILED").sum().alias("gagal"),
        )
        .sort(["day", "service"])
    )

    keluar = t.group_by(pl.col("dari_rekening_id").alias("rekening_id")).agg(
        pl.col("jumlah").sum().alias("total_keluar"), pl.len().alias("jumlah_keluar")
    )
    masuk = t.group_by(pl.col("ke_rekening_id").alias("rekening_id")).agg(
        pl.col("jumlah").sum().alias("total_masuk"), pl.len().alias("jumlah_masuk")
    )
    rekening_flow = (
        keluar.join(masuk, on="rekening_id", how="full", coalesce=True)
        .with_columns(
            pl.col("total_keluar").fill_null(0),
            pl.col("total_masuk").fill_null(0),
            pl.col("jumlah_keluar").fill_null(0),
            pl.col("jumlah_masuk").fill_null(0),
        )
        .with_columns((pl.col("total_masuk") - pl.col("total_keluar")).alias("net_flow"))
        .sort("rekening_id")
    )

    actor_activity = (
        a.with_columns(pl.col("ingested_at").dt.date().alias("day"))
        .group_by(["day", "actor_hash"])
        .agg(pl.len().alias("jumlah_aksi"), (pl.col("outcome") == "FAILED").sum().alias("jumlah_gagal"))
        .sort(["day", "jumlah_aksi"], descending=[False, True])
    )

    manifest = {
        "generated_tables": {
            "fact_transfer": {"grain": "1 baris per event transfer", "rows": fact_transfer.height},
            "daily_transfer_summary": {"grain": "1 baris per hari", "rows": daily.height},
            "service_activity": {"grain": "1 baris per hari x layanan", "rows": service_activity.height},
            "rekening_flow": {"grain": "1 baris per rekening", "rows": rekening_flow.height},
            "actor_activity": {"grain": "1 baris per hari x aktor (hash)", "rows": actor_activity.height},
            "dim_date": {"grain": "1 baris per tanggal", "rows": dim_date.height},
            "dim_service": {"grain": "1 baris per layanan", "rows": dim_service.height},
        }
    }

    tables = {
        "dim_date": dim_date,
        "dim_service": dim_service,
        "fact_transfer": fact_transfer,
        "daily_transfer_summary": daily,
        "service_activity": service_activity,
        "rekening_flow": rekening_flow,
        "actor_activity": actor_activity,
    }
    clear_prefix(client, b["gold"], "")
    for name, df in tables.items():
        if df.is_empty():
            continue
        write_parquet(client, b["gold"], f"{name}/{name}.parquet", df)
    from .lake import put_bytes

    put_bytes(client, b["gold"], "_manifest.json", json.dumps(manifest, indent=2).encode(), "application/json")
    log.info("gold selesai: %s", {k: v.height for k, v in tables.items()})
    return {k: v.height for k, v in tables.items()}
