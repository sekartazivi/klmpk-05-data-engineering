"""Muat gold dari data lake (Parquet) ke data warehouse PostgreSQL (skema gold)."""
import logging
import os

from sqlalchemy import create_engine, text

from .lake import buckets, read_parquet, s3_client

log = logging.getLogger(__name__)

TABLES = [
    "dim_date",
    "dim_service",
    "fact_transfer",
    "daily_transfer_summary",
    "service_activity",
    "rekening_flow",
    "actor_activity",
]


def run():
    client = s3_client()
    b = buckets()
    engine = create_engine(os.environ["WAREHOUSE_DSN"])
    with engine.begin() as conn:
        conn.execute(text("CREATE SCHEMA IF NOT EXISTS gold"))

    loaded = {}
    for name in TABLES:
        df = read_parquet(client, b["gold"], f"{name}/")
        if df is None or df.is_empty():
            log.warning("gold %s kosong, dilewati", name)
            continue
        df.to_pandas().to_sql(name, engine, schema="gold", if_exists="replace", index=False)
        loaded[name] = df.height
    log.info("warehouse dimuat: %s", loaded)
    return loaded
