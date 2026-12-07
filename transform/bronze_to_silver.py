"""
Bronze -> Silver.

- membersihkan dan mengetik data (angka, timestamp),
- membuang duplikat (event_hash),
- menstandarkan kode (service/action lowercase, outcome SUCCESS/FAILED),
- menyamarkan data pribadi (PII),
- menulis Parquet berpartisi tanggal ke silver.

Idempoten: silver dibangun ulang dari seluruh bronze, sehingga dijalankan
ulang menghasilkan data yang sama (tidak menggandakan baris).
"""
import hashlib
import json
import logging
from datetime import datetime, timezone

import polars as pl

from .lake import buckets, clear_prefix, read_json_docs, s3_client, write_parquet

log = logging.getLogger(__name__)

TRANSFER_SCHEMA = {
    "event_hash": pl.Utf8,
    "transaksi_id": pl.Int64,
    "dari_rekening_id": pl.Int64,
    "ke_rekening_id": pl.Int64,
    "jumlah": pl.Int64,
    "request_id": pl.Utf8,
    "event_time": pl.Datetime("us", "UTC"),
    "source": pl.Utf8,
    "ingested_at": pl.Datetime("us", "UTC"),
}

AUDIT_SCHEMA = {
    "event_hash": pl.Utf8,
    "request_id": pl.Utf8,
    "service": pl.Utf8,
    "actor_masked": pl.Utf8,
    "actor_hash": pl.Utf8,
    "source_ip": pl.Utf8,
    "action": pl.Utf8,
    "entity": pl.Utf8,
    "entity_id": pl.Utf8,
    "outcome": pl.Utf8,
    "before_json": pl.Utf8,
    "after_json": pl.Utf8,
    "ingested_at": pl.Datetime("us", "UTC"),
}

PII_FIELDS = {"nik", "email", "no_hp", "nama", "alamat", "tanggal_lahir", "phone", "name", "hp"}
OUTCOME = {"sukses": "SUCCESS", "gagal": "FAILED", "success": "SUCCESS", "failed": "FAILED"}


def parse_time(value):
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        return None


def canonical_hash(source, payload):
    raw = source + "|" + json.dumps(payload, sort_keys=True, ensure_ascii=False, default=str)
    return hashlib.sha256(raw.encode()).hexdigest()


def mask_value(field, value):
    if not isinstance(value, str) or not value:
        return value
    f = field.lower()
    if f == "email":
        local, _, domain = value.partition("@")
        return (local[:1] + "***@" + domain) if domain else "***"
    if f in {"nik", "no_hp", "phone", "hp"}:
        return value[:2] + "*" * max(0, len(value) - 4) + value[-2:]
    if f in {"nama", "name"}:
        return value[:1] + "***"
    return "***"


def mask_pii(obj):
    if isinstance(obj, dict):
        out = {}
        for key, value in obj.items():
            if key.lower() in PII_FIELDS and isinstance(value, (str, int)):
                out[key] = mask_value(key, str(value))
            else:
                out[key] = mask_pii(value)
        return out
    if isinstance(obj, list):
        return [mask_pii(x) for x in obj]
    return obj


def mask_ip(ip):
    if not ip:
        return ""
    host = ip.split(":")[0]
    parts = host.split(".")
    if len(parts) == 4:
        return ".".join(parts[:2] + ["*", "*"])
    return "***"


def to_json(value):
    if value is None:
        return None
    return json.dumps(mask_pii(value), ensure_ascii=False, default=str)


def run():
    client = s3_client()
    b = buckets()
    docs = read_json_docs(client, b["bronze"])
    log.info("membaca %d dokumen bronze", len(docs))

    transfers, audits = [], []
    for doc in docs:
        source = doc.get("_source", "")
        payload = doc.get("payload") or {}
        ingested = parse_time(doc.get("_ingested_at"))
        event_hash = canonical_hash(source, payload)

        if source == "transfer.completed":
            transfers.append(
                {
                    "event_hash": event_hash,
                    "transaksi_id": int(payload.get("transaksi_id") or 0),
                    "dari_rekening_id": int(payload.get("dari_rekening_id") or 0),
                    "ke_rekening_id": int(payload.get("ke_rekening_id") or 0),
                    "jumlah": int(payload.get("jumlah") or 0),
                    "request_id": str(payload.get("request_id") or ""),
                    "event_time": parse_time(payload.get("waktu")) or ingested,
                    "source": source,
                    "ingested_at": ingested,
                }
            )
        elif source == "audit.events":
            actor = str(payload.get("actor") or "")
            audits.append(
                {
                    "event_hash": event_hash,
                    "request_id": str(payload.get("request_id") or ""),
                    "service": str(payload.get("service") or "unknown").strip().lower(),
                    "actor_masked": mask_value("nama", actor),
                    "actor_hash": hashlib.sha256(actor.strip().lower().encode()).hexdigest()[:16],
                    "source_ip": mask_ip(str(payload.get("source_ip") or "")),
                    "action": str(payload.get("action") or "unknown").strip().lower(),
                    "entity": str(payload.get("entity") or "").strip().lower(),
                    "entity_id": str(payload.get("entity_id") or ""),
                    "outcome": OUTCOME.get(str(payload.get("outcome") or "").lower(), "UNKNOWN"),
                    "before_json": to_json(payload.get("before")),
                    "after_json": to_json(payload.get("after")),
                    "ingested_at": ingested,
                }
            )

    df_t = (pl.DataFrame(transfers, schema=TRANSFER_SCHEMA) if transfers else pl.DataFrame(schema=TRANSFER_SCHEMA)).unique(subset=["event_hash"])
    df_a = (pl.DataFrame(audits, schema=AUDIT_SCHEMA) if audits else pl.DataFrame(schema=AUDIT_SCHEMA)).unique(subset=["event_hash"])

    clear_prefix(client, b["silver"], "transfers/")
    clear_prefix(client, b["silver"], "audits/")

    for table, df, time_col in (("transfers", df_t, "event_time"), ("audits", df_a, "ingested_at")):
        if df.is_empty():
            continue
        df = df.with_columns(pl.col(time_col).dt.strftime("%Y-%m-%d").alias("dt"))
        for dt in df["dt"].unique().sort().to_list():
            part = df.filter(pl.col("dt") == dt).drop("dt")
            write_parquet(client, b["silver"], f"{table}/dt={dt}/part-000.parquet", part)
        log.info("silver %s: %d baris, %d partisi", table, df.height, df["dt"].n_unique())

    return {"transfers": df_t.height, "audits": df_a.height}
