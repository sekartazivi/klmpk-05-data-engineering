"""
Uji data quality pada lapisan silver. Bila ada yang gagal, task Airflow gagal
dan pembaruan gold TIDAK dijalankan.

Uji: null, duplikat, rentang nilai, integritas referensi, kesegaran data,
domain nilai, dan kelengkapan trace id.
"""
import logging
import os
import sys
from datetime import datetime, timezone

import polars as pl

from transform.lake import buckets, read_parquet, s3_client

log = logging.getLogger(__name__)


class QualityError(Exception):
    pass


def run_checks():
    client = s3_client()
    b = buckets()
    t = read_parquet(client, b["silver"], "transfers/")
    a = read_parquet(client, b["silver"], "audits/")

    hasil = []

    def check(nama, ok, detail=""):
        hasil.append((nama, bool(ok), detail))
        print(f"[{'PASS' if ok else 'FAIL'}] {nama} - {detail}")

    # --- transfers ---
    if t is None or t.is_empty():
        check("transfer_ada_data", False, "silver transfers kosong")
    else:
        check("transfer_jumlah_tidak_null", t["jumlah"].null_count() == 0, f"null={t['jumlah'].null_count()}")
        check(
            "transfer_jumlah_rentang",
            bool(((t["jumlah"] > 0) & (t["jumlah"] <= 100_000_000_000)).all()),
            f"min={t['jumlah'].min()} max={t['jumlah'].max()}",
        )
        check("transfer_tanpa_duplikat", t["event_hash"].n_unique() == t.height, f"{t.height} baris, {t['event_hash'].n_unique()} unik")
        check(
            "transfer_request_id_terisi",
            bool((t["request_id"].str.len_chars() > 0).all()),
            f"kosong={(t['request_id'].str.len_chars() == 0).sum()}",
        )
        check(
            "transfer_rekening_berbeda",
            bool((t["dari_rekening_id"] != t["ke_rekening_id"]).all()),
            "rekening asal != tujuan",
        )

    # --- audits ---
    if a is None or a.is_empty():
        check("audit_ada_data", False, "silver audits kosong")
    else:
        check("audit_tanpa_duplikat", a["event_hash"].n_unique() == a.height, f"{a.height} baris")
        domain = set(a["outcome"].unique().to_list())
        check("audit_domain_outcome", domain <= {"SUCCESS", "FAILED"}, f"nilai={sorted(domain)}")
        check(
            "audit_request_id_terisi",
            bool((a["request_id"].str.len_chars() > 0).all()),
            f"kosong={(a['request_id'].str.len_chars() == 0).sum()}",
        )

    # --- integritas referensi: audit transfer.sukses -> fakta transfer ---
    if t is not None and a is not None and not t.is_empty() and not a.is_empty():
        ids = set(t["transaksi_id"].to_list())
        rusak = []
        for eid in a.filter(pl.col("action") == "transfer.sukses")["entity_id"].to_list():
            try:
                if int(eid) not in ids:
                    rusak.append(eid)
            except (TypeError, ValueError):
                rusak.append(eid)
        check("referential_audit_ke_transfer", len(rusak) == 0, f"referensi rusak={rusak[:5]}")

    # --- freshness ---
    times = []
    if t is not None and not t.is_empty():
        times.append(t["ingested_at"].max())
    if a is not None and not a.is_empty():
        times.append(a["ingested_at"].max())
    if times:
        terbaru = max(times)
        if terbaru.tzinfo is None:
            terbaru = terbaru.replace(tzinfo=timezone.utc)
        jam = (datetime.now(timezone.utc) - terbaru).total_seconds() / 3600
        batas = float(os.getenv("FRESHNESS_HOURS", "24"))
        check("freshness_data", jam <= batas, f"data terbaru {jam:.2f} jam lalu (batas {batas} jam)")
    else:
        check("freshness_data", False, "tidak ada data")

    # --- khusus demo: paksa gagal lewat Airflow Variable quality_fail_demo=true ---
    try:
        from airflow.models import Variable

        if str(Variable.get("quality_fail_demo", default_var="false")).lower() == "true":
            check("demo_kegagalan_disengaja", False, "Variable quality_fail_demo=true")
    except Exception:
        pass

    gagal = [h for h in hasil if not h[1]]
    if gagal:
        raise QualityError(f"{len(gagal)} uji data quality gagal: " + ", ".join(h[0] for h in gagal))
    print(f"\nSEMUA {len(hasil)} UJI DATA QUALITY LULUS")
    return len(hasil)


if __name__ == "__main__":
    try:
        run_checks()
    except QualityError as exc:
        print(exc)
        sys.exit(1)
