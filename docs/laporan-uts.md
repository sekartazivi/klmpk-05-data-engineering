# Laporan UTS Data Engineering - Kelompok 5

**Judul:** Data Pipeline dari Aplikasi Microservices: Bronze, Silver, Gold sampai Dashboard
**Anggota:** M. Zaki Marpiansyah (241552010015), Denvi Sekartazi Iskandar (241552010020)
**Institusi:** STMIK Tazkia - Teknik Informatika
**Tanggal:** [ISI]

> Catatan: kerangka ini memakai hasil uji nyata pada satu mesin. Bagian bertanda
> `[SCREENSHOT: ...]` wajib diisi bukti dari environment 3 node sebelum dikumpulkan.

## 1. Ringkasan
Pipeline medallion dari event aplikasi UTS Sistem Terdistribusi (NATS) -> bronze RustFS ->
silver Parquet -> gerbang data quality -> gold -> warehouse PostgreSQL -> dashboard Streamlit + ML anomali.
Orkestrasi: Apache Airflow, DAG `medallion_pipeline` tiap 15 menit.

## 2. Arsitektur
Lihat `docs/arsitektur.md` dan diagram pada README.
- Node 1: RustFS + collector
- Node 2: Airflow (metadata DB, webserver, scheduler)
- Node 3: warehouse PostgreSQL + dashboard

[SCREENSHOT: `docker compose ps` di ketiga node]
[SCREENSHOT: bukti IP/hostname ketiga mesin]

## 3. Ingestion
Collector berlangganan `transfer.completed` dan `audit.events`, menulis JSON ke bronze dengan
`_ingested_at`, `_source`, `_batch_id`.

[SCREENSHOT: log collector]
[SCREENSHOT: bucket bronze berisi file event]

## 4. Data Lake Bronze-Silver-Gold
| Lapisan | Bukti |
|---|---|
| Bronze | 44 objek JSON |
| Silver | `transfers/` dan `audits/` Parquet berpartisi tanggal, PII dimasking |
| Gold | 7 tabel + manifest grain |

[SCREENSHOT: isi bucket bronze]
[SCREENSHOT: isi bucket silver]
[SCREENSHOT: isi bucket gold]

## 5. Orkestrasi Airflow
DAG: `bronze_to_silver -> quality_checks -> silver_to_gold -> load_warehouse -> ml_anomaly`.
Idempoten: rebuild + `event_hash` + replace warehouse.

[SCREENSHOT: graph view DAG semua hijau]
[SCREENSHOT: log ringkas beberapa task]

## 6. Data Quality
10 uji: null, duplikat, rentang, referensi, freshness, domain, trace id.
Kegagalan menghentikan gold.

[SCREENSHOT: log 10 uji PASS]
[SCREENSHOT: `quality_fail_demo=true` -> quality FAIL, silver_to_gold tidak jalan]

## 7. Warehouse & Dashboard
8 tabel `gold.*`; dashboard menjawab 5 pertanyaan bisnis; ML Isolation Forest (11 transfer, 2 anomali).

[SCREENSHOT: `\dt gold.*` di psql]
[SCREENSHOT: dashboard Ringkasan]
[SCREENSHOT: dashboard Transfer]
[SCREENSHOT: dashboard ML Anomali]

## 8. Evaluasi & Pembahasan
Hasil nyata: 44 event bronze, 11 transfer (Rp520.000), 2 anomali, durasi run ~31 detik.
Keterbatasan: NATS at-most-once, full rebuild, data kecil, ML tanpa label.

## 9. Kesimpulan
[ISI: 3-5 kalimat]

## 10. Lampiran
- Tautan GitHub: https://github.com/sekartazivi/klmpk-05-data-engineering
- Run: README.md
- Demo 20 menit: docs/demo.md
- Paper IEEE Access: paper/paper-uts-data-engineering.md
