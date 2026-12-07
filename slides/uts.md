---
marp: true
theme: default
paginate: true
title: UTS Data Engineering - Kelompok 5
---

<!-- Ekspor ke PDF: `npx @marp-team/marp-cli slides/uts.md -o slides/uts.pdf` -->

# Data Pipeline Microservices: Bronze, Silver, Gold sampai Dashboard

**UTS Data Engineering (MITI.505) - Kelompok 5**

M. Zaki Marpiansyah (241552010015)
Denvi Sekartazi Iskandar (241552010020)

STMIK Tazkia - Teknik Informatika

---

## Latar Belakang

- Aplikasi microservices menghasilkan banyak **event** (transfer, audit).
- Event mentah belum bernilai analitis.
- Butuh pipeline: **ingest -> simpan -> bersihkan -> uji -> sajikan**.
- Data UTS wajib berasal dari aplikasi UTS Sistem Terdistribusi kelompok sendiri.

---

## Tujuan

Membangun pipeline end-to-end:

1. Ingestion event dari NATS.
2. Data lake **bronze-silver-gold**.
3. Orkestrasi **Apache Airflow** yang idempoten.
4. **Data quality** sebagai gerbang.
5. **Dashboard** + nilai tambah ML.
6. Berjalan di **3 node**.

---

## Arsitektur Pipeline

```
Aplikasi Microservices (UTS Sistem Terdistribusi)
   -> NATS (transfer.completed, audit.events)
      -> Collector -> Bronze (RustFS)
         -> Airflow: Silver -> Quality -> Gold
            -> Warehouse PostgreSQL -> Dashboard + ML
```

`[SCREENSHOT: diagram / Airflow graph]`

---

## Sumber Data

- `transfer.completed` - transfer sukses.
- `audit.events` - login, buka rekening, setor, debit, kredit, transfer sukses/gagal.
- Setiap event membawa **`request_id`** (trace) dari aplikasi sumber.

Ingestion = jalur (b) tugas: **fire-and-forget event** dari aplikasi ke broker.

---

## Lapisan Medallion

| Lapisan | Isi | Format |
|---|---|---|
| **Bronze** | mentah + `_ingested_at`, `_source`, `_batch_id` | JSON |
| **Silver** | bersih, tipe benar, dedup, kode standar, PII disamarkan | Parquet |
| **Gold** | star schema + agregat, grain jelas | Parquet + warehouse |

Penyamaran PII: `Z***`, `d***@domain`, `3271********11`, IP `172.19.*.*`.
Aktor tetap bisa dianalisis lewat `actor_hash`.

---

## Orkestrasi Airflow

DAG `medallion_pipeline`, jadwal **setiap 15 menit**:

```
bronze_to_silver -> quality_checks -> silver_to_gold -> load_warehouse -> ml_anomaly
```

**Idempoten:**
- silver/gold dibangun ulang dari sumber,
- deduplikasi `event_hash` (SHA-256),
- warehouse `replace`,
- `max_active_runs=1`.

---

## Data Quality Gate

10 uji sebelum gold:

1. jumlah tidak null
2. rentang jumlah
3. duplikat transfer
4. request id terisi
5. rekening asal != tujuan
6. duplikat audit
7. domain outcome
8. request id audit
9. integritas referensi audit -> transfer
10. freshness (<= 24 jam)

**Satu uji gagal = gold tidak diperbarui.**

---

## Warehouse & Star Schema

| Tabel gold | Grain |
|---|---|
| fact_transfer | per event transfer |
| daily_transfer_summary | per hari |
| service_activity | per hari x layanan |
| rekening_flow | per rekening |
| actor_activity | per hari x aktor (hash) |
| ml_transfer_anomaly | per transfer + skor |

`dim_date`, `dim_service`.

---

## Dashboard: 5 Pertanyaan Bisnis

1. Berapa volume dan nilai transfer per hari?
2. Rekening mana yang paling aktif?
3. Layanan mana yang paling sibuk / gagal?
4. Aktor mana yang aktivitasnya mencurigakan?
5. Transfer mana yang anomali menurut ML?

Dibangun dengan **Streamlit** dari warehouse PostgreSQL.

---

## ML: Deteksi Anomali

- **Isolation Forest** (scikit-learn) dari data silver.
- Fitur: jumlah transfer, jam, log jumlah.
- Hasil: skor anomali per transfer -> `gold.ml_transfer_anomaly`.
- Model disimpan di object storage.
- Ditampilkan di dashboard (scatter + tabel).

---

## Demo 1: Event -> Bronze

`[SCREENSHOT/LIVE]`

1. Lakukan transfer di aplikasi Sistem Terdistribusi.
2. Buka bucket `bronze` di RustFS.
3. Tunjukkan file JSON + metadata `_ingested_at`, `_source`, `_batch_id`.

---

## Demo 2: DAG Bronze -> Gold

`[SCREENSHOT/LIVE: Airflow graph]`

1. Trigger DAG.
2. Tunjukkan semua task hijau.
3. Buka log `quality_checks`: 10 uji PASS.
4. Buka bucket `silver` dan `gold`.
5. `psql`: `\dt gold.*`, `SELECT * FROM gold.daily_transfer_summary;`

---

## Demo 3: Dashboard

`[SCREENSHOT/LIVE: http://localhost:8501]`

- Ringkasan: total transfer, nilai, anomali.
- Transfer: arus per rekening.
- Aktivitas Layanan: aksi & kegagalan.
- ML Anomali: scatter skor.

---

## Demo 4: Quality Gagal Menghentikan Gold

`[SCREENSHOT/LIVE]`

1. Airflow Variable `quality_fail_demo = true`.
2. Trigger DAG.
3. `quality_checks` **FAIL**, task hilir **tidak jalan**.
4. Jumlah baris gold tidak berubah.
5. Set `false`, jalankan lagi -> sukses.

---

## Deployment 3 Node

| Node | Isi |
|---|---|
| Node 1 | RustFS + collector |
| Node 2 | Airflow (metadata DB, webserver, scheduler) |
| Node 3 | Warehouse PostgreSQL + dashboard |

Satu perintah per node: `docker compose up -d --build`.

`[SCREENSHOT: 3 node berjalan]`

---

## Hasil Pengujian

| Metrik | Nilai |
|---|---|
| Objek bronze | 44 |
| Fakta transfer | 11 (Rp520.000) |
| Anomali ML | 2 |
| Tabel warehouse | 8 |
| Durasi run DAG | ~31 detik |
| Quality saat dipaksa gagal | gold tetap 11 baris |

---

## Keterbatasan

- NATS core at-most-once (bisa naik JetStream/Kafka).
- Full rebuild setiap run - cukup untuk data kecil.
- Data uji kecil, satu hari.
- ML tanpa label belum diukur akurasinya.
- Bukti 3 node menyusul di laporan.

---

## Kesimpulan

- Pipeline medallion end-to-end dari event aplikasi nyata.
- Airflow idempoten + gerbang 10 uji data quality yang terbukti menghentikan gold.
- Warehouse, dashboard 5 pertanyaan bisnis, dan ML dengan UI.
- Siap dikembangkan ke 3 node, CDC Debezium, dan format tabel Iceberg/Delta.

**Terima kasih - siap demo & tanya jawab.**
