# Demo 20 Menit (Skenario Presentasi)

Prasyarat: aplikasi UTS Sistem Terdistribusi berjalan (NATS terjangkau) dan stack Data
Engineering menyala (`docker compose up -d --build`).

## 1. Tunjukkan sumber data (2 menit)

- Buka frontend aplikasi Sistem Terdistribusi, lakukan **satu transfer** baru.
- Jelaskan: aplikasi menerbitkan `transfer.completed` dan `audit.events` ke NATS
  (fire and forget) - ini titik masuk pipeline.

## 2. Bronze (3 menit)

- Buka RustFS Console http://localhost:9001 (lakeadmin/lakeadmin123).
- Masuk bucket `bronze`, buka folder `transfer.completed/dt=<hari ini>/`.
- Tunjukkan file JSON berisi payload mentah + `_ingested_at`, `_source`, `_batch_id`.
- Jelaskan: collector menulis apa adanya, tanpa transformasi.

## 3. Jalankan DAG (4 menit)

- Buka Airflow http://localhost:8090 (admin/admin).
- Buka DAG `medallion_pipeline`, klik **Trigger DAG** (atau tunggu jadwal 15 menit).
- Tunjukkan graf: `bronze_to_silver -> quality_checks -> silver_to_gold -> load_warehouse -> ml_anomaly`.
- Buka log task `quality_checks`: tunjukkan 10 uji PASS.
- Buka log task `bronze_to_silver`: jumlah baris transfers/audits.

## 4. Silver & Gold (4 menit)

- RustFS bucket `silver`: Parquet berpartisi tanggal (`transfers/`, `audits/`).
  Jelaskan pembersihan: deduplikasi `event_hash`, tipe data, kode standar, PII dimasking.
- RustFS bucket `gold`: tabel agregat (`daily_transfer_summary`, `rekening_flow`, ...).
- Warehouse: `docker compose exec postgres-warehouse psql -U warehouse -d warehouse`
  lalu `\dt gold.*` dan `SELECT * FROM gold.daily_transfer_summary;`.

## 5. Dashboard (3 menit)

- Buka http://localhost:8501.
- Ringkasan: jumlah transfer, total nilai, hari aktif, anomali.
- Transfer: 15 rekening teraktif (arus masuk vs keluar), filter nilai minimum.
- Aktivitas Layanan: aksi per layanan per hari dan rekap kegagalan.
- ML Anomali: scatter skor anomali dan tabel transfer bertanda anomali.

## 6. Uji data quality gagal menghentikan gold (3 menit)

1. Di Airflow, buka **Admin -> Variables**, buat variable `quality_fail_demo` = `true`.
2. Trigger DAG lagi.
3. Tunjukkan `quality_checks` **FAIL** dan `silver_to_gold` **tidak jalan** (warna abu-abu).
4. Buktikan gold tidak berubah: bandingkan tabel dashboard / timestamp file gold.
5. Set `quality_fail_demo` = `false`, trigger ulang, DAG sukses.

## 7. Penutup (1 menit)

- Idempotensi: run ulang tidak menggandakan data (rebuild + event_hash + replace).
- 3 node: node1 RustFS+collector, node2 Airflow, node3 warehouse+dashboard.
- Nilai lebih: warehouse PostgreSQL, dashboard sendiri, ML dengan UI, PII masking.
- Keterbatasan & rencana: JetStream/Kafka, Iceberg, incremental processing.
