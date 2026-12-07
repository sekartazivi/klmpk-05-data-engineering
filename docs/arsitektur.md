# Arsitektur Data Engineering

## Gaya arsitektur

Ingestion event-driven dari aplikasi microservices, lalu batch ETL terjadwal:

1. **Operational layer** - aplikasi UTS Sistem Terdistribusi (5 layanan, PostgreSQL per layanan)
   menerbitkan event ke NATS: `transfer.completed` dan `audit.events`.
2. **Ingestion** - collector berlangganan NATS dan menulis JSON mentah ke bronze RustFS.
   Metadata `_ingested_at`, `_source`, `_batch_id` ditambahkan di setiap dokumen.
3. **Elaboration** - Airflow menjalankan DAG `medallion_pipeline`:
   bronze -> silver (Polars) -> quality checks -> gold (agregat + star schema)
   -> warehouse PostgreSQL -> skor anomali ML.
4. **Presentation** - dashboard Streamlit membaca warehouse dan menjawab pertanyaan bisnis.

Jalur ingestion yang dipakai: **(b) fire-and-forget events pushed by the application**.
Aplikasi tidak menunggu konsumen; collector menyimpan event tanpa mengganggu transaksi.
Nilai lebih yang bisa ditambahkan: Debezium CDC dari database aplikasi, atau Filebeat->Logstash
dari log kontainer.

## Desain medallion

- **Bronze**: append-only, satu file per event, nama file memuat tanggal dan batch id.
  Tidak ada transformasi - sumber kebenaran mentah.
- **Silver**: dibangun ulang dari seluruh bronze, dideduplikasi `event_hash`,
  tipe eksplisit (integer, timestamp UTC), kode standar (`SUCCESS`/`FAILED`, lowercase service/action),
  PII dimasking (nama, NIK, email, no HP, alamat) dan IP disamarkan.
- **Gold**: tabel agregat dan star schema; grain didokumentasikan di README dan manifest.

## Idempotensi

Karena silver/gold selalu dibangun ulang dari sumber dan warehouse memakai `replace`,
re-run DAG tidak menggandakan data. `max_active_runs=1` mencegah race antar run.

## Skalabilitas & batasan

- Data UTS kecil, sehingga full rebuild dipilih demi kesederhanaan dan kebenaran.
  Untuk data besar, langkah berikutnya: pemrosesan incremental dengan manifest file,
  format tabel Iceberg/Delta, dan Spark.
- NATS core bersifat at-most-once. Untuk ketahanan lebih tinggi: NATS JetStream
  atau Kafka dengan consumer group.
- Collector tidak menyimpan buffer lokal; event hilang bila RustFS mati saat event datang.

## Peta node (3 komputer)

- Node 1: RustFS + collector
- Node 2: Airflow (Postgres metadata, webserver, scheduler)
- Node 3: Warehouse PostgreSQL + dashboard Streamlit

Semua komunikasi lintas node memakai IP LAN yang diatur di `.env` masing-masing node.
