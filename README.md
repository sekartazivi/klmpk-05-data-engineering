# Data Pipeline Microservices -> Bronze/Silver/Gold -> Dashboard

UTS **Data Engineering (MITI.505)** - Kelompok 5, Teknik Informatika, STMIK Tazkia
M. Zaki Marpiansyah (241552010015) & Denvi Sekartazi Iskandar (241552010020)

Pipeline data end-to-end yang mengambil event dari **aplikasi UTS Sistem Terdistribusi
kelompok yang sama**, mengalirkannya lewat **NATS**, menyimpannya di **data lake RustFS**
berlapis **bronze-silver-gold**, diorkestrasi **Apache Airflow**, diuji **data quality**,
dimuat ke **warehouse PostgreSQL**, lalu disajikan di **dashboard Streamlit** + **deteksi
anomali ML**.

## Arsitektur

```mermaid
flowchart LR
    APP[Aplikasi Microservices UTS Sistem Terdistribusi] -->|event transfer.completed & audit.events| NATS{{NATS}}
    NATS -->|subscribe| COL[Collector]
    COL -->|JSON mentah + _ingested_at/_source/_batch_id| BR[(Bronze - RustFS)]

    subgraph AIR[Apache Airflow - DAG medallion_pipeline]
        BR --> B2S[bronze_to_silver]
        B2S --> QC{quality checks}
        QC -->|lulus| S2G[silver_to_gold]
        QC -->|gagal| STOP[gold TIDAK diperbarui]
        S2G --> WH[load warehouse]
        WH --> ML[ml anomaly]
    end

    B2S --> SV[(Silver - RustFS Parquet)]
    S2G --> GD[(Gold - RustFS Parquet)]
    WH --> PG[(Warehouse PostgreSQL)]
    ML --> PG
    PG --> DASH[Dashboard Streamlit]
```

## Model medallion

| Lapisan | Isi | Lokasi | Format |
|---|---|---|---|
| **Bronze** | event mentah apa adanya + `_ingested_at`, `_source`, `_batch_id` | `s3://bronze/<subject>/dt=YYYY-MM-DD/...` | JSON |
| **Silver** | bersih, tipe benar, tanpa duplikat, kode standar, **PII disamarkan** | `s3://silver/transfers|audits/dt=...` | Parquet |
| **Gold** | tabel analitik siap pakai (star schema + agregat, grain jelas) | `s3://gold/<tabel>/...` + warehouse `gold.*` | Parquet + PostgreSQL |

Tabel gold:

| Tabel | Grain |
|---|---|
| `fact_transfer` | 1 baris per event transfer |
| `daily_transfer_summary` | 1 baris per hari |
| `service_activity` | 1 baris per hari x layanan |
| `rekening_flow` | 1 baris per rekening (inflow/outflow/net) |
| `actor_activity` | 1 baris per hari x aktor (hash, nama disamarkan) |
| `ml_transfer_anomaly` | 1 baris per transfer + skor anomali |
| `dim_date`, `dim_service` | dimensi |

## Data quality (10 uji, minimal 5)

Dijalankan setelah silver, **sebelum** gold. Satu uji gagal = DAG gagal = gold tidak berubah:

1. `transfer_jumlah_tidak_null` - tidak ada nilai transfer null
2. `transfer_jumlah_rentang` - 0 < jumlah <= 100 miliar
3. `transfer_tanpa_duplikat` - `event_hash` unik
4. `transfer_request_id_terisi` - trace id lengkap
5. `transfer_rekening_berbeda` - rekening asal != tujuan
6. `audit_tanpa_duplikat` - `event_hash` unik
7. `audit_domain_outcome` - outcome hanya SUCCESS/FAILED
8. `audit_request_id_terisi` - trace id lengkap
9. `referential_audit_ke_transfer` - audit `transfer.sukses` harus menunjuk transaksi yang ada
10. `freshness_data` - data terbaru <= `FRESHNESS_HOURS` (default 24 jam)

## Dashboard: pertanyaan bisnis

1. Berapa volume dan nilai transfer per hari? (Ringkasan / Transfer)
2. Rekening mana yang paling aktif dan bagaimana arus dananya? (Transfer)
3. Layanan mana yang paling sibuk dan di mana aksi gagal terjadi? (Aktivitas Layanan)
4. Aktor mana yang aktivitasnya mencurigakan? (Ringkasan / Aktivitas Layanan)
5. Transfer mana yang terindikasi anomali menurut ML? (ML Anomali)

## Menjalankan

Prasyarat:
- Docker + Docker Compose
- Aplikasi UTS Sistem Terdistribusi kelompok berjalan dan NATS-nya terjangkau
  (`localhost:4222` bila satu mesin; `<IP-node1-DS>:4222` bila lintas node)
- Salin `.env.example` menjadi `.env` bila ingin mengubah konfigurasi.

### Satu mesin

```bash
cp .env.example .env      # opsional
docker compose up -d --build
```

Alamat:

| Aplikasi | URL | Kredensial |
|---|---|---|
| Dashboard Streamlit | http://localhost:8501 | - |
| Airflow | http://localhost:8090 | admin / admin |
| RustFS Console | http://localhost:9001 | lakeadmin / lakeadmin123 |
| Warehouse PostgreSQL | localhost:5435 | warehouse / warehouse |

DAG `medallion_pipeline` berjalan otomatis setiap 15 menit. Untuk demo, buka Airflow,
picu DAG manual (tombol Play), atau tunggu jadwal berikutnya. Pastikan dulu ada event baru:
lakukan transfer di aplikasi Sistem Terdistribusi.

### Tiga node komputer

| Node | Isi |
|---|---|
| Node 1 | RustFS (data lake) + collector |
| Node 2 | Airflow (metadata DB, webserver, scheduler) |
| Node 3 | Warehouse PostgreSQL + dashboard |

Di **setiap** node:

```bash
cp deploy/nodeN/.env.example deploy/nodeN/.env   # isi IP tiap node & NATS aplikasi sumber
cd deploy/nodeN
docker compose up -d --build
```

Akses dashboard di `http://<IP-NODE3>:8501`, Airflow di `http://<IP-NODE2>:8090`.

## Struktur repo

```
ingestion/collector/   collector NATS -> bronze
transform/             lake.py, bronze_to_silver.py, silver_to_gold.py, load_warehouse.py
dags/                  medallion_pipeline.py (Airflow)
checks/quality.py      uji data quality
ml/train_anomaly.py    Isolation Forest dari silver -> gold.ml_transfer_anomaly
dashboard/             aplikasi Streamlit
airflow/               Dockerfile + requirements Airflow kustom
deploy/                compose 3 node
scripts/               pengirim event contoh (uji lokal)
docs/                  arsitektur, pembagian kerja, demo
```

## Idempotensi

- Silver dan gold **dibangun ulang** dari sumber (bronze/silver) setiap run, sehingga
  dijalankan ulang menghasilkan data yang sama persis - tidak ada duplikasi.
- Deduplikasi memakai `event_hash` (SHA-256 dari subject + payload kanonik).
- Warehouse dimuat dengan `if_exists="replace"` per tabel gold.
- `max_active_runs=1` mencegah dua run DAG menulis bersamaan.

## Traceability

`request_id` dari aplikasi sumber ikut tersimpan di bronze, silver, gold, dan tampil di
dashboard/Airflow log. Satu transaksi bank dapat dilacak dari log aplikasi sampai tabel data.

## AI Usage & Pembagian Kerja

Lihat [AI-USAGE.md](AI-USAGE.md) dan [docs/pembagian-kerja.md](docs/pembagian-kerja.md).

## Catatan

- Data demo berasal dari transfer pada aplikasi UTS - bukan data nasabah asli.
- NATS bersifat fire-and-forget: event saat collector mati tidak dapat diputar ulang
  (bisa ditingkatkan dengan JetStream).
