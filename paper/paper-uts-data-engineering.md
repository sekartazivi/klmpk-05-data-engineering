# Pipeline Data Medallion dari Aplikasi Microservices Bank Syariah: Integrasi NATS, RustFS, Apache Airflow, Data Quality, dan Dashboard Analitik

**M. Zaki Marpiansyah (241552010015), Denvi Sekartazi Iskandar (241552010020)**

Program Studi Teknik Informatika, STMIK Tazkia, Indonesia
Email: 241552010015.zaki@student.stmik.tazkia.ac.id, 241552010020.denvi@student.stmik.tazkia.ac.id

---

## ABSTRAK

Aplikasi microservices menghasilkan aliran event yang kaya, tetapi event tersebut belum bernilai analitis sampai diintegrasikan, dibersihkan, diuji, dan disajikan pada lapisan data terpisah. Paper ini merancang dan mengimplementasikan pipeline data end-to-end yang mengambil event dari aplikasi UTS Sistem Terdistribusi kelompok yang sama (subject NATS `transfer.completed` dan `audit.events`), menyimpannya ke data lake S3-compatible (RustFS) dengan model medallion bronze-silver-gold, dan mengorkestrasinya dengan Apache Airflow. Lapisan bronze menyimpan event mentah beserta metadata `_ingested_at`, `_source`, dan `_batch_id`; silver melakukan deduplikasi berbasis hash event, pengetikan data, standardisasi kode, dan penyamaran data pribadi; gold membentuk star schema dan tabel agregat dengan grain yang dinyatakan. Sebelum gold diperbarui, sepuluh uji data quality (null, duplikat, rentang, integritas referensi, kesegaran, domain nilai, kelengkapan trace id) dijalankan dan kegagalan salah satunya menghentikan pembaruan. Hasil dimuat ke data warehouse PostgreSQL dan disajikan pada dashboard Streamlit yang menjawab lima pertanyaan bisnis, dilengkapi deteksi anomali Isolation Forest. Pada pengujian, pipeline memproses 44 objek bronze menjadi 11 fakta transfer bernilai total Rp520.000, menandai 2 anomali, dan berhasil membuktikan bahwa kegagalan uji quality menghentikan pembaruan gold. Sistem dirancang untuk berjalan pada tiga node komputer.

**Kata Kunci (Index Terms)** - data engineering, medallion architecture, data lake, Apache Airflow, data quality, NATS, RustFS, PostgreSQL, dashboard.

---

## I. PENDAHULUAN

Sistem informasi modern tidak berhenti pada aplikasi transaksional. Nilai tambah muncul ketika data operasional dialirkan ke lingkungan analitik, dibersihkan, diuji, dan disajikan kepada pengambil keputusan [1]. Aplikasi microservices sangat cocok menjadi sumber data karena kejadian bisnis (transfer berhasil, audit aksi teller) sudah berbentuk event dan terpisah rapi per domain. Namun, memindahkan event mentah menjadi tabel analitik yang dapat dipercaya membutuhkan beberapa komponen: ingestion yang andal, penyimpanan berlapis, orkestrasi terjadwal, uji kualitas, dan lapisan penyajian.

Pola *medallion architecture* memisahkan data menjadi bronze (mentah), silver (bersih dan terstandardisasi), dan gold (siap analisis) [3]. Pemisahan ini memberi kejelasan asal-usul data, memudahkan pengujian ulang, dan memungkinkan konsumen berbeda memakai lapisan yang sesuai. Untuk mengelola ketergantungan antar-tugas, Apache Airflow menjadi salah satu orkestrator paling luas dipakai [5]. Untuk menjaga kepercayaan pada data, uji kualitas harus dijalankan sebagai gerbang sebelum lapisan analitik diperbarui [6], [7].

Paper ini membangun pipeline lengkap dari aplikasi UTS Sistem Terdistribusi kelompok yang sama, dengan kontribusi:

1. **Ingestion event-driven** dari NATS ke data lake S3-compatible (RustFS) dengan metadata batch dan sumber [11], [15].
2. **Model medallion** bronze-silver-gold yang mencakup deduplikasi, pengetikan, standardisasi, dan penyamaran data pribadi.
3. **Orkestrasi Airflow** yang idempoten dan **gerbang data quality** sepuluh uji yang menghentikan pembaruan gold saat gagal.
4. **Warehouse PostgreSQL** dan **dashboard Streamlit** yang menjawab lima pertanyaan bisnis.
5. **Nilai tambah ML**: deteksi anomali Isolation Forest dari lapisan silver dengan hasil yang tampil di dashboard [8].
6. Rancangan deployment **tiga node** komputer.

---

## II. TINJAUAN PUSTAKA

### A. Data Lake dan Arsitektur Medallion

Kleppmann menekankan pentingnya batch dan stream processing sebagai dua cara memproses data yang saling melengkapi [1]. Lakehouse menggabungkan fleksibilitas object storage dengan jaminan transaksi ala data warehouse [3], dan format tabel terbuka seperti Delta Lake menunjukkan bahwa ACID pada object storage dapat dicapai [4]. Medallion architecture adalah pola pengorganisasian yang memetakan kualitas data ke lapisan fisik: bronze untuk data mentah, silver untuk data yang telah dibersihkan, dan gold untuk data siap pakai.

### B. Orkestrasi Pipeline

Apache Airflow memodelkan pipeline sebagai DAG (directed acyclic graph) berisi task, dengan penjadwalan, retry, dan antarmuka operasional [5]. Model ini memudahkan penegasan dependensi, misalnya "gold hanya boleh berjalan setelah semua uji kualitas lulus". Airflow dipilih karena bersifat open source, luas digunakan, dan memang diwajibkan pada tugas ini.

### C. Data Quality

Redman [6] dan Batini dkk. [7] merumuskan dimensi kualitas data seperti kelengkapan, keunikan, validitas, konsistensi, dan kesegaran. Dalam praktik data engineering, dimensi tersebut diterjemahkan menjadi uji konkret: nilai tidak null, tidak ada duplikat, rentang nilai wajar, integritas referensi, dan freshness. Gerbang kualitas penting karena kesalahan yang lolos ke gold akan mengontaminasi dashboard dan model ML di hilirnya [9].

### D. Ingestion Event-Driven

Kafka merupakan sistem log terdistribusi yang menjadi standar industri untuk ingestion event [10]. NATS menawarkan model publish-subscribe yang lebih ringan dan mudah dioperasikan [11], sehingga dipilih pada tugas ini. Pada pola *fire and forget*, produsen tidak menunggu konsumen; keandalan penuh memerlukan fitur durable consumer seperti JetStream.

### E. Penyimpanan, Transformasi, dan Penyajian

Object storage S3-compatible menjadi lapisan penyimpanan utama data lake [15]. Transformasi dilakukan dengan Polars, library DataFrame kolumnar yang cepat [13]; alternatif lain termasuk DuckDB yang dapat disematkan [17]. Untuk data warehouse relasional, PostgreSQL menyediakan SQL lengkap dan andal [12]. Operasi agregasi seperti roll-up dan cube berakar pada operator data cube [16]. Dashboard dibangun dengan Streamlit [14], dan seluruh sistem dijalankan dalam container Docker [18].

### F. Deteksi Anomali

Isolation Forest mendeteksi anomali dengan mengisolasi titik data melalui partisi acak; titik yang lebih mudah diisolasi dianggap lebih anomali [8]. Metode ini cocok untuk data transaksi yang tidak memiliki label.

---

## III. DESAIN SISTEM

### A. Sumber Data

Sumber data wajib adalah aplikasi UTS Sistem Terdistribusi kelompok yang sama. Aplikasi tersebut mempublikasikan dua kelas event ke NATS: `transfer.completed` (transaksi transfer sukses) dan `audit.events` (audit setiap aksi penting: login, buka rekening, setor, debit, kredit, transfer sukses/gagal). Setiap event membawa `request_id`, sehingga data analitik tetap dapat dilacak balik ke satu transaksi aplikasi.

### B. Ingestion

Collector adalah layanan Python yang berlangganan NATS dan menulis setiap event sebagai satu berkas JSON ke bronze. Dokumen yang disimpan berisi tiga metadata wajib dan payload asli:

```json
{
  "_ingested_at": "2026-12-07T13:32:07.123+00:00",
  "_source": "transfer.completed",
  "_batch_id": "20261207T133207Z-a6790307",
  "payload": { "transaksi_id": 3, "jumlah": 75000, "request_id": "..." }
}
```

Pendekatan ini memenuhi jalur ingestion (b) pada spesifikasi tugas: event yang dikirim aplikasi secara fire and forget ke broker, lalu diambil collector.

### C. Lapisan Medallion

TABEL I menyatakan isi dan format setiap lapisan.

**TABEL I. Lapisan data lake**

| Lapisan | Isi | Format | Lokasi |
|---|---|---|---|
| Bronze | event mentah + `_ingested_at`, `_source`, `_batch_id` | JSON | `s3://bronze/<subject>/dt=.../` |
| Silver | bersih, tipe benar, dedup `event_hash`, kode standar, PII disamarkan | Parquet | `s3://silver/transfers|audits/dt=.../` |
| Gold | star schema + agregat dengan grain jelas | Parquet | `s3://gold/<tabel>/` |
| Warehouse | tabel gold untuk dashboard | PostgreSQL | `gold.*` |

Dua tabel silver utama: `transfers` (transaksi_id, rekening asal/tujuan, jumlah, request_id, waktu event) dan `audits` (request_id, service, actor, source_ip, action, entity, entity_id, outcome, before/after tersamar).

Penyamaran data pribadi: nama menjadi inisial (`Z***`), email (`d***@domain`), NIK/no HP dipertahankan dua karakter awal dan akhir, alamat menjadi `***`, dan IP disamarkan (`172.19.*.*`). Aktor tetap dapat dianalisis melalui `actor_hash` (SHA-256, 16 karakter) tanpa membuka identitas.

### D. Orkestrasi dan Idempotensi

DAG `medallion_pipeline` berjalan terjadwal setiap 15 menit dengan rantai:

`bronze_to_silver -> quality_checks -> silver_to_gold -> load_warehouse -> ml_anomaly`

Idempotensi dicapai dengan cara: silver dan gold selalu **dibangun ulang** dari sumber (bukan append buta), setiap event dideduplikasi dengan `event_hash` (SHA-256 dari subject + payload kanonik), dan tabel warehouse dimuat dengan mode *replace*. `max_active_runs=1` mencegah dua run menulis bersamaan. Menjalankan ulang DAG menghasilkan data yang sama persis.

### E. Gerbang Data Quality

Sepuluh uji dijalankan setelah silver dan sebelum gold (TABEL II). Bila salah satu gagal, task melempar exception sehingga Airflow menghentikan rantai dan gold tidak diperbarui.

**TABEL II. Uji data quality**

| No | Uji | Dimensi |
|---|---|---|
| 1 | `transfer_jumlah_tidak_null` | kelengkapan |
| 2 | `transfer_jumlah_rentang` (0 < jumlah <= 100 miliar) | validitas |
| 3 | `transfer_tanpa_duplikat` | keunikan |
| 4 | `transfer_request_id_terisi` | kelengkapan trace |
| 5 | `transfer_rekening_berbeda` | konsistensi |
| 6 | `audit_tanpa_duplikat` | keunikan |
| 7 | `audit_domain_outcome` (SUCCESS/FAILED) | domain nilai |
| 8 | `audit_request_id_terisi` | kelengkapan trace |
| 9 | `referential_audit_ke_transfer` | integritas referensi |
| 10 | `freshness_data` (<= 24 jam) | kesegaran |

### F. Warehouse, Dashboard, dan ML

Gold dimuat ke PostgreSQL dalam skema bintang [2] dengan grain berikut:

**TABEL III. Tabel gold**

| Tabel | Grain |
|---|---|
| `fact_transfer` | 1 baris per event transfer |
| `daily_transfer_summary` | 1 baris per hari |
| `service_activity` | 1 baris per hari x layanan |
| `rekening_flow` | 1 baris per rekening |
| `actor_activity` | 1 baris per hari x aktor (hash) |
| `ml_transfer_anomaly` | 1 baris per transfer + skor anomali |
| `dim_date`, `dim_service` | dimensi |

Dashboard Streamlit menjawab lima pertanyaan bisnis: (1) volume dan nilai transfer per hari; (2) rekening paling aktif dan arus dananya; (3) layanan tersibuk dan kegagalannya; (4) aktor dengan aktivitas mencurigakan; (5) transfer terindikasi anomali. Isolation Forest dilatih dari fitur jumlah, jam, dan log jumlah pada data silver, lalu skor disimpan di warehouse [8].

### G. Topologi Tiga Node

- **Node 1**: RustFS (data lake) + collector
- **Node 2**: Airflow (metadata PostgreSQL, webserver, scheduler)
- **Node 3**: warehouse PostgreSQL + dashboard Streamlit

Semua alamat antarnode memakai IP LAN melalui environment variable. NATS berada pada node aplikasi sumber (UTS Sistem Terdistribusi).

**Gambar 1.** Arsitektur pipeline. `[ISI: diagram - gunakan README/docs/arsitektur.md]`

---

## IV. IMPLEMENTASI

### A. Teknologi

Collector: Python 3.12, `nats-py`, `boto3`. Transformasi: Python + Polars [13]. Orkestrasi: Apache Airflow 2.10 [5]. Data lake: RustFS (S3-compatible) [15]. Warehouse: PostgreSQL 16 [12]. Dashboard: Streamlit [14]. ML: scikit-learn Isolation Forest [8]. Container: Docker Compose [18].

### B. Collector

Collector berlangganan `transfer.completed` dan `audit.events`, memberi nama berkas berbasis waktu UTC + UUID pendek, dan menulis ke bronze melalui S3 API. Kegagalan penulisan dicatat ke log tanpa memblokir aliran.

### C. Transformasi

`bronze_to_silver.py` membaca seluruh dokumen bronze, memisahkan berdasarkan `_source`, membentuk skema eksplisit Polars (Int64, Utf8, Datetime UTC), menghitung `event_hash`, menyamarkan PII, lalu menulis Parquet berpartisi tanggal. `silver_to_gold.py` membentuk `fact_transfer`, `dim_date`, `dim_service`, `daily_transfer_summary`, `service_activity`, `rekening_flow`, dan `actor_activity`, kemudian menulis manifest grain.

### D. DAG Airflow

Setiap task adalah `PythonOperator` yang memanggil fungsi modul di folder `transform/`, `checks/`, dan `ml/` yang di-mount ke container Airflow. Konfigurasi `retries=1` dengan jeda dua menit memberi toleransi kegagalan sementara tanpa menyembunyikan kegagalan permanen.

### E. Dashboard

Dashboard Streamlit membaca warehouse dan menyajikan lima halaman: Ringkasan, Transfer, Aktivitas Layanan, ML Anomali, dan Tentang Pipeline. Semua kueri dibungkus penanganan galat sehingga dashboard tetap informatif sebelum pipeline pertama selesai.

---

## V. HASIL DAN EVALUASI

### A. Lingkungan Pengujian

Pengujian dilakukan pada satu mesin Windows 11 dengan Docker Desktop, Airflow 2.10, Polars 1.17, PostgreSQL 16, dan RustFS. Aplikasi sumber (UTS Sistem Terdistribusi) berjalan di mesin yang sama dan NATS-nya diakses collector. Konfigurasi tiga node disediakan dan didokumentasikan, tetapi bukti lintas tiga mesin diambil terpisah.

### B. Hasil Eksekusi Pipeline

**TABEL IV. Hasil eksekusi nyata**

| Metrik | Nilai |
|---|---|
| Objek bronze | 44 berkas event |
| Dataset silver | 2 (transfers, audits) |
| Objek gold | 8 (7 tabel + manifest) |
| Fakta transfer | 11 baris |
| Total nilai transfer | Rp520.000 |
| Rata-rata nilai | Rp47.272,73 |
| Nilai maksimum | Rp120.000 |
| Transfer diskor ML | 11 |
| Anomali ditandai | 2 (skor tertinggi 0,684) |
| Tabel warehouse | 8 |
| Durasi satu run DAG | sekitar 31 detik |
| Status semua task | success |

**Gambar 2.** Graf DAG Airflow (semua task hijau). `[SCREENSHOT]`

### C. Isi Data Lake

Bronze berisi berkas JSON per event dengan nama yang memuat tanggal dan batch id. Silver berisi dua partisi Parquet (`transfers/dt=2026-12-07`, `audits/dt=2026-12-07`). Gold berisi tujuh tabel Parquet dan manifest grain. Pemeriksaan isi dilakukan langsung melalui S3 API dan `psql` pada warehouse.

**Gambar 3.** Bucket bronze/silver/gold di konsol RustFS. `[SCREENSHOT]`

### D. Data Quality

Pada run normal, sepuluh uji lulus dan gold diperbarui. Untuk menguji gerbang, Airflow Variable `quality_fail_demo` diset `true`; hasilnya:

- `quality_checks` **gagal** (up for retry),
- `silver_to_gold`, `load_warehouse`, dan `ml_anomaly` **tidak dijalankan**,
- jumlah baris gold tetap 11 (tidak berubah).

Setelah variable dikembalikan ke `false`, run berikutnya sukses penuh. Ini membuktikan persyaratan "uji yang gagal menghentikan pembaruan gold".

**Gambar 4.** Task quality gagal dan task hilir tidak berjalan. `[SCREENSHOT]`

### E. Deteksi Anomali

Dengan 11 transfer, Isolation Forest menandai dua transaksi sebagai anomali: transfer Rp120.000 (skor 0,684) dan Rp10.000 (skor 0,597). Keduanya berada di ujung distribusi nilai yang berbeda, menunjukkan model menangkap nilai ekstrem dari kedua arah. Dengan data yang lebih banyak, `contamination` dapat disetel dan hasil dievaluasi dengan label.

### F. Dashboard

Dashboard menampilkan total 11 transfer, nilai Rp520.000, satu hari aktif, dua anomali, grafik area nilai harian, grafik batang jumlah transfer, arus per rekening, aktivitas per layanan, dan scatter skor anomali. Endpoint kesehatan Streamlit mengembalikan `ok`.

**Gambar 5.** Dashboard halaman Ringkasan. `[SCREENSHOT]`

### G. Diskusi dan Keterbatasan

Pipeline membuktikan seluruh rantai dari event aplikasi sampai dashboard. Beberapa keterbatasan: (1) data uji masih kecil dan berasal dari satu hari; (2) NATS core bersifat at-most-once sehingga event saat collector mati hilang - JetStream/Kafka dapat menutup celah ini [10], [11]; (3) silver/gold dibangun ulang penuh setiap run, cukup untuk data kecil tetapi tidak efisien untuk skala besar - langkah berikutnya adalah pemrosesan inkremental dengan manifest atau format tabel seperti Delta/Iceberg [4]; (4) Isolation Forest tanpa label belum dapat diukur akurasinya; (5) bukti 3 node harus dilengkapi screenshot.

---

## VI. KESIMPULAN

Paper ini memaparkan pipeline data medallion end-to-end dari aplikasi microservices bank syariah: ingestion event NATS ke bronze RustFS, transformasi Polars ke silver dan gold, gerbang sepuluh uji data quality, orkestrasi Apache Airflow yang idempoten, pemuatan ke warehouse PostgreSQL, dashboard Streamlit lima pertanyaan bisnis, serta deteksi anomali dengan Isolation Forest. Pengujian nyata memperlihatkan pipeline memproses 44 event menjadi 11 fakta transfer, menandai 2 anomali, dan secara terbukti menghentikan pembaruan gold saat uji kualitas gagal. Pengembangan berikutnya mencakup ingestion CDC/Debezium, pemrosesan inkremental, format tabel Iceberg/Delta, dan deployment tiga node yang terdokumentasi penuh.

---

## REFERENSI

[1] M. Kleppmann, *Designing Data-Intensive Applications*. Sebastopol, CA, USA: O'Reilly Media, 2017.

[2] R. Kimball and M. Ross, *The Data Warehouse Toolkit: The Definitive Guide to Dimensional Modeling*, 3rd ed. Indianapolis, IN, USA: Wiley, 2013.

[3] M. Armbrust, A. Ghodsi, R. Xin, and M. Zaharia, "Lakehouse: A new generation of open platforms that unify data warehousing and advanced analytics," in *Proc. Conf. Innovative Data Systems Research (CIDR)*, 2021.

[4] M. Armbrust *et al.*, "Delta Lake: High-performance ACID table storage over cloud object stores," *Proc. VLDB Endowment*, vol. 13, no. 12, pp. 3411-3424, 2020.

[5] Apache Airflow, "Apache Airflow documentation." [Online]. Available: https://airflow.apache.org/docs/

[6] T. C. Redman, *Data Quality: The Field Guide*. Boston, MA, USA: Digital Press, 2001.

[7] C. Batini, C. Cappiello, C. Francalanci, and A. Maurino, "Methodologies for data quality assessment and improvement," *ACM Computing Surveys*, vol. 41, no. 3, pp. 1-52, 2009.

[8] F. T. Liu, K. M. Ting, and Z.-H. Zhou, "Isolation forest," in *Proc. IEEE Int. Conf. Data Mining (ICDM)*, 2008, pp. 413-422.

[9] D. Sculley *et al.*, "Hidden technical debt in machine learning systems," in *Advances in Neural Information Processing Systems (NeurIPS)*, 2015.

[10] J. Kreps, N. Narkhede, and J. Rao, "Kafka: A distributed messaging system for log processing," in *Proc. NetDB Workshop*, Athens, Greece, 2011.

[11] NATS Authors, "NATS documentation," Synadia. [Online]. Available: https://docs.nats.io

[12] PostgreSQL Global Development Group, "PostgreSQL 16 documentation." [Online]. Available: https://www.postgresql.org/docs/16/

[13] Polars Developers, "Polars documentation." [Online]. Available: https://docs.pola.rs

[14] Streamlit Inc., "Streamlit documentation." [Online]. Available: https://docs.streamlit.io

[15] RustFS Contributors, "RustFS: S3-compatible distributed object storage." [Online]. Available: https://github.com/rustfs/rustfs

[16] J. Gray *et al.*, "Data cube: A relational aggregation operator generalizing group-by, cross-tab, and sub-totals," *Data Mining and Knowledge Discovery*, vol. 1, no. 1, pp. 29-53, 1997.

[17] M. Raasveldt and H. Mühleisen, "DuckDB: An embeddable analytical database," in *Proc. ACM SIGMOD Int. Conf. Management of Data*, 2019, pp. 1981-1984.

[18] Docker Inc., "Docker documentation." [Online]. Available: https://docs.docker.com/
