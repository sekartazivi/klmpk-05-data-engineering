# Checklist Submission UTS Data Engineering

| # | Item yang diminta | Status | Catatan |
|---|---|---|---|
| 1 | Tautan repo GitHub | Selesai | https://github.com/sekartazivi/klmpk-05-data-engineering |
| 1a | README | Selesai | `README.md` |
| 1b | docker-compose.yml | Selesai | `docker-compose.yml` + `deploy/node1..3` |
| 1c | .env.example | Selesai | `.env.example` + tiap node |
| 1d | ingestion/ | Selesai | `ingestion/collector` + `ingestion/init` |
| 1e | transform/ (bukan dbt) | Selesai | Polars: `bronze_to_silver.py`, `silver_to_gold.py`, `load_warehouse.py` |
| 1f | dags/ | Selesai | `dags/medallion_pipeline.py` |
| 1g | checks/ | Selesai | `checks/quality.py` (10 uji) |
| 1h | dashboard/ | Selesai | Streamlit `dashboard/app.py` |
| 1i | Diagram arsitektur | Selesai | Mermaid di README dan `docs/arsitektur.md` |
| 1j | AI-USAGE.md | Selesai | `AI-USAGE.md` (perlu ditinjau anggota) |
| 1k | Pembagian kerja | Perlu diisi | `docs/pembagian-kerja.md` masih placeholder |
| 1l | Tanpa rahasia di riwayat Git | Selesai | `.env` di-ignore; kredensial demo saja |
| 2 | Laporan PDF + screenshot 3 node, ingestion, isi lake, quality, dashboard | Sebagian | kerangka: `docs/laporan-uts.md`; screenshot 3 node belum ada |
| 3 | Paper IEEE Access | Draft | `paper/paper-uts-data-engineering.md` + `referensi.bib` |
| 4 | Tautan Google Drive | Belum | setelah PDF/slide final |
| 5 | Submit di hendrikarisma.my.id/assignment/39 | Belum | satu kiriman per kelompok |
| - | Slide presentasi 20 menit | Draft | `slides/uts.md` (Marp) |

## Langkah tersisa

1. Jalankan pipeline di 3 mesin dan ambil screenshot bukti.
2. Isi identitas dan pembagian kerja.
3. Ekspor laporan ke PDF, slide ke PDF.
4. Google Drive (akses terbuka) lalu submit.
