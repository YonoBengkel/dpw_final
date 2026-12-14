# Arsitektur

Dokumen ini menjelaskan komponen pipeline, aliran datanya, keputusan desain, cara menjalankan, dan
lapisan aplikasi yang ada maupun yang sengaja tidak ada. Skema tabel ada di [SCHEMA.md](SCHEMA.md).

## Pilihan arsitektur

| Opsi | Kelebihan | Kekurangan | Keputusan |
|---|---|---|---|
| Batch ELT terjadwal | Cocok dengan sumber bulanan; mudah diuji dan dijalankan ulang; raw disimpan untuk audit | Data tidak real-time | **Dipakai** |
| ETL klasik (transformasi sebelum simpan) | Warehouse lebih ringkas | Raw hilang, sulit menelusuri kesalahan | Tidak dipakai |
| Streaming (Kafka) | Latensi rendah | Sumber hanya berubah ±30 hari sekali; kompleksitas tanpa manfaat | Tidak dipakai |
| Lambda atau Kappa | Gabungan batch dan stream | Berlebihan untuk satu sumber batch | Tidak dipakai |

## Aliran data

```mermaid
flowchart LR
    hdx[(HDX CKAN API<br/>WFP Food Prices)] -->|package_show, unduh CSV| ingest[ingest]
    ingest --> raw[(raw Parquet<br/>per batch_id)]
    raw --> validate[validate]
    validate -->|lolos| validated[(validated Parquet)]
    validate -->|ditolak| quarantine[(karantina CSV<br/>+ alasan)]
    validated --> transform[transform]
    transform --> clean[(clean Parquet)]
    clean --> load[load]
    load --> staging[(DuckDB staging)]
    staging --> dbt[dbt_build]
    dbt --> marts[(star schema + mart)]
    dbt --> wm[commit_watermark]
    wm --> analyze[analyze]
    marts --> analyze
    analyze --> analytics[(skema analytics<br/>+ grafik + ringkasan)]
    analyze --> health[check_health]
    metrics[(metrik JSONL)] --> health
    health -->|PASS atau FAIL| alert[alert Discord atau log]
```

## Task DAG

DAG `harga_pangan_pipeline` di [dags/harga_pangan_dag.py](dags/harga_pangan_dag.py) memanggil fungsi
yang sama dengan CLI di [src/pipeline.py](src/pipeline.py), sehingga logika tidak ditulis dua kali.

| Task | Masukan | Keluaran | Catatan |
|---|---|---|---|
| `ingest` | CKAN API HDX, state watermark | `data/raw/prices/batch_id=…/part-0.parquet`, manifest | Hingga 4 percobaan dengan backoff eksponensial dan jitter; `Retry-After` untuk 429; MD5 dan ukuran dicek |
| `validate` | raw Parquet | `data/validated/…`, `data/quarantine/…` | Fail-fast bila ditolak > 1% (`MAX_REJECT_RATIO`), langsung gagal tanpa retry Airflow |
| `transform` | validated Parquet | `data/clean/…` | Polars lazy; outlier ditandai, tidak dihapus |
| `load` | clean Parquet | `staging.wfp_prices`, `staging.wfp_national_average`, `staging.wfp_markets` | `INSERT OR REPLACE` dalam transaksi |
| `dbt_build` | staging | model `main.*` dan hasil 30 test | `BashOperator`; gagal bila ada test gagal |
| `commit_watermark` | manifest, hasil load | `state/ingestion_state.json` | Hanya berjalan setelah dbt lolos |
| `analyze` | mart | skema `analytics`, `reports/` | EDA, model, ringkasan, jejak hash dan batch |
| `check_health` | warehouse, metrik | `reports/monitoring/health_latest.json` | FAIL bila data lebih tua dari 80 hari, langsung gagal tanpa retry Airflow |

Pengaturan DAG: jadwal `CronTriggerTimetable("0 6 * * 1")` zona Asia/Jakarta tanpa `start_date`
(tidak ada run otomatis saat di-unpause), `catchup=False`, `max_active_runs=1`, retry 1 kali dengan
jeda 30 detik, timeout task 20 menit, callback kegagalan, retry, sukses, dan gagal di tingkat DAG.
Pelanggaran kontrak data dan health check FAIL dilempar sebagai `AirflowFailException`, sehingga
task langsung gagal tanpa retry: data yang sama akan ditolak lagi, jadi retry hanya menunda alert.

## Keputusan desain

- **Idempoten.** `batch_id` dibentuk dari hash sumber dan jendela tanggal, jadi run ulang menulis ke
  folder yang sama. Load memakai kunci alami `(date, market_id, commodity_id, unit, pricetype)`;
  fakta dbt incremental memakai `delete+insert` pada kunci grain. Fakta mengambil baris staging
  yang `_loaded_at`-nya lebih baru dari isi fakta; `_loaded_at` selalu ditulis dalam UTC agar
  run dari laptop (WIB) dan dari container Airflow (UTC) bisa bergantian tanpa ada baris terlewat.
- **Incremental dengan lookback.** Watermark adalah tanggal data terbaru yang sudah dimuat. Run
  berikutnya membaca sejak watermark dikurangi 62 hari, karena sumber bisa merevisi bulan-bulan
  terakhir. Baris yang direvisi menimpa versi lama lewat upsert.
- **Watermark terakhir disimpan.** Watermark ditulis setelah dbt lolos, sehingga kegagalan di tahap
  mana pun membuat run berikutnya mengulang jendela yang sama.
- **Karantina, bukan buang.** Baris gagal kontrak disimpan per run dengan alasan per kolom; ringkasan
  per kolom ada di `summary.json` batch tersebut.
- **Outlier ditandai.** Harga dengan rasio terhadap median nasional komoditas-bulan di bawah 0,2 atau
  di atas 5 diberi `is_outlier`; mart mengecualikannya, fakta tetap menyimpannya.
- **Paginasi tidak berlaku.** `package_show` mengembalikan satu objek JSON berisi daftar resource, dan
  data harga adalah satu file CSV yang diunduh secara streaming per 1 MB, bukan endpoint berhalaman.

## Folder

Peta folder lengkap ada di [README.md](README.md#struktur-folder). Folder runtime yang tidak di-commit:
`data/landing`, `data/raw`, `data/validated`, `data/quarantine`, `data/clean`, `warehouse/`, `state/`,
`logs/`, `reports/monitoring/`, `dbt/target/`.

## Menjalankan

Lokal tanpa Airflow: `python -m src.pipeline run`. Dengan Airflow: `docker compose up -d --build`.
Langkah lengkap ada di [README.md](README.md#menjalankan).

## Lapisan aplikasi

| Lapisan | Implementasi |
|---|---|
| Front end | Tidak ada aplikasi pengguna. UI Airflow untuk operasi; grafik PNG dan ringkasan Markdown untuk hasil |
| API | Tidak menyediakan API. Mengonsumsi CKAN API HDX (`package_show`) dan unduhan resource |
| Data | Parquet per lapisan (raw, validated, clean), CSV karantina, DuckDB `warehouse/harga_pangan.duckdb` |
| Auth | UI Airflow dengan FAB auth manager; akun dan JWT secret dari `.env`. Sumber data publik, tanpa kredensial |
| Hosting | Lokal dengan Docker Compose: postgres, airflow-init, api-server, scheduler, dag-processor |
| Compute | Airflow LocalExecutor; Polars lazy dan DuckDB di dalam proses task |
| CI/CD | GitHub Actions untuk lint, test, integrasi sampel, build image, dan uji DAG; deploy manual dengan `scripts/deploy.ps1` per tag |
| Row-level security | Tidak berlaku: satu pengguna, warehouse berbasis file. Tahap analitik membuka DuckDB read-only |
| Rate limiting | Di sisi klien: menghormati `Retry-After` pada 429, backoff eksponensial dengan jitter, timeout koneksi dan baca |
| Cache dan CDN | Unduhan dilewati bila MD5 file landing sama dengan metadata HDX. Tidak ada CDN |
| Scaling | Satu node. Langkah berikutnya bila data membesar: CeleryExecutor, partisi Parquet per bulan, warehouse server |
| Error tracking dan log | Log task Airflow, metrik JSONL per tahap, health check, alert Discord (atau log bila webhook kosong) |
| Recovery | Retry task, run ulang idempoten, watermark disimpan terakhir, rollback deploy ke tag sebelumnya |
