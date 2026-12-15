# Pipeline Data Harga Pangan Indonesia

Pipeline data end-to-end (batch ELT) yang mengambil data harga eceran pangan Indonesia dari World
Food Programme (WFP) lewat Humanitarian Data Exchange (HDX), memvalidasinya dengan data contract,
mentransformasi, memodelkannya ke star schema di DuckDB, lalu menghasilkan analisis dan peringatan
dini lonjakan harga. Proyek akhir Praktikum Data Processing Workflow, PENS.

## Masalah

Harga pangan pokok seperti cabai, bawang merah, beras, dan minyak goreng bisa melonjak dalam satu
bulan dan berbeda jauh antar provinsi. Datanya publik, tetapi berupa CSV besar (±52 MB) yang
diperbarui bulanan, punya celah cakupan, dan bisa direvisi. Pipeline ini menjaga data tersebut tetap
mutakhir, tervalidasi, dan bisa dijalankan ulang tanpa duplikasi, untuk menjawab tiga pertanyaan:

1. Komoditas mana yang harganya paling naik dan paling bergejolak sejak Januari 2020?
2. Seberapa besar selisih harga komoditas yang sama antar provinsi?
3. Pasangan provinsi dan komoditas mana yang paling berisiko naik 10% atau lebih bulan depan?

## Dataset

| Atribut | Isi |
|---|---|
| Nama | Indonesia - Food Prices |
| Tautan | https://data.humdata.org/dataset/wfp-food-prices-for-indonesia |
| Pemilik dan penerbit | World Food Programme (WFP), dipublikasikan di HDX |
| Sumber asli (metadata HDX) | BPS, PIHPS Bank Indonesia, PIHPS Nasional |
| Lisensi | Creative Commons Attribution for Intergovernmental Organisations (CC BY-IGO) |
| Tanggal akses | 2026-12-14 |
| Versi | resource prices diperbarui 2026-11-22, MD5 `64d2b19ee2c7edaea7b1d3720758c3e7`, 52.244.365 byte; HDX memperbarui setiap ±30 hari |
| Periode | 2007-01-15 s.d. 2026-11-15 (rata-rata nasional 2007-01 s.d. 2020-03, tingkat pasar 2016-07 s.d. 2026-11) |
| Unit observasi | satu harga eceran per pasar, komoditas, satuan, jenis harga, dan bulan (tanggal 15) |
| Ukuran | 347.002 baris: 345.339 baris tingkat pasar (34 provinsi, 222 pasar, 27 komoditas) dan 1.663 baris rata-rata nasional |

Keterbatasan data yang memengaruhi analisis:

- Tidak ada data tingkat pasar untuk tahun 2018 dan 2019.
- Cabai merah besar kosong 2024-06 s.d. 2026-06; cabai merah keriting kosong 2023-07 s.d. 2026-06.
- Beberapa bulan hanya dilaporkan sedikit provinsi (2024-02 s.d. 2024-05: 8 sampai 11 provinsi;
  2026-01: 8 provinsi).
- Sekitar 85% baris pasar ber-`priceflag` `aggregate` (rangkuman bulanan dari pengamatan yang lebih
  sering), sisanya `actual`. Semua baris adalah harga eceran dalam rupiah per kilogram.
- Sumber bisa merevisi bulan-bulan terakhir. Pipeline menarik ulang 62 hari sebelum watermark dan
  menimpa baris berkunci sama.

Sampel kecil untuk CI ada di [data/sample](data/sample/README.md). Kamus data lengkap ada di
[docs/data_dictionary.md](docs/data_dictionary.md).

## Arsitektur

![Arsitektur pipeline](docs/architecture.png)

1. **Ingest**: ambil metadata dari CKAN API HDX, unduh CSV secara streaming dengan retry, backoff,
   timeout, dan penghormatan `Retry-After`. MD5 dan ukuran dicek; unduhan dilewati bila hash sama.
   Baris difilter dengan watermark dan lookback, lalu disimpan sebagai Parquet per `batch_id`.
2. **Validasi**: setiap baris dicek dengan kontrak Pydantic v2. Baris gagal masuk karantina beserta
   alasannya; batch dihentikan bila yang ditolak lebih dari 1%.
3. **Transformasi**: Polars lazy menggabungkan registri pasar, menyeragamkan teks, menandai outlier
   (tidak dihapus), dan memisahkan baris rata-rata nasional.
4. **Load**: upsert `INSERT OR REPLACE` ke tabel staging DuckDB dalam satu transaksi.
5. **dbt build**: model staging, star schema dengan cabang snowflake, fakta incremental, mart bulanan,
   dan 30 test data.
6. **Commit watermark**: watermark baru disimpan hanya setelah dbt lolos.
7. **Analitik**: EDA, grafik, model peringatan dini, dan ringkasan, semuanya membaca mart.
8. **Health check**: kesegaran data, rasio karantina, dan failure rate dari metrik setiap tahap.

Penjelasan komponen, lapisan aplikasi, dan keputusan desain ada di [ARCHITECTURE.md](ARCHITECTURE.md);
ringkasan skema database ada di bagian berikut, rinciannya di [SCHEMA.md](SCHEMA.md).

## Skema database

Warehouse adalah satu file DuckDB, `warehouse/harga_pangan.duckdb` (tidak di-commit), dengan tiga skema
yang mengikuti alur data.

| Skema | Isi | Ditulis oleh |
|---|---|---|
| `staging` | Hasil load apa adanya: `wfp_prices` (harga per pasar), `wfp_national_average` (baris rata-rata nasional), `wfp_markets` (registri pasar) | task `load`, `src/modeling/load.py` |
| `main` | Model dbt: view `stg_prices` dan `stg_markets`, seed `commodity_map` dan `province_region`, star schema `fct_harga` dengan empat dimensi, serta mart `mart_harga_bulanan_provinsi` dan `mart_volatilitas` | task `dbt_build`, folder `dbt/` |
| `analytics` | Keluaran model: `risiko_lonjakan` dan `evaluasi_model` | task `analyze`, `src/analytics/model.py` |

### Alur antartabel

```mermaid
flowchart LR
    subgraph S1 [staging]
        P[wfp_prices]
        M[wfp_markets]
        N[wfp_national_average]
    end
    subgraph S2 [main]
        SP[stg_prices]
        SM[stg_markets]
        CM[(seed commodity_map)]
        PR[(seed province_region)]
        DD[dim_date]
        DC[dim_commodity]
        DP[dim_province]
        DM[dim_market]
        F[fct_harga]
        MB[mart_harga_bulanan_provinsi]
        MV[mart_volatilitas]
    end
    subgraph S3 [analytics]
        R[risiko_lonjakan]
        E[evaluasi_model]
    end
    P --> SP
    M --> SM
    SP --> F
    SP --> DD
    SP --> DC
    CM --> DC
    PR --> DP
    DP --> DM
    SM --> DM
    F --> MB
    DD --> MB
    DC --> MB
    DM --> MB
    DP --> MB
    MB --> MV
    MB --> R
    MB --> E
```

`wfp_national_average` disimpan terpisah dan tidak masuk star schema.

### Star schema

Satu fakta harga bulanan dengan empat dimensi; `dim_market` merujuk `dim_province` (cabang snowflake).

```mermaid
erDiagram
    dim_date ||--o{ fct_harga : date_key
    dim_market ||--o{ fct_harga : market_key
    dim_commodity ||--o{ fct_harga : commodity_key
    dim_province ||--o{ dim_market : province_key

    fct_harga {
        int date_key FK
        int market_key FK
        int commodity_key FK
        double price_idr
        double price_usd
        varchar priceflag
        boolean is_outlier
        double outlier_ratio
        varchar _batch_id
        timestamp _loaded_at
    }
    dim_date {
        int date_key PK
        date month_date
        bigint tahun
        bigint bulan
        bigint kuartal
        varchar tahun_bulan
    }
    dim_market {
        int market_key PK
        varchar market_name
        varchar kabupaten_kota
        bigint province_key FK
        double latitude
        double longitude
    }
    dim_province {
        bigint province_key PK
        varchar admin1
        varchar nama_provinsi
        varchar wilayah
    }
    dim_commodity {
        int commodity_key PK
        varchar nama_wfp
        varchar nama_komoditas
        varchar kelompok
        varchar kategori_wfp
        varchar satuan
        boolean seri_utama
    }
```

### Tabel lain yang penting

| Tabel | Grain | Kolom utama |
|---|---|---|
| `staging.wfp_prices` | Satu harga per `date`, `market_id`, `commodity_id`, `unit`, `pricetype` (primary key) | 16 kolom sumber, ditambah `month`, `is_outlier`, `outlier_ratio`, `_batch_id`, `_source_hash`, `_loaded_at` |
| `main.mart_harga_bulanan_provinsi` | Bulan, provinsi, dan komoditas seri utama (outlier dikecualikan) | `harga_median`, `harga_rata2`, `jumlah_pasar`, `perubahan_mom_pct`, `perubahan_yoy_pct` |
| `main.mart_volatilitas` | Komoditas dan provinsi, sejak 2020 | `volatilitas_mom_pct`, `kenaikan_bulanan_terbesar_pct`, `jumlah_lonjakan_20pct` |
| `analytics.risiko_lonjakan` | Provinsi, komoditas, dan bulan dasar | `bulan_target`, `harga_terakhir`, `risiko_lonjakan`, `model` |
| `analytics.evaluasi_model` | Periode (validasi atau uji) dan fold, untuk setiap bulan dasar | `prevalensi`, `ap_*` dan `presisi10_*` per kandidat model, `model_dipakai` |

### Penjaga integritas

- Tabel staging punya primary key pada kunci alami di atas dan diisi dengan `INSERT OR REPLACE`, jadi
  run ulang tidak menggandakan baris.
- `dbt build` menjalankan 30 test (25 generik dan 5 singular): kunci unik dan tidak kosong, relasi
  antartabel, nilai `priceflag` yang diizinkan, grain fakta unik, rekonsiliasi staging dengan fakta,
  harga positif, provinsi terpetakan, dan tidak ada bulan masa depan.
- Tabel `analytics` ditulis ulang per bulan dasar (`DELETE` lalu `INSERT`), jadi skor bulan yang sama
  tidak tercatat dua kali.
- Definisi skema: `CREATE TABLE IF NOT EXISTS` di `src/modeling/load.py`, model di `dbt/models/`, dan
  struktur DataFrame di `src/analytics/model.py`. Tidak ada alat migrasi terpisah.

Rincian constraint, kebijakan akses, dan cara membangun ulang warehouse ada di [SCHEMA.md](SCHEMA.md);
arti setiap kolom ada di [docs/data_dictionary.md](docs/data_dictionary.md).

## Teknologi

| Bagian | Alat |
|---|---|
| Bahasa | Python 3.12 (venv lokal), 3.13 (image Airflow) |
| Ingestion | requests (retry dan backoff buatan sendiri) |
| Validasi | Pydantic 2.14 |
| Transformasi | Polars 2.1 (lazy), PyArrow 25 |
| Warehouse | DuckDB 2.0, dbt-core 1.12 dengan dbt-duckdb 1.11 |
| Orkestrasi | Apache Airflow 3.4.0, LocalExecutor, PostgreSQL 16 sebagai metadata DB |
| Analitik | scikit-learn 1.9, matplotlib 3.11 |
| Uji dan lint | pytest 9.2, black 26.10, flake8 7.5 |
| CI/CD | GitHub Actions, Docker Compose |

## Struktur folder

```text
pipeline-harga-pangan/
  dags/harga_pangan_dag.py      DAG Airflow (8 task)
  src/
    config.py                   konfigurasi dari environment
    pipeline.py                 langkah pipeline + CLI (dipakai bersama oleh DAG)
    ingestion/                  klien HTTP, CKAN HDX, watermark
    validation/                 kontrak Pydantic, karantina
    transformation/             pembersihan dengan Polars
    modeling/                   upsert ke DuckDB
    analytics/                  EDA, fitur, model, ringkasan
    monitoring/                 metrik, health check, alert
  dbt/                          model, seed, dan test dbt
  tests/                        unit, data_quality, dags
  scripts/                      sampel, benchmark, diagram, show_layers, deploy
  sql/demo.sql                  query demo warehouse
  data/sample/                  sampel kecil untuk CI
  data/simulation/              baris rusak untuk simulasi kegagalan
  docs/                         diagram arsitektur, kamus data
  reports/                      ringkasan analitik, grafik, benchmark
  .github/workflows/ci.yml      CI
  Dockerfile, docker-compose.yml, .env.example
```

## Menjalankan

### A. Lokal, tanpa Airflow

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
python -m src.pipeline run --max-date 2026-06-30
python -m src.pipeline run
```

Perintah pertama memuat data sampai Juni 2026 (backfill awal); perintah kedua memuat sisanya secara
incremental. Menjalankan perintah kedua sekali lagi tidak menambah baris. Tambahkan `--no-analytics`
untuk melewati tahap analitik, atau `--source-file` dan `--markets-file` untuk memakai CSV lokal.

### B. Airflow di Docker Compose

```powershell
Copy-Item .env.example .env
docker compose up -d --build
```

Sebelum `up`, isi `AIRFLOW__API_AUTH__JWT_SECRET` di `.env` dengan string acak dan, bila ingin alert
ke Discord, `DISCORD_WEBHOOK_URL`. UI Airflow ada di http://localhost:8080 dengan akun dari `.env`.
DAG `harga_pangan_pipeline` dijadwalkan setiap Senin 06.00 WIB dan tidak langsung berjalan saat
di-unpause. Trigger manual menerima parameter `max_date` (batas tanggal data) dan `simulate_failure`.

### C. Simulasi kegagalan

| Nilai `--simulate` atau `simulate_failure` | Yang terjadi |
|---|---|
| `network` | Sumber diarahkan ke host yang tidak ada; 4 percobaan dengan backoff, task gagal, retry Airflow, alert |
| `bad_rows` | 12 baris rusak disisipkan; semuanya dikarantina dengan alasan, run tetap sukses |
| `bad_rows_failfast` | Baris rusak yang sama dengan batas penolakan 0%; validasi berhenti tanpa retry, watermark tidak berubah |

Pemulihan: jalankan ulang tanpa simulasi. Karena load berbasis upsert dan watermark hanya disimpan
setelah dbt lolos, run ulang melanjutkan dari keadaan terakhir yang sah.

### D. Pengujian

```powershell
black --check .
flake8
pytest
```

`tests/unit` tidak butuh jaringan. `tests/data_quality` memeriksa warehouse hasil run dan dilewati
bila warehouse belum ada. `tests/dags` butuh Airflow, jadi dijalankan di dalam image (lihat CI).

### E. Melihat isi setiap lapisan

```powershell
python scripts/show_layers.py
python scripts/show_layers.py --sql sql/demo.sql
```

## Hasil

Angka di bawah berasal dari run 2026-12-14 (hash sumber `64d2b19e`, data sampai November 2026).
Ringkasan lengkap yang dibuat ulang setiap run ada di
[reports/analytics/ringkasan_analitik.md](reports/analytics/ringkasan_analitik.md).

- Sejak Januari 2020, minyak goreng naik paling tinggi (+80,5%), disusul cabai merah keriting
  (+79,2%). Bawang merah praktis tidak berubah (+0,4%).
- Cabai merah keriting paling bergejolak (simpangan baku perubahan bulanan 26,95%); beras paling
  stabil (1,73%).
- Selisih antar provinsi terbesar pada cabai merah besar: Rp30.000 di Jawa Barat dan Rp145.000 di
  Gorontalo pada November 2026 (4,8 kali).
- Peringatan dini lonjakan harga: HistGradientBoosting dipilih di periode validasi (Average Precision
  0,344 dibanding 0,214 untuk frekuensi musiman). Di periode uji keduanya setara (0,370 dan 0,374),
  sekitar 4 kali base rate 0,093.
- Prediksi yang disimpan run sebelumnya lalu dinilai setelah data bulan berikutnya masuk: Average
  Precision 0,212 untuk Juli 2026 (prevalensi 0,103) dan 0,542 untuk Oktober 2026 (prevalensi 0,148).

![Tren harga nasional](reports/figures/tren_harga_nasional.png)
![Risiko lonjakan bulan depan](reports/figures/risiko_lonjakan.png)

Skor risiko adalah skor peringkat, bukan peluang terkalibrasi. Model level harga bulan depan juga
diuji sebagai pembanding dan tidak dipakai karena tidak mengalahkan tebakan naif secara konsisten.

## CI/CD dan deployment

- **CI** ([.github/workflows/ci.yml](.github/workflows/ci.yml)) berjalan pada push ke `main`, pull
  request, dan manual: black, flake8, unit test, pipeline pada data sampel sampai dbt build, data
  quality test, lalu build image Docker bertag SHA commit dan uji DAG di dalam image.
- **Deploy** dengan [scripts/deploy.ps1](scripts/deploy.ps1): `git fetch`, checkout ref yang diminta,
  lalu `docker compose up -d --build` dengan image bertag SHA. Rollback berarti deploy tag
  sebelumnya, misalnya `.\scripts\deploy.ps1 -Ref v1.0.0`.
- Deploy sengaja tidak memakai self-hosted runner: repo ini publik, dan GitHub menyarankan
  self-hosted runner hanya untuk repo privat karena pull request dari fork bisa menjalankan kode di
  mesin runner.
- Secret hanya ada di `.env`, yang diabaikan Git. CI tidak membutuhkan secret.

## Keterbatasan

- Model peringatan dini dibandingkan dengan pembanding sederhana; selisihnya terhadap frekuensi
  musiman di periode uji kecil, dan formulasi lonjakan dipilih setelah model level harga gagal.
- Celah data cabai 2023 sampai 2026 dan tahun 2018 sampai 2019 membuat fitur musiman lemah untuk
  sebagian pasangan provinsi dan komoditas.
- Pipeline berjalan di satu mesin (LocalExecutor, DuckDB berbasis file).

## Lisensi dan atribusi

Data: World Food Programme, *Indonesia - Food Prices*, Humanitarian Data Exchange, lisensi CC BY-IGO.
Kode ditulis untuk tugas mata kuliah Praktikum Data Processing Workflow.
