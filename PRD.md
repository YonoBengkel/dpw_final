# PRD: Pipeline Data Harga Pangan Indonesia

Dokumen ini menetapkan masalah, pengguna, lingkup MVP, hal yang sengaja tidak dikerjakan, dan ukuran
keberhasilan pipeline. Rincian teknis ada di [ARCHITECTURE.md](ARCHITECTURE.md).

## Masalah

Data harga eceran pangan Indonesia dari WFP tersedia publik di HDX, tetapi:

- berupa satu CSV ±52 MB yang ditulis ulang setiap ±30 hari, sehingga memuat ulang semuanya setiap
  kali boros dan rawan duplikasi;
- bulan-bulan terakhir bisa direvisi;
- punya celah cakupan (tahun 2018 sampai 2019 kosong, seri cabai terputus 2023 sampai 2026,
  beberapa bulan hanya dilaporkan sedikit provinsi);
- tidak langsung menjawab pertanyaan analitik seperti komoditas mana yang paling bergejolak atau
  provinsi mana yang perlu diwaspadai bulan depan.

## Pengguna

| Pengguna | Kebutuhan |
|---|---|
| Analis harga pangan atau pemerhati ketahanan pangan | Tabel bulanan per provinsi yang bersih, ringkasan tren dan gejolak, daftar risiko lonjakan bulan depan |
| Operator pipeline (pemilik repo) | Pipeline terjadwal yang bisa dijalankan ulang, alert saat gagal, cara pulih yang jelas |
| Dosen penguji | Bukti setiap tujuan pembelajaran: arsitektur, ingestion, validasi, orkestrasi, pengujian, monitoring, CI/CD, analitik |

## Lingkup MVP

1. Ingestion dari CKAN API HDX dengan retry, backoff, timeout, `Retry-After`, cek MD5, watermark,
   dan lookback; raw disimpan sebagai Parquet.
2. Data contract Pydantic dengan karantina beralasan dan fail-fast di tingkat batch.
3. Transformasi Polars: join registri pasar, standardisasi teks, flag outlier, pemisahan rata-rata
   nasional.
4. Warehouse DuckDB: staging hasil upsert, lalu star schema dengan cabang snowflake dan mart bulanan
   lewat dbt beserta test.
5. DAG Airflow delapan task, terjadwal mingguan dan bisa di-trigger manual dengan parameter.
6. Unit test, test DAG, dan test kualitas data pada warehouse.
7. Metrik setiap tahap, health check, alert Discord atau log, dan tiga skenario kegagalan yang bisa
   dipicu dengan aman.
8. CI GitHub Actions dan deploy berbasis tag Git dengan Docker Compose.
9. EDA, grafik, model peringatan dini lonjakan harga, dan ringkasan analitik yang menyebut hash sumber
   dan batch asal datanya.

## Bukan tujuan

- Streaming atau pembaruan harian: sumbernya bulanan.
- Dashboard web atau API untuk pengguna akhir: keluaran berupa tabel DuckDB, grafik, dan ringkasan
  Markdown.
- Prakiraan harga yang terkalibrasi: skor risiko hanya untuk mengurutkan.
- Sumber data lain di luar dataset WFP Indonesia.
- Deploy ke cloud atau klaster: pipeline berjalan di satu mesin.

## Ukuran keberhasilan

| Ukuran | Target | Cara memeriksa |
|---|---|---|
| Idempoten | Run ulang dengan input sama menambah 0 baris | Metrik `load`: `inserted` = 0 |
| Incremental | Run berikutnya hanya membaca jendela watermark dikurangi lookback | Jumlah baris batch jauh lebih kecil dari baris sumber |
| Kualitas data | Semua test dbt dan data quality lolos; baris ditolak tercatat dengan alasan | `dbt build`, `pytest tests/data_quality`, CSV karantina |
| Ketahanan | Kegagalan jaringan dan data rusak terdeteksi, dialert, dan pulih dengan run ulang | Simulasi `network`, `bad_rows`, `bad_rows_failfast` |
| Otomasi | CI hijau pada setiap push ke `main` | Tab Actions GitHub |
| Analitik | Model peringatan dini mengalahkan base rate di periode uji dan pada prediksi tersimpan | `reports/analytics/ringkasan_analitik.md` |
