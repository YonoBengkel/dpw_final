# Skema warehouse

Dokumen ini menjelaskan tabel di `warehouse/harga_pangan.duckdb`, relasinya, constraint dan test yang
menjaganya, kebijakan akses, dan tempat definisi skema berada. Arti setiap kolom ada di
[docs/data_dictionary.md](docs/data_dictionary.md).

## Skema dan tabel

| Skema | Tabel | Dibuat oleh | Grain atau isi |
|---|---|---|---|
| `staging` | `wfp_prices` | `src/modeling/load.py` | Satu harga per pasar, komoditas, satuan, jenis harga, dan tanggal |
| `staging` | `wfp_national_average` | `src/modeling/load.py` | Rata-rata nasional 2007-01 s.d. 2020-03, grain sama |
| `staging` | `wfp_markets` | `src/modeling/load.py` | Registri pasar WFP apa adanya (teks) |
| `main` | `stg_prices`, `stg_markets` | dbt (view) | Nama kolom diseragamkan, baris rata-rata nasional dibuang dari registri |
| `main` | `commodity_map`, `province_region` | dbt seed | Nama Indonesia komoditas, penanda seri utama, wilayah pulau provinsi |
| `main` | `dim_date` | dbt | Satu baris per bulan, tanpa lubang, 2016-07 s.d. bulan terakhir |
| `main` | `dim_province` | dbt | Satu baris per provinsi (34) |
| `main` | `dim_market` | dbt | Satu baris per pasar, merujuk provinsi (snowflake) |
| `main` | `dim_commodity` | dbt | Satu baris per komoditas (27) |
| `main` | `fct_harga` | dbt (incremental) | Satu harga per bulan, pasar, dan komoditas |
| `main` | `mart_harga_bulanan_provinsi` | dbt | Median harga per bulan, provinsi, dan komoditas seri utama (10), tanpa outlier |
| `main` | `mart_volatilitas` | dbt | Gejolak perubahan bulanan per komoditas dan provinsi sejak 2020 |
| `analytics` | `risiko_lonjakan` | `src/analytics/model.py` | Skor risiko per provinsi, komoditas, dan bulan dasar |
| `analytics` | `evaluasi_model` | `src/analytics/model.py` | Metrik per fold validasi dan uji untuk setiap bulan dasar |

## Relasi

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

Mart dan tabel analitik diturunkan dari fakta dan dimensi di atas: `mart_harga_bulanan_provinsi`
menggabungkan kelimanya, `mart_volatilitas` membaca mart bulanan, dan `analytics.*` membaca mart
bulanan.

## Constraint dan test

| Objek | Penjaga |
|---|---|
| `staging.wfp_prices`, `staging.wfp_national_average` | `PRIMARY KEY (date, market_id, commodity_id, unit, pricetype)`, `NOT NULL` pada kolom kunci; upsert `INSERT OR REPLACE` |
| Kunci dimensi | test dbt `unique` dan `not_null` |
| Kunci asing fakta dan `dim_market.province_key` | test dbt `relationships` |
| `fct_harga.priceflag` | test dbt `accepted_values` (`actual`, `aggregate`) |
| Grain fakta | `assert_grain_fct_unik`: tidak ada duplikat bulan, pasar, komoditas |
| Rekonsiliasi | `assert_rekonsiliasi_staging_fct`: jumlah baris staging sama dengan fakta |
| Harga | `assert_harga_positif`: semua harga di atas 0 |
| Provinsi | `assert_provinsi_terpetakan`: setiap provinsi pasar ada di seed wilayah |
| Tanggal | `assert_tanpa_bulan_masa_depan`: tidak ada bulan setelah hari ini |
| Warehouse setelah run | `tests/data_quality/test_warehouse.py`: kunci staging unik, fakta sama dengan staging, median mart cocok dengan hitung ulang dari fakta, tidak ada baris simulasi, CSV karantina berisi alasan |

Total ada 30 test dbt (25 generik dan 5 singular) yang berjalan setiap `dbt build`.

## Kebijakan akses

Warehouse adalah satu file DuckDB untuk satu pengguna; tidak ada row-level security. Hanya task
`load`, `dbt_build`, dan `analyze` yang menulis. Tahap analitik dan `scripts/show_layers.py` membuka
koneksi read-only. File warehouse tidak di-commit.

## Definisi skema dan migrasi

Tidak ada alat migrasi terpisah. Tabel staging dibuat dengan `CREATE TABLE IF NOT EXISTS` di
`src/modeling/load.py`; model dbt di `dbt/models/` membangun ulang skema `main` setiap run (fakta
secara incremental); tabel `analytics` dibuat dari struktur DataFrame di `src/analytics/model.py`.
Perubahan struktur staging butuh membangun ulang warehouse dari raw Parquet, yang bisa dilakukan
dengan menghapus `warehouse/` dan `state/` lalu menjalankan pipeline lagi.
