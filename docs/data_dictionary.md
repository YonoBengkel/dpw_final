# Kamus data

Dokumen ini menjelaskan kolom sumber WFP beserta aturan kontraknya, kolom yang ditambahkan pipeline,
dan kolom tabel keluaran. Struktur tabel dan relasinya ada di [SCHEMA.md](../SCHEMA.md).

## Sumber

| Resource HDX | Isi | Ukuran (versi 2026-11-22) |
|---|---|---|
| Indonesia - Food Prices | Harga per pasar, komoditas, dan bulan | 52.244.365 byte, 347.002 baris |
| Indonesia - Markets | Registri pasar: id, nama, provinsi, kabupaten, koordinat | 14.768 byte |

Versi ini tidak memuat baris tag HXL. Ingestion tetap membuang baris yang diawali `#` (misalnya
`#date`, `#adm1+name`) karena sebagian berkas HDX menyertakannya.

## Kolom sumber dan kontrak

Kontrak ada di [src/validation/contract.py](../src/validation/contract.py). Baris yang melanggar satu
aturan atau lebih masuk karantina dengan alasan per kolom.

| Kolom | Tipe setelah validasi | Arti | Aturan kontrak |
|---|---|---|---|
| `date` | DATE | Tanggal pengamatan, selalu tanggal 15 | 2007-01-01 sampai hari ini |
| `admin1` | VARCHAR | Provinsi | Wajib untuk pasar selain rata-rata nasional |
| `admin2` | VARCHAR | Kabupaten atau kota | Boleh kosong |
| `market` | VARCHAR | Nama pasar | Tidak boleh kosong |
| `market_id` | INTEGER | Id pasar WFP; 974 = National Average | Lebih dari 0 |
| `latitude` | DOUBLE | Lintang pasar | −11,5 sampai 6,5; wajib untuk pasar |
| `longitude` | DOUBLE | Bujur pasar | 94,5 sampai 141,5; wajib untuk pasar |
| `category` | VARCHAR | Kelompok komoditas WFP | Salah satu dari 7 kategori yang dikenal |
| `commodity` | VARCHAR | Nama komoditas WFP (bahasa Inggris) | Tidak boleh kosong |
| `commodity_id` | INTEGER | Id komoditas WFP | Lebih dari 0 |
| `unit` | VARCHAR | Satuan harga | `KG`, `L`, atau `385 G` (data saat ini seluruhnya `KG`) |
| `priceflag` | VARCHAR | Asal harga | `actual` atau `aggregate` |
| `pricetype` | VARCHAR | Jenis harga | Hanya `Retail` |
| `currency` | VARCHAR | Mata uang | Hanya `IDR` |
| `price` | DOUBLE | Harga dalam rupiah per satuan | Lebih dari 0 dan kurang dari 5.000.000 |
| `usdprice` | DOUBLE | Harga dalam dolar AS (konversi WFP) | 0 atau lebih |

Aturan tingkat batch: kunci alami `(date, market_id, commodity_id, unit, pricetype)` tidak boleh ganda
dalam satu batch, dan batch dihentikan bila baris ditolak lebih dari `MAX_REJECT_RATIO` (1%).

## Kolom tambahan pipeline

| Kolom | Ditambahkan di | Arti |
|---|---|---|
| `_batch_id` | ingest | Hash sumber (8 karakter), awal jendela, dan batas tanggal, misalnya `64d2b19e_2026-09-14_terbaru` |
| `_source_hash` | ingest | MD5 file sumber dari metadata HDX |
| `_ingested_at` | ingest | Waktu ingestion (UTC) |
| `_reasons`, `_rejected_at` | validate | Alasan penolakan dan waktunya, hanya di CSV karantina |
| `month` | transform | Awal bulan dari `date` |
| `in_registry` | transform | Pasar ditemukan di registri pasar |
| `outlier_ratio` | transform | Harga dibagi median semua pasar untuk komoditas dan tanggal yang sama |
| `is_outlier` | transform | `outlier_ratio` di bawah 0,2 atau di atas 5 |
| `_loaded_at` | load | Waktu UTC (tanpa zona) baris terakhir ditulis ke staging; dipakai fakta incremental |

Transformasi juga merapikan teks: spasi ganda di nama pasar dibuang, provinsi dan kabupaten dibuat
huruf besar, dan provinsi atau koordinat yang kosong diisi dari registri pasar.

## Mart

### `main.mart_harga_bulanan_provinsi`

| Kolom | Arti |
|---|---|
| `month_date` | Bulan |
| `admin1`, `nama_provinsi`, `wilayah` | Provinsi dan wilayah pulau |
| `commodity_key`, `nama_komoditas`, `kelompok` | Komoditas seri utama (10) |
| `harga_median`, `harga_rata2` | Median dan rata-rata harga antar pasar di provinsi itu, tanpa outlier |
| `jumlah_pasar` | Jumlah pasar yang melapor |
| `perubahan_mom_pct` | Perubahan median dibanding bulan sebelumnya (%); kosong bila bulan sebelumnya tidak ada |
| `perubahan_yoy_pct` | Perubahan dibanding bulan yang sama tahun sebelumnya (%) |

### `main.mart_volatilitas`

| Kolom | Arti |
|---|---|
| `jumlah_bulan` | Jumlah bulan yang punya perubahan bulanan sejak 2020 |
| `volatilitas_mom_pct` | Simpangan baku perubahan bulanan (%) |
| `kenaikan_bulanan_terbesar_pct` | Kenaikan bulanan tertinggi (%) |
| `jumlah_lonjakan_20pct` | Jumlah bulan dengan kenaikan 20% atau lebih |

## Analitik

### `analytics.risiko_lonjakan`

| Kolom | Arti |
|---|---|
| `bulan_dasar` | Bulan data terakhir saat skor dibuat |
| `bulan_target` | Bulan yang diprediksi (bulan dasar + 1) |
| `harga_terakhir` | Median harga pada bulan dasar |
| `risiko_lonjakan` | Skor peringkat risiko kenaikan 10% atau lebih; bukan peluang terkalibrasi |
| `model` | Model yang dipakai (`hist_gradient_boosting` atau `frekuensi_musiman`) |

### `analytics.evaluasi_model`

| Kolom | Arti |
|---|---|
| `periode`, `fold`, `bulan_target` | Periode validasi atau uji, nomor fold, rentang bulan target |
| `baris_latih`, `baris_uji`, `prevalensi` | Ukuran data dan proporsi lonjakan di fold uji |
| `ap_*`, `presisi10_*` | Average Precision dan presisi 10% skor teratas per kandidat |
| `bulan_dasar`, `model_dipakai` | Run yang menghasilkan baris ini dan model yang dipilihnya |
