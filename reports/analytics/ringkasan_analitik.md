# Ringkasan analitik harga pangan

Dibuat 2026-12-14T10:59:14+00:00 dari `main.mart_harga_bulanan_provinsi` (data sampai 2026-11-01, hash sumber 64d2b19e).

## Perubahan harga sejak Januari 2020

| Komoditas | Awal | Akhir | Perubahan (%) |
|---|---|---|---|
| Minyak goreng | Rp13.433 | Rp24.250 | 80.5 |
| Cabai merah keriting | Rp44.654 | Rp80.000 | 79.2 |
| Cabai merah besar | Rp45.683 | Rp69.000 | 51.0 |
| Gula pasir lokal | Rp13.775 | Rp19.500 | 41.6 |
| Beras kualitas medium | Rp11.668 | Rp16.250 | 39.3 |
| Daging sapi kualitas 1 | Rp120.000 | Rp150.000 | 25.0 |
| Telur ayam ras | Rp24.133 | Rp28.750 | 19.1 |
| Daging ayam ras | Rp32.992 | Rp37.500 | 13.7 |
| Bawang putih sedang | Rp33.350 | Rp37.250 | 11.7 |
| Bawang merah sedang | Rp36.600 | Rp36.750 | 0.4 |

## Gejolak harga bulanan (sejak 2020)

| Komoditas | Simpangan baku MoM (%) | Lonjakan >= 20% |
|---|---|---|
| Cabai merah keriting | 26.95 | 327 |
| Cabai merah besar | 23.86 | 289 |
| Bawang merah sedang | 15.54 | 289 |
| Bawang putih sedang | 9.12 | 69 |
| Daging ayam ras | 8.25 | 60 |
| Telur ayam ras | 5.6 | 12 |
| Minyak goreng | 3.83 | 13 |
| Gula pasir lokal | 3.76 | 14 |
| Daging sapi kualitas 1 | 1.79 | 4 |
| Beras kualitas medium | 1.73 | 0 |

## Peringatan dini lonjakan harga bulan depan

Model dipakai: **HistGradientBoosting** (dipilih di periode validasi). Average Precision di periode uji: Base rate (tebakan rata-rata) 0.093, Frekuensi musiman 0.374, HistGradientBoosting 0.37; prevalensi lonjakan 0.093.

Risiko tertinggi untuk Desember 2026: Bawang merah sedang di Nusa Tenggara Barat (skor 0.9227).

## Evaluasi prediksi yang tersimpan dari run sebelumnya

| Bulan dasar | Baris | Prevalensi | Average Precision | Presisi 10% teratas |
|---|---|---|---|---|
| 2026-06-01 | 272 | 0.103 | 0.212 | 0.148 |
| 2026-09-01 | 332 | 0.148 | 0.542 | 0.424 |

## Prakiraan level harga (pendamping)

MAPE naive 4.878% vs HistGradientBoosting 4.841%; HGB menang di 2 dari 4 fold, jadi yang dipakai: **naive**.

## Bulan tanpa data di sumber

- Cabai merah besar: 2024-06-01 s.d. 2026-06-01 (25 bulan)
- Cabai merah keriting: 2023-07-01 s.d. 2026-06-01 (36 bulan)
