# Data sampel

Folder ini berisi potongan kecil dataset WFP agar CI dan pengujian lokal bisa menjalankan pipeline
tanpa mengunduh file lengkap dari HDX.

| File | Isi |
|---|---|
| `wfp_food_prices_idn_sample.csv` | 6.194 baris: DKI Jakarta, Jawa Timur, dan Papua untuk 10 komoditas seri utama sejak Januari 2025, ditambah rata-rata nasional Januari s.d. Maret 2020 |
| `wfp_markets_idn_sample.csv` | 35 baris registri: 34 pasar yang muncul di sampel harga dan baris National Average (`market_id` 974) |

Dibuat dengan `python scripts/make_sample.py` dari file landing hasil ingestion (versi 2026-11-22,
MD5 `64d2b19ee2c7edaea7b1d3720758c3e7`). Kolom dan formatnya sama dengan
sumber.

Atribusi: World Food Programme, *Indonesia - Food Prices* dan *Indonesia - Markets*, Humanitarian
Data Exchange, https://data.humdata.org/dataset/wfp-food-prices-for-indonesia, lisensi CC BY-IGO.
