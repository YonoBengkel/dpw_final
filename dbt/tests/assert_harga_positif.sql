-- Gagal bila ada harga nol atau negatif di tabel fakta.
select * from {{ ref('fct_harga') }} where price_idr <= 0
