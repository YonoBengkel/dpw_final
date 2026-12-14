-- Gagal bila satu pasar punya dua harga untuk komoditas dan bulan yang sama.
select date_key, market_key, commodity_key, count(*) as jumlah
from {{ ref('fct_harga') }}
group by all
having count(*) > 1
