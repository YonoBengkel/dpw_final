-- Gagal bila jumlah baris fakta tidak sama dengan staging (ada baris hilang atau ganda).
select s.jumlah as baris_staging, f.jumlah as baris_fakta
from (select count(*) as jumlah from {{ source('staging', 'wfp_prices') }}) as s
cross join (select count(*) as jumlah from {{ ref('fct_harga') }}) as f
where s.jumlah <> f.jumlah
