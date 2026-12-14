-- Gejolak harga per komoditas dan provinsi sejak 2020 (data 2018-2019 tidak tersedia).
select
    commodity_key,
    nama_komoditas,
    admin1,
    nama_provinsi,
    wilayah,
    count(perubahan_mom_pct) as jumlah_bulan,
    round(stddev_samp(perubahan_mom_pct), 2) as volatilitas_mom_pct,
    round(max(perubahan_mom_pct), 2) as kenaikan_bulanan_terbesar_pct,
    count(*) filter (where perubahan_mom_pct >= 20) as jumlah_lonjakan_20pct
from {{ ref('mart_harga_bulanan_provinsi') }}
where month_date >= date '2020-01-01'
group by all
