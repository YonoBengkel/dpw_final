-- Harga bulanan per provinsi untuk 10 komoditas seri utama, tanpa outlier.
with base as (
    select
        d.month_date,
        pr.admin1,
        pr.nama_provinsi,
        pr.wilayah,
        c.commodity_key,
        c.nama_komoditas,
        c.kelompok,
        f.market_key,
        f.price_idr
    from {{ ref('fct_harga') }} as f
    inner join {{ ref('dim_date') }} as d on f.date_key = d.date_key
    inner join {{ ref('dim_market') }} as m on f.market_key = m.market_key
    inner join {{ ref('dim_province') }} as pr on m.province_key = pr.province_key
    inner join {{ ref('dim_commodity') }} as c on f.commodity_key = c.commodity_key
    where not f.is_outlier and c.seri_utama
),

agg as (
    select
        month_date,
        admin1,
        nama_provinsi,
        wilayah,
        commodity_key,
        nama_komoditas,
        kelompok,
        round(median(price_idr), 2) as harga_median,
        round(avg(price_idr), 2) as harga_rata2,
        count(distinct market_key) as jumlah_pasar
    from base
    group by all
)

select
    a.*,
    round(100 * (a.harga_median / p1.harga_median - 1), 2) as perubahan_mom_pct,
    round(100 * (a.harga_median / p12.harga_median - 1), 2) as perubahan_yoy_pct
from agg as a
left join agg as p1
    on a.admin1 = p1.admin1
    and a.commodity_key = p1.commodity_key
    and p1.month_date = cast(a.month_date - interval 1 month as date)
left join agg as p12
    on a.admin1 = p12.admin1
    and a.commodity_key = p12.commodity_key
    and p12.month_date = cast(a.month_date - interval 12 month as date)
