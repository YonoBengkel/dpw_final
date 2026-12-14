-- Dimensi waktu bulanan dari bulan pertama sampai terakhir di data, tanpa lubang.
with bounds as (
    select min(price_month) as first_month, max(price_month) as last_month
    from {{ ref('stg_prices') }}
),

months as (
    select cast(unnest(generate_series(first_month, last_month, interval 1 month)) as date)
        as month_date
    from bounds
)

select
    cast(strftime(month_date, '%Y%m%d') as integer) as date_key,
    month_date,
    year(month_date) as tahun,
    month(month_date) as bulan,
    quarter(month_date) as kuartal,
    strftime(month_date, '%Y-%m') as tahun_bulan
from months
