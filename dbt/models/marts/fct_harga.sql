{{
    config(
        materialized='incremental',
        unique_key=['date_key', 'market_key', 'commodity_key'],
        incremental_strategy='delete+insert'
    )
}}

-- Tabel fakta: grain satu harga per bulan, pasar, dan komoditas.
select
    cast(strftime(price_month, '%Y%m%d') as integer) as date_key,
    market_id as market_key,
    commodity_id as commodity_key,
    price_idr,
    price_usd,
    priceflag,
    is_outlier,
    outlier_ratio,
    _batch_id,
    _loaded_at
from {{ ref('stg_prices') }}

{% if is_incremental() %}
-- Hanya baris yang dimuat sejak run dbt terakhir.
where _loaded_at > (select max(_loaded_at) from {{ this }})
{% endif %}
