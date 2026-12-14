-- Satu baris per pasar, komoditas, dan bulan; nama kolom diseragamkan.
select
    date as price_date,
    month as price_month,
    market_id,
    commodity_id,
    upper(trim(admin1)) as admin1,
    upper(trim(admin2)) as admin2,
    trim(market) as market_name,
    latitude,
    longitude,
    category,
    commodity,
    unit,
    priceflag,
    price as price_idr,
    usdprice as price_usd,
    is_outlier,
    outlier_ratio,
    _batch_id,
    _loaded_at
from {{ source('staging', 'wfp_prices') }}
