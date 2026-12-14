-- Dimensi pasar; provinsi dirujuk lewat province_key (snowflake).
select
    m.market_id as market_key,
    m.market_name,
    m.admin2 as kabupaten_kota,
    p.province_key,
    m.latitude,
    m.longitude
from {{ ref('stg_markets') }} as m
inner join {{ ref('dim_province') }} as p on m.admin1 = p.admin1
