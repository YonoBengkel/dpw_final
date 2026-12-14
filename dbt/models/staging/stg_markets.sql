-- Registri pasar tanpa baris "National Average" (market_id 974).
select
    cast(market_id as integer) as market_id,
    trim(market) as market_name,
    upper(trim(admin1)) as admin1,
    upper(trim(admin2)) as admin2,
    cast(latitude as double) as latitude,
    cast(longitude as double) as longitude
from {{ source('staging', 'wfp_markets') }}
where cast(market_id as integer) <> 974
