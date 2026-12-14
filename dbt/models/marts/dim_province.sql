-- Dimensi provinsi (cabang snowflake dari dim_market) beserta wilayah pulau.
select
    row_number() over (order by admin1) as province_key,
    admin1,
    nama_provinsi,
    wilayah
from {{ ref('province_region') }}
