-- Gagal bila ada provinsi di data harga yang belum ada di seed province_region.
select distinct p.admin1
from {{ ref('stg_prices') }} as p
left join {{ ref('province_region') }} as r on p.admin1 = r.admin1
where r.admin1 is null
