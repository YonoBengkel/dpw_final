-- Dimensi komoditas dengan nama Indonesia dan penanda seri yang bersambung sampai 2026.
with komoditas as (
    select distinct commodity_id, commodity, category, unit
    from {{ ref('stg_prices') }}
)

select
    k.commodity_id as commodity_key,
    k.commodity as nama_wfp,
    coalesce(m.nama_komoditas, k.commodity) as nama_komoditas,
    coalesce(m.kelompok, 'Lainnya') as kelompok,
    k.category as kategori_wfp,
    k.unit as satuan,
    coalesce(m.seri_utama, false) as seri_utama
from komoditas as k
left join {{ ref('commodity_map') }} as m on k.commodity = m.commodity
