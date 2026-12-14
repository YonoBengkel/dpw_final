-- Gagal bila ada bulan setelah bulan berjalan.
select * from {{ ref('dim_date') }} where month_date > current_date
