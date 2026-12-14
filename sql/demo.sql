-- 1. Jejak batch: berapa baris yang dimuat tiap batch ingestion
select _batch_id, count(*) as baris, min(date) as dari, max(date) as sampai
from staging.wfp_prices group by 1 order by 3;

-- 2. Star schema: harga beras medium per wilayah pada bulan terakhir
select pr.wilayah, round(median(f.price_idr)) as median_harga, count(*) as observasi
from main.fct_harga f
join main.dim_date d using (date_key)
join main.dim_market m using (market_key)
join main.dim_province pr using (province_key)
join main.dim_commodity c using (commodity_key)
where c.nama_komoditas = 'Beras kualitas medium'
  and d.month_date = (select max(month_date) from main.dim_date)
group by 1 order by 2 desc;

-- 3. Keluaran analitik: 10 pasangan provinsi-komoditas paling berisiko bulan depan
select bulan_target, nama_provinsi, nama_komoditas, harga_terakhir, risiko_lonjakan, model
from analytics.risiko_lonjakan
where bulan_dasar = (select max(bulan_dasar) from analytics.risiko_lonjakan)
order by risiko_lonjakan desc limit 10;

-- 4. Evaluasi model per periode (validasi dan uji) untuk run terakhir
select periode, fold, bulan_target, prevalensi, ap_frekuensi_musiman, ap_hist_gradient_boosting
from analytics.evaluasi_model
where bulan_dasar = (select max(bulan_dasar) from analytics.evaluasi_model)
order by periode desc, fold
