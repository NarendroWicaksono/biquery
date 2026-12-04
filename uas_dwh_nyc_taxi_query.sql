-- ============================================================
-- UAS Data Warehouse - New York Taxi Trips
-- Project GCP: uas-dwh-516713 ("uas dwh")
-- Dataset publik: bigquery-public-data.new_york_taxi_trips
-- Tabel utama: tlc_yellow_trips_2022
-- Kelompok: Narendro Gung Wicaksono (H1D025062),
--           Afif Muflikhuddin, Noufal Ivannov
-- Sandbox gratis, tanpa billing.
--
-- Bagian Narendro: 00_setup, 01_bronze, 02_silver,
-- 05_gold_olap, penggabungan file, cek akhir sebelum demo.
-- Bagian Afif (03, 04) dan Noufal (06, 07, 08) BELUM
-- dikerjakan saat file ini dibuat (4 Des 2026).
--
-- Hasil terverifikasi 4 Des 2026, 20:31 WIB:
--   bronze.tlc_yellow_trips_2022 : 36.256.539 baris, total 775.931.967,69
--   silver.tlc_yellow_trips_2022 : 34.066.424 baris, total 728.613.275,55
--   gold.perjalanan_detail       : 156.196 baris, total 728.613.275,55
--   gold.pendapatan_bulanan      : 12 baris, total 728.613.275,55
--   Bulan tertinggi: Okt 2022, 3.444.006 perjalanan, 76.831.872,82
--   Desember 2022 di sumber hanya 57 perjalanan (1.185,16),
--   bukan kesalahan pipeline. Tabel sumber juga berisi
--   pickup tahun lain (2001-2023), jadi filter tahun 2022
--   di silver penting.
--   Kuota Sandbox 10 GB: bronze awal SELECT * 20 kolom
--   6,97 GB membuat silver gagal kuota, lalu bronze dibuat
--   ulang hanya 11 kolom (3,49 GB). Total kini ~6,78 GB.
--   Tabel gold/silver kedaluwarsa Sandbox: 2 Feb 2027.
-- ============================================================

-- ============================================================
-- 00_setup - Buat dataset bronze, silver, gold (US)
-- ============================================================
CREATE SCHEMA IF NOT EXISTS `uas-dwh-516713.bronze` OPTIONS (location = 'US', description = 'Lapisan bronze: salinan mentah NYC Taxi');
CREATE SCHEMA IF NOT EXISTS `uas-dwh-516713.silver` OPTIONS (location = 'US', description = 'Lapisan silver: data bersih dan deduplikasi NYC Taxi');
CREATE SCHEMA IF NOT EXISTS `uas-dwh-516713.gold` OPTIONS (location = 'US', description = 'Lapisan gold: model OLAP NYC Taxi');

-- ============================================================
-- 01_bronze - Salinan mentah, 11 kolom yang dipakai pipeline
-- Skema asli tlc_yellow_trips_2022 (20 kolom, cek
-- INFORMATION_SCHEMA.COLUMNS): vendor_id, pickup_datetime,
-- dropoff_datetime, passenger_count, trip_distance, rate_code,
-- store_and_fwd_flag, payment_type, fare_amount, extra,
-- mta_tax, tip_amount, tolls_amount, imp_surcharge,
-- airport_fee, total_amount, pickup_location_id,
-- dropoff_location_id, data_file_year, data_file_month.
-- Tidak ada kolom congestion_surcharge, jadi tidak dipakai.
-- ============================================================
CREATE OR REPLACE TABLE `uas-dwh-516713.bronze.tlc_yellow_trips_2022` AS
SELECT vendor_id, pickup_datetime, dropoff_datetime, passenger_count, trip_distance, payment_type, fare_amount, tip_amount, total_amount, pickup_location_id, dropoff_location_id
FROM `bigquery-public-data.new_york_taxi_trips.tlc_yellow_trips_2022`;

-- ============================================================
-- 02_silver - Bersihkan + deduplikasi
-- Filter: passenger_count > 0, trip_distance 0-100,
-- total_amount 0-350, dropoff > pickup, tahun pickup 2022.
-- Dedup dengan ROW_NUMBER (taxi tidak punya ID perjalanan
-- tunggal).
-- ============================================================
CREATE OR REPLACE TABLE `uas-dwh-516713.silver.tlc_yellow_trips_2022` AS
SELECT vendor_id, pickup_datetime, dropoff_datetime, passenger_count, trip_distance, payment_type, fare_amount, tip_amount, total_amount, pickup_location_id, dropoff_location_id
FROM `uas-dwh-516713.bronze.tlc_yellow_trips_2022`
WHERE passenger_count > 0
  AND trip_distance BETWEEN 0 AND 100
  AND total_amount BETWEEN 0 AND 350
  AND dropoff_datetime > pickup_datetime
  AND EXTRACT(YEAR FROM pickup_datetime) = 2022
QUALIFY ROW_NUMBER() OVER (PARTITION BY vendor_id, pickup_datetime, dropoff_datetime, passenger_count, trip_distance, fare_amount, total_amount, pickup_location_id, dropoff_location_id ORDER BY pickup_datetime) = 1;

-- ============================================================
-- 03_optimasi - BAGIAN AFIF, BELUM DIKERJAKAN
-- Rencana: PARTITION BY RANGE_BUCKET(bulan_idx) +
-- CLUSTER BY payment_type / pickup_location_id, benchmark
-- bytes processed tabel biasa vs teroptimasi.
-- ============================================================

-- ============================================================
-- 04_upsert_cdc - BAGIAN AFIF, BELUM DIKERJAKAN
-- Rencana: upsert dengan CREATE OR REPLACE TABLE (Sandbox
-- menolak DML/MERGE); versi MERGE disimpan terpisah.
-- ============================================================

-- ============================================================
-- 05_gold_olap - Gold: perjalanan_detail + pendapatan_bulanan
-- perjalanan_detail adalah agregat harian per
-- pickup_location_id dan payment_type (bukan per perjalanan),
-- agar total penyimpanan tetap di bawah kuota Sandbox 10 GB.
-- ============================================================
CREATE OR REPLACE TABLE `uas-dwh-516713.gold.perjalanan_detail` AS
SELECT DATE(pickup_datetime) AS tanggal_perjalanan, pickup_location_id, payment_type,
  COUNT(*) AS jumlah_perjalanan, SUM(passenger_count) AS total_penumpang,
  SUM(trip_distance) AS total_jarak, SUM(fare_amount) AS total_fare,
  SUM(tip_amount) AS total_tip, SUM(total_amount) AS total_pendapatan,
  AVG(total_amount) AS rata_rata_total,
  AVG(TIMESTAMP_DIFF(dropoff_datetime, pickup_datetime, MINUTE)) AS durasi_rata_rata_menit
FROM `uas-dwh-516713.silver.tlc_yellow_trips_2022`
GROUP BY tanggal_perjalanan, pickup_location_id, payment_type;

CREATE OR REPLACE TABLE `uas-dwh-516713.gold.pendapatan_bulanan` AS
SELECT DATE_TRUNC(pickup_datetime, MONTH) AS bulan,
  COUNT(*) AS jumlah_perjalanan, SUM(passenger_count) AS total_penumpang,
  SUM(trip_distance) AS total_jarak, SUM(fare_amount) AS total_fare,
  SUM(tip_amount) AS total_tip, SUM(total_amount) AS total_pendapatan,
  AVG(total_amount) AS rata_rata_pendapatan_per_perjalanan
FROM `uas-dwh-516713.silver.tlc_yellow_trips_2022`
GROUP BY bulan
ORDER BY bulan;

-- 05_gold_olap - Contoh ROLLUP (62 baris, grand total
-- 34.066.424 perjalanan, 728.613.275,55)
WITH s AS (
  SELECT EXTRACT(MONTH FROM pickup_datetime) AS bulan, payment_type, total_amount
  FROM `uas-dwh-516713.silver.tlc_yellow_trips_2022`
)
SELECT bulan, payment_type, COUNT(*) AS jumlah_perjalanan, SUM(total_amount) AS total_pendapatan
FROM s
GROUP BY ROLLUP (bulan, payment_type)
ORDER BY bulan, payment_type;

-- 05_gold_olap - Contoh window RANK / SUM / LAG (12 baris)
-- Bulan tertinggi: Oktober 2022 (peringkat 1, 76.831.872,82,
-- kumulatif s.d. Oktober 661.038.084,92; kumulatif akhir
-- Desember 728.613.275,55)
WITH bulanan AS (
  SELECT DATE_TRUNC(pickup_datetime, MONTH) AS bulan,
    COUNT(*) AS jumlah_perjalanan, SUM(total_amount) AS total_pendapatan
  FROM `uas-dwh-516713.silver.tlc_yellow_trips_2022`
  GROUP BY bulan
)
SELECT bulan, jumlah_perjalanan, total_pendapatan,
  RANK() OVER (ORDER BY total_pendapatan DESC) AS peringkat_pendapatan,
  SUM(total_pendapatan) OVER (ORDER BY bulan) AS pendapatan_kumulatif,
  LAG(total_pendapatan) OVER (ORDER BY bulan) AS pendapatan_bulan_lalu,
  total_pendapatan - LAG(total_pendapatan) OVER (ORDER BY bulan) AS selisih_bulan_lalu
FROM bulanan
ORDER BY bulan;

-- ============================================================
-- 06_keamanan - BAGIAN NOUFAL, BELUM DIKERJAKAN
-- ============================================================

-- ============================================================
-- 07_bqml - BAGIAN NOUFAL, BELUM DIKERJAKAN
-- Rencana: ARIMA_PLUS untuk ramalan total pendapatan bulanan.
-- ============================================================

-- ============================================================
-- 08_inventaris_dan_arima - BAGIAN NOUFAL, BELUM DIKERJAKAN
-- ============================================================
