-- Proyek UAS Data Warehouse — Mg 14 Advanced Analytics
-- Model: ARIMA_PLUS, deret waktu pendapatan Complete per bulan
-- Sumber: gold.penjualan_bulanan (96 bulan, Jan 2019 - Des 2026, status Complete saja)
-- Project: praktikum-dwh-naren (Sandbox, tanpa billing)

-- 1. Latih model
CREATE OR REPLACE MODEL `praktikum-dwh-naren.gold.model_pendapatan_arima`
OPTIONS(
  model_type = 'ARIMA_PLUS',
  time_series_timestamp_col = 'bulan',
  time_series_data_col = 'pendapatan'
) AS
SELECT
  bulan,
  SUM(pendapatan) AS pendapatan
FROM `praktikum-dwh-naren.gold.penjualan_bulanan`
GROUP BY bulan
ORDER BY bulan;

-- 2. Evaluasi model
SELECT *
FROM ML.EVALUATE(MODEL `praktikum-dwh-naren.gold.model_pendapatan_arima`);

-- 3. Ramal 6 bulan ke depan, simpan ke Gold
CREATE OR REPLACE TABLE `praktikum-dwh-naren.gold.prediksi_pendapatan_bulanan` AS
SELECT *
FROM ML.FORECAST(
  MODEL `praktikum-dwh-naren.gold.model_pendapatan_arima`,
  STRUCT(6 AS horizon, 0.95 AS confidence_level)
);
