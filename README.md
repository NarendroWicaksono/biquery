# Proyek UAS Data Warehouse — praktikum-dwh-naren

BigQuery Sandbox, tanpa billing. Dataset Bronze → Silver → Gold.

## Isi
- `sql/00_inventaris.sql` — inventaris dataset (4 Des 2026)
- `sql/01_arima_pendapatan_bulanan.sql` — model ARIMA_PLUS, evaluasi, dan ramalan 6 bulan

## Model ML
- Model: `gold.model_pendapatan_arima` (ARIMA_PLUS, p=0, d=1, q=1, AIC terbaik 1778,38)
- Ramalan: `gold.prediksi_pendapatan_bulanan`, Jan–Jun 2027, sekitar 78 ribu–83 ribu per bulan (pendapatan Complete saja)
