# Proyek UAS Data Warehouse — praktikum-dwh-naren

BigQuery Sandbox, tanpa billing. Dataset Bronze → Silver → Gold. Sumber data: thelook_ecommerce.

## File utama demo

Semua query demo ada dalam satu file — jalankan dari atas ke bawah, tanpa dipisah:

- `uas_dwh_semua_query.sql`

Urutan isi file:

1. `00_setup` — pembuatan dataset bronze, silver, gold
2. `01_bronze` — muat data mentah thelook_ecommerce ke bronze
3. `02_silver` — pembersihan dan transformasi ke silver
4. `03_optimasi` — optimasi (partisi dan clustering)
5. `04_upsert_cdc` — upsert / CDC (insert dan update)
6. `04b_merge_cdc` — merge / CDC lanjutan
7. `05_gold_olap` — tabel Gold / OLAP untuk analisis (misalnya `gold.penjualan_bulanan`)
8. `06_keamanan` — keamanan dan privasi (masking)
9. `07_bqml` — BigQuery ML: model LOGISTIC_REG untuk prediksi retur (`gold.model_retur_logreg`)

## Model ML — ARIMA_PLUS (ramalan pendapatan)

Model ARIMA_PLUS (`gold.model_pendapatan_arima`) dan ramalan Jan–Jun 2027 dibuat dari `gold.penjualan_bulanan` dengan query yang dijalankan 4 Des 2026 (latih model, `ML.EVALUATE`, `ML.FORECAST` horizon 6, confidence 0,95), dan hasilnya tersimpan di `gold.prediksi_pendapatan_bulanan`.

- Model: `gold.model_pendapatan_arima` (ARIMA_PLUS, p=0, d=1, q=1, AIC terbaik 1778,38)
- Ramalan: `gold.prediksi_pendapatan_bulanan`, Jan–Jun 2027, sekitar 78 ribu–83 ribu per bulan (pendapatan Complete saja)
- Evaluasi: 12 kandidat model; `ML.EVALUATE` untuk ARIMA_PLUS tidak menghasilkan MAE/RMSE/MAPE (hanya log_likelihood, AIC, variance)

Catatan: query `07_bqml` LOGISTIC_REG masih BELUM DIUJI.

## Dashboard

Dashboard Looker Studio: https://lookerstudio.google.com/reporting/0540605c-9523-47e2-8f1b-b9dd693eb9af

Halaman "Ringkasan Penjualan" (KPI pendapatan/laba/item, tren bulanan, pendapatan per kategori) dan "Ramalan & Detail" (ramalan Jan–Jun 2027, tabel kategori × negara, filter kategori).
