
-- ============================================================
-- FILE: sql/00_setup.sql
-- ============================================================
-- 00_setup.sql : persiapan dataset (jalankan sekali)
-- Lokasi harus US karena dataset publik thelook_ecommerce ada di US.
CREATE SCHEMA IF NOT EXISTS bronze OPTIONS (location = 'US');
CREATE SCHEMA IF NOT EXISTS silver OPTIONS (location = 'US');
CREATE SCHEMA IF NOT EXISTS gold   OPTIONS (location = 'US');

-- Uji akses ke dataset publik (hasil: 100000)
SELECT COUNT(*) AS jumlah_user
FROM `bigquery-public-data.thelook_ecommerce.users`;

-- ============================================================
-- FILE: sql/01_bronze.sql
-- ============================================================
-- 01_bronze.sql : lapisan Bronze (Mg 11) - salinan mentah dari sumber
CREATE OR REPLACE TABLE bronze.users AS
SELECT *, CURRENT_TIMESTAMP() AS _ingested_at, 'thelook_ecommerce' AS _source
FROM `bigquery-public-data.thelook_ecommerce.users`;

CREATE OR REPLACE TABLE bronze.orders AS
SELECT *, CURRENT_TIMESTAMP() AS _ingested_at, 'thelook_ecommerce' AS _source
FROM `bigquery-public-data.thelook_ecommerce.orders`;

CREATE OR REPLACE TABLE bronze.order_items AS
SELECT *, CURRENT_TIMESTAMP() AS _ingested_at, 'thelook_ecommerce' AS _source
FROM `bigquery-public-data.thelook_ecommerce.order_items`;

CREATE OR REPLACE TABLE bronze.products AS
SELECT *, CURRENT_TIMESTAMP() AS _ingested_at, 'thelook_ecommerce' AS _source
FROM `bigquery-public-data.thelook_ecommerce.products`;

-- Verifikasi: jumlah baris harus sama dengan sumber (hasil: 180905 dan 180905)
SELECT
  (SELECT COUNT(*) FROM bronze.order_items) AS bronze,
  (SELECT COUNT(*) FROM `bigquery-public-data.thelook_ecommerce.order_items`) AS sumber;

-- ============================================================
-- FILE: sql/02_silver.sql
-- ============================================================
-- 02_silver.sql : lapisan Silver (Mg 11) - data bersih dan terstandar
CREATE OR REPLACE TABLE silver.users AS
SELECT
  id AS user_id,
  INITCAP(TRIM(first_name)) AS first_name,
  INITCAP(TRIM(last_name)) AS last_name,
  LOWER(TRIM(email)) AS email,
  age, gender, state, city, country, traffic_source, created_at
FROM bronze.users
WHERE id IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY created_at DESC) = 1;

CREATE OR REPLACE TABLE silver.products AS
SELECT
  id AS product_id,
  TRIM(name) AS nama_produk,
  TRIM(category) AS category,
  TRIM(brand) AS brand,
  department, cost, retail_price
FROM bronze.products
WHERE id IS NOT NULL AND retail_price > 0
QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY id) = 1;

CREATE OR REPLACE TABLE silver.orders AS
SELECT
  order_id, user_id, status, created_at,
  shipped_at, delivered_at, returned_at, num_of_item
FROM bronze.orders
WHERE order_id IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY created_at DESC) = 1;

CREATE OR REPLACE TABLE silver.order_items AS
SELECT
  id AS order_item_id,
  order_id, user_id, product_id, status, created_at,
  shipped_at, delivered_at, returned_at, sale_price
FROM bronze.order_items
WHERE id IS NOT NULL AND sale_price > 0
QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY created_at DESC) = 1;

-- Verifikasi 1: tidak boleh ada duplikat (hasil: kosong)
SELECT order_item_id, COUNT(*) AS n
FROM silver.order_items
GROUP BY order_item_id HAVING n > 1;

-- Verifikasi 2: rentang data (hasil: 2019-01-02 s.d. 2026-12-06, 180905 baris)
SELECT MIN(created_at) AS awal, MAX(created_at) AS akhir, COUNT(*) AS jumlah_baris
FROM silver.order_items;

-- ============================================================
-- FILE: sql/03_optimasi.sql
-- ============================================================
-- 03_optimasi.sql : PARTITION BY dan CLUSTER BY (Mg 10)
-- Catatan: BigQuery Sandbox otomatis menghapus partisi berbasis waktu yang
-- lebih tua dari 60 hari, jadi partisi memakai kolom angka bulan_idx
-- (nomor urut bulan sejak Januari 2019) dengan RANGE_BUCKET.
DROP TABLE IF EXISTS silver.order_items_opt;

CREATE TABLE silver.order_items_opt
PARTITION BY RANGE_BUCKET(bulan_idx, GENERATE_ARRAY(0, 120, 1))
CLUSTER BY status, product_id
AS
SELECT *, DATE_DIFF(DATE(created_at), DATE '2019-01-01', MONTH) AS bulan_idx
FROM silver.order_items;

-- Pastikan jumlah baris sama (hasil: 180905, 2019-01-02 s.d. 2026-12-06)
SELECT COUNT(*) AS n, MIN(created_at) AS awal, MAX(created_at) AS akhir
FROM silver.order_items_opt;

-- Matikan "Use cached results" dulu (More > Query settings), lalu bandingkan
-- Bytes processed di tab Job information.

-- Kueri A: tabel polos (hasil terukur: 4,53 MB, 31 slot ms)
SELECT status, COUNT(*) AS jumlah, ROUND(SUM(sale_price), 2) AS total
FROM silver.order_items
WHERE created_at >= TIMESTAMP('2025-01-01') AND created_at < TIMESTAMP('2025-02-01')
  AND status = 'Complete'
GROUP BY status;

-- Kueri B: tabel optimasi (hasil terukur: 90,05 KB, 8 slot ms)
-- Januari 2025 = bulan ke-72 sejak Januari 2019.
SELECT status, COUNT(*) AS jumlah, ROUND(SUM(sale_price), 2) AS total
FROM silver.order_items_opt
WHERE bulan_idx = 72
  AND created_at >= TIMESTAMP('2025-01-01') AND created_at < TIMESTAMP('2025-02-01')
  AND status = 'Complete'
GROUP BY status;
-- Hasil A dan B harus sama: 751 item, total 45548.0

-- ============================================================
-- FILE: sql/04_upsert_cdc.sql
-- ============================================================
-- 04_upsert_cdc.sql : ETL inkremental / CDC (Mg 9)
-- Sandbox gratis menolak DML (MERGE), jadi upsert dilakukan dengan
-- CREATE OR REPLACE TABLE ... AS SELECT. Versi MERGE ada di 04b_merge_cdc.sql.

-- (1) Tabel perubahan (simulasi CDC): 5 baris berubah status, 5 baris baru.
-- JALANKAN BAGIAN INI SEKALI SAJA (baris baru dipilih tanpa ORDER BY).
CREATE OR REPLACE TABLE bronze.order_items_cdc AS
WITH ubah AS (
  SELECT order_item_id, order_id, user_id, product_id,
         'Returned' AS status, created_at, shipped_at, delivered_at,
         CURRENT_TIMESTAMP() AS returned_at, sale_price,
         CURRENT_TIMESTAMP() AS _changed_at
  FROM silver.order_items
  WHERE status = 'Complete'
  LIMIT 5
),
baru AS (
  SELECT 900000000 + ROW_NUMBER() OVER () AS order_item_id,
         order_id, user_id, product_id,
         'Processing' AS status, CURRENT_TIMESTAMP() AS created_at,
         CAST(NULL AS TIMESTAMP) AS shipped_at,
         CAST(NULL AS TIMESTAMP) AS delivered_at,
         CAST(NULL AS TIMESTAMP) AS returned_at,
         sale_price, CURRENT_TIMESTAMP() AS _changed_at
  FROM silver.order_items
  WHERE status = 'Complete'
  LIMIT 5 OFFSET 100
)
SELECT * FROM ubah UNION ALL SELECT * FROM baru;

-- (2) Kondisi sebelum upsert (hasil: 180905)
SELECT COUNT(*) AS total_baris FROM silver.order_items_opt;

-- (3) Upsert: baris dari tabel CDC menggantikan versi lama (idempoten)
CREATE OR REPLACE TABLE silver.order_items_opt
PARTITION BY RANGE_BUCKET(bulan_idx, GENERATE_ARRAY(0, 120, 1))
CLUSTER BY status, product_id
AS
SELECT * EXCEPT (_prio, _changed_at, rn)
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY order_item_id
                            ORDER BY _prio DESC, _changed_at DESC) AS rn
  FROM (
    SELECT t.*, 0 AS _prio, CAST(NULL AS TIMESTAMP) AS _changed_at
    FROM silver.order_items_opt AS t
    UNION ALL
    SELECT order_item_id, order_id, user_id, product_id, status, created_at,
           shipped_at, delivered_at, returned_at, sale_price,
           DATE_DIFF(DATE(created_at), DATE '2019-01-01', MONTH) AS bulan_idx,
           1 AS _prio, _changed_at
    FROM bronze.order_items_cdc
  )
)
WHERE rn = 1;

-- (4) Verifikasi
SELECT COUNT(*) AS total_baris FROM silver.order_items_opt;          -- 180910

SELECT status, COUNT(*) AS n                                          -- Processing 5, Returned 5
FROM silver.order_items_opt
WHERE order_item_id IN (SELECT order_item_id FROM bronze.order_items_cdc)
GROUP BY status;

SELECT order_item_id, COUNT(*) AS n                                   -- kosong
FROM silver.order_items_opt
GROUP BY order_item_id HAVING n > 1;

-- (5) Uji idempoten: jalankan lagi langkah (3), total baris tetap 180910.

-- ============================================================
-- FILE: sql/04b_merge_cdc.sql
-- ============================================================
-- 04b_merge_cdc.sql : versi MERGE (Mg 9)
-- TIDAK bisa dijalankan di BigQuery Sandbox gratis (error: "DML queries are not
-- allowed in the free tier"). Dipakai pada project dengan billing aktif.
MERGE silver.order_items_opt AS T
USING (
  SELECT * FROM bronze.order_items_cdc
  QUALIFY ROW_NUMBER() OVER (PARTITION BY order_item_id ORDER BY _changed_at DESC) = 1
) AS S
ON T.order_item_id = S.order_item_id
WHEN MATCHED THEN
  UPDATE SET status = S.status, shipped_at = S.shipped_at,
             delivered_at = S.delivered_at, returned_at = S.returned_at,
             sale_price = S.sale_price
WHEN NOT MATCHED THEN
  INSERT (order_item_id, order_id, user_id, product_id, status, created_at,
          shipped_at, delivered_at, returned_at, sale_price, bulan_idx)
  VALUES (S.order_item_id, S.order_id, S.user_id, S.product_id, S.status, S.created_at,
          S.shipped_at, S.delivered_at, S.returned_at, S.sale_price,
          DATE_DIFF(DATE(S.created_at), DATE '2019-01-01', MONTH));

-- ============================================================
-- FILE: sql/05_gold_olap.sql
-- ============================================================
-- 05_gold_olap.sql : lapisan Gold dan kueri OLAP (Mg 13)
DROP TABLE IF EXISTS gold.penjualan_detail;

CREATE TABLE gold.penjualan_detail
PARTITION BY RANGE_BUCKET(bulan_idx, GENERATE_ARRAY(0, 120, 1))
CLUSTER BY kategori, negara
AS
SELECT
  oi.order_item_id,
  oi.bulan_idx,
  DATE(oi.created_at) AS tgl_order,
  p.category AS kategori,
  p.department,
  p.brand,
  u.country AS negara,
  u.traffic_source,
  oi.user_id,
  oi.status,
  oi.sale_price AS pendapatan,
  p.cost AS biaya,
  oi.sale_price - p.cost AS laba
FROM silver.order_items_opt AS oi
JOIN silver.products AS p ON oi.product_id = p.product_id
JOIN silver.users AS u ON oi.user_id = u.user_id
WHERE oi.status != 'Cancelled';

-- Verifikasi (hasil: 153601 baris, 2019-01-02 s.d. 2026-12-06)
SELECT COUNT(*) AS n, MIN(tgl_order) AS awal, MAX(tgl_order) AS akhir
FROM gold.penjualan_detail;

-- Ringkasan bulanan (dibaca Looker Studio)
CREATE OR REPLACE TABLE gold.penjualan_bulanan AS
SELECT
  DATE_TRUNC(tgl_order, MONTH) AS bulan,
  kategori, negara,
  ROUND(SUM(pendapatan), 2) AS pendapatan,
  ROUND(SUM(laba), 2) AS laba,
  COUNT(*) AS jml_item
FROM gold.penjualan_detail
WHERE status = 'Complete'
GROUP BY bulan, kategori, negara;

-- OLAP: ROLLUP (grand total terukur: 45410 item, 2699107.03)
SELECT
  negara, kategori,
  ROUND(SUM(pendapatan), 2) AS total_pendapatan,
  COUNT(*) AS jml_item,
  GROUPING(negara) AS is_total_negara,
  GROUPING(kategori) AS is_subtotal_kategori
FROM gold.penjualan_detail
WHERE status = 'Complete'
GROUP BY ROLLUP(negara, kategori)
ORDER BY negara, kategori;

-- OLAP: window functions (peringkat, kumulatif, pertumbuhan bulanan)
WITH per_kategori AS (
  SELECT bulan, kategori, SUM(pendapatan) AS pendapatan
  FROM gold.penjualan_bulanan
  GROUP BY bulan, kategori
)
SELECT
  bulan, kategori, pendapatan,
  RANK() OVER (PARTITION BY bulan ORDER BY pendapatan DESC) AS peringkat,
  SUM(pendapatan) OVER (PARTITION BY kategori ORDER BY bulan) AS kumulatif,
  ROUND(SAFE_DIVIDE(
    pendapatan - LAG(pendapatan) OVER (PARTITION BY kategori ORDER BY bulan),
    LAG(pendapatan) OVER (PARTITION BY kategori ORDER BY bulan)) * 100, 1) AS pertumbuhan_persen
FROM per_kategori
ORDER BY bulan DESC, peringkat;

-- ============================================================
-- FILE: sql/06_keamanan.sql
-- ============================================================
-- 06_keamanan.sql : masking PII lewat view (Mg 12)
-- STATUS: BELUM DIUJI di project ini. Jalankan setelah 05_gold_olap.sql.
CREATE OR REPLACE VIEW gold.v_users_masked AS
SELECT
  user_id,
  CONCAT(SUBSTR(first_name, 1, 1), '***') AS nama_depan_masked,
  CONCAT(SUBSTR(email, 1, 2), '***@', SPLIT(email, '@')[SAFE_OFFSET(1)]) AS email_masked,
  TO_HEX(SHA256(email)) AS email_hash,
  age, gender, state, country, traffic_source
FROM silver.users;

-- Perbandingan untuk bukti demo
SELECT user_id, first_name, email FROM silver.users LIMIT 5;
SELECT user_id, nama_depan_masked, email_masked FROM gold.v_users_masked LIMIT 5;

-- Langkah di Console (bukan SQL):
--  1. Dataset silver > Sharing > Authorize Views > tambahkan gold.v_users_masked.
--  2. Dataset gold > Sharing > Permissions > Add principal (akun magang),
--     role BigQuery Data Viewer. Jangan beri akses ke silver dan bronze.

-- ============================================================
-- FILE: sql/07_bqml.sql
-- ============================================================
-- 07_bqml.sql : BigQuery ML, prediksi retur barang (Mg 14)
-- STATUS: BELUM DIUJI di project ini. Jalankan setelah 05_gold_olap.sql.
CREATE OR REPLACE TABLE gold.fitur_retur AS
SELECT
  oi.order_item_id,
  oi.created_at,
  IF(oi.status = 'Returned', 1, 0) AS label_retur,
  p.category AS kategori,
  p.department,
  p.brand,
  u.country AS negara,
  u.traffic_source,
  u.gender,
  u.age,
  oi.sale_price
FROM silver.order_items_opt AS oi
JOIN silver.products AS p ON oi.product_id = p.product_id
JOIN silver.users AS u ON oi.user_id = u.user_id
WHERE oi.status != 'Cancelled';

-- Latih model pada pesanan lama (status sudah final)
CREATE OR REPLACE MODEL gold.model_retur
OPTIONS (
  model_type = 'LOGISTIC_REG',
  input_label_cols = ['label_retur'],
  auto_class_weights = TRUE
) AS
SELECT label_retur, kategori, department, brand, negara,
       traffic_source, gender, age, sale_price
FROM gold.fitur_retur
WHERE created_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 90 DAY);

-- Evaluasi model
SELECT precision, recall, accuracy, f1_score, roc_auc
FROM ML.EVALUATE(MODEL gold.model_retur);

-- Prediksi pesanan 90 hari terakhir, simpan ke tabel Gold
CREATE OR REPLACE TABLE gold.hasil_prediksi_retur AS
SELECT
  order_item_id, kategori, negara, sale_price,
  predicted_label_retur,
  (SELECT prob FROM UNNEST(predicted_label_retur_probs) WHERE label = 1) AS probabilitas_retur
FROM ML.PREDICT(
  MODEL gold.model_retur,
  (SELECT order_item_id, kategori, department, brand, negara,
          traffic_source, gender, age, sale_price
   FROM gold.fitur_retur
   WHERE created_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 90 DAY))
);

SELECT * FROM gold.hasil_prediksi_retur ORDER BY probabilitas_retur DESC LIMIT 20;

-- ============================================================
-- FILE: sql/08_inventaris_dan_arima.sql (ditambahkan 4 Des 2026)
-- Urutan demo: jalankan bagian ini setelah 07_bqml.
-- Inventaris dataset + model ARIMA_PLUS (pendapatan Complete per bulan).
-- ============================================================
-- Inventaris dataset Bronze, Silver, Gold
SELECT table_schema, table_name, table_type
FROM `praktikum-dwh-naren.bronze.INFORMATION_SCHEMA.TABLES`
UNION ALL
SELECT table_schema, table_name, table_type
FROM `praktikum-dwh-naren.silver.INFORMATION_SCHEMA.TABLES`
UNION ALL
SELECT table_schema, table_name, table_type
FROM `praktikum-dwh-naren.gold.INFORMATION_SCHEMA.TABLES`
ORDER BY table_schema, table_name;

-- Latih model ARIMA_PLUS (hasil terverifikasi 4 Des 2026: AIC terbaik 1778,38)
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

-- Evaluasi model
SELECT *
FROM ML.EVALUATE(MODEL `praktikum-dwh-naren.gold.model_pendapatan_arima`);

-- Ramal 6 bulan ke depan (Jan-Jun 2027), simpan ke Gold
CREATE OR REPLACE TABLE `praktikum-dwh-naren.gold.prediksi_pendapatan_bulanan` AS
SELECT *
FROM ML.FORECAST(
  MODEL `praktikum-dwh-naren.gold.model_pendapatan_arima`,
  STRUCT(6 AS horizon, 0.95 AS confidence_level)
);
