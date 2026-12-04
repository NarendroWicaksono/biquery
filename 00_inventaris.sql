-- Proyek UAS Data Warehouse — Inventaris dataset
-- Project: praktikum-dwh-naren (Sandbox, tanpa billing)
-- Diperiksa 4 Des 2026, 09:39-09:56 WIB
-- Dataset: bronze (5 tabel), silver (5 tabel), gold (2 tabel + 1 view)
-- gold.penjualan_detail: 153.601 baris, terpartisi bulan_idx 0-95
-- gold.penjualan_bulanan: 12.294 baris, hanya status Complete
-- gold.v_users_masked: view pengguna termasking (tanpa PII)

SELECT table_schema, table_name, table_type
FROM `praktikum-dwh-naren.bronze.INFORMATION_SCHEMA.TABLES`
UNION ALL
SELECT table_schema, table_name, table_type
FROM `praktikum-dwh-naren.silver.INFORMATION_SCHEMA.TABLES`
UNION ALL
SELECT table_schema, table_name, table_type
FROM `praktikum-dwh-naren.gold.INFORMATION_SCHEMA.TABLES`
ORDER BY table_schema, table_name;
