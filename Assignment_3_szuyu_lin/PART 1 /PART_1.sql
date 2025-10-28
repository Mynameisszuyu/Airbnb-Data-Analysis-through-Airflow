
CREATE SCHEMA IF NOT EXISTS bronze;



SELECT COUNT(*) FROM bronze.listings_05_2020_raw;
SELECT COUNT(*) FROM bronze.census_g01_raw;
SELECT COUNT(*) FROM bronze.census_g02_raw;
SELECT COUNT(*) FROM bronze.nsw_lga_code_raw;


SELECT current_database();

SELECT table_catalog, table_schema, table_name
FROM information_schema.tables
WHERE table_name ILIKE 'nsw_lga_suburb_raw';

SELECT COUNT(*) FROM bronze.nsw_lga_suburb_raw;

