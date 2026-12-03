IF OBJECT_ID('gold.dim_customer','U') IS NOT NULL DROP TABLE gold.dim_customer;
SELECT ROW_NUMBER() OVER (ORDER BY customer_key) AS customer_sk,
       customer_key, customer_unique_id, name, email, city, state, source
INTO gold.dim_customer FROM silver.customers;
GO
IF OBJECT_ID('gold.dim_product','U') IS NOT NULL DROP TABLE gold.dim_product;
SELECT ROW_NUMBER() OVER (ORDER BY product_id) AS product_sk,
       product_id, category, weight_g
INTO gold.dim_product FROM silver.products;
GO
IF OBJECT_ID('gold.dim_seller','U') IS NOT NULL DROP TABLE gold.dim_seller;
SELECT ROW_NUMBER() OVER (ORDER BY seller_id) AS seller_sk,
       seller_id, city, state
INTO gold.dim_seller FROM silver.sellers;
GO
IF OBJECT_ID('gold.dim_date','U') IS NOT NULL DROP TABLE gold.dim_date;
WITH d AS (
  SELECT CAST('2016-01-01' AS DATE) dt
  UNION ALL SELECT DATEADD(DAY,1,dt) FROM d WHERE dt < '2026-12-31'
)
SELECT CAST(FORMAT(dt,'yyyyMMdd') AS INT) AS date_key, dt AS full_date,
       YEAR(dt) AS year, MONTH(dt) AS month, DATENAME(MONTH,dt) AS month_name,
       DATEPART(QUARTER,dt) AS quarter, DATENAME(WEEKDAY,dt) AS weekday
INTO gold.dim_date FROM d OPTION (MAXRECURSION 5000);
GO
IF OBJECT_ID('gold.dim_currency','U') IS NOT NULL DROP TABLE gold.dim_currency;
SELECT * INTO gold.dim_currency FROM (VALUES
  ('BRL','Brazilian Real'),('USD','US Dollar'),('EUR','Euro')) v(currency_code, currency_name);
