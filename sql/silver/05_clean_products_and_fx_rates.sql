IF OBJECT_ID('silver.products','U') IS NOT NULL DROP TABLE silver.products;
SELECT p.product_id,
       COALESCE(t.product_category_name_english, p.product_category_name, 'unknown') AS category,
       TRY_CAST(NULLIF(p.product_weight_g,'') AS INT) AS weight_g
INTO silver.products
FROM bronze.olist_products p
LEFT JOIN bronze.product_category_translation t
  ON t.product_category_name = p.product_category_name;
GO
IF OBJECT_ID('silver.sellers','U') IS NOT NULL DROP TABLE silver.sellers;
SELECT seller_id, LOWER(seller_city) AS city, UPPER(seller_state) AS state
INTO silver.sellers FROM bronze.olist_sellers;
GO
-- أسعار العملات: تقويم كامل + ملء الفجوات بآخر سعر معروف
IF OBJECT_ID('silver.fx_rates','U') IS NOT NULL DROP TABLE silver.fx_rates;
WITH days AS (
  SELECT CAST('2016-09-01' AS DATE) d
  UNION ALL SELECT DATEADD(DAY,1,d) FROM days WHERE d < '2018-10-31'
),
cur AS (SELECT DISTINCT currency FROM bronze.fx_rates)
SELECT d AS rate_date, c.currency,
  (SELECT TOP 1 TRY_CAST(f.rate AS DECIMAL(18,6)) FROM bronze.fx_rates f
    WHERE f.currency = c.currency AND CAST(f.rate_date AS DATE) <= d
    ORDER BY f.rate_date DESC) AS rate
INTO silver.fx_rates
FROM days CROSS JOIN cur c
OPTION (MAXRECURSION 1000);
