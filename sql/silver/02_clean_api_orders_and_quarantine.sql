IF OBJECT_ID('silver.rejected_rows','U') IS NULL
CREATE TABLE silver.rejected_rows (
    source_table NVARCHAR(100), business_key NVARCHAR(100),
    reject_reason NVARCHAR(200), raw_json NVARCHAR(MAX), rejected_at DATETIME2
);
DELETE FROM silver.rejected_rows WHERE source_table = 'bronze.api_orders';

-- 1) dedupe + تنضيف أولي
IF OBJECT_ID('tempdb..#o') IS NOT NULL DROP TABLE #o;
SELECT *,
  ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC, _loaded_at DESC) AS rn
INTO #o FROM bronze.api_orders;

-- 2) المرفوض
INSERT INTO silver.rejected_rows
SELECT 'bronze.api_orders', order_id,
  CASE
    WHEN customer_id IS NULL OR customer_id IN ('None','') THEN 'missing customer_id'
    WHEN TRY_CAST(price AS DECIMAL(12,2)) IS NULL OR TRY_CAST(price AS DECIMAL(12,2)) < 0 THEN 'invalid price'
    WHEN TRY_CAST(purchase_ts AS DATETIME2) IS NULL THEN 'invalid purchase_ts'
  END,
  _raw_json, SYSUTCDATETIME()
FROM #o
WHERE rn = 1 AND (
     customer_id IS NULL OR customer_id IN ('None','')
  OR TRY_CAST(price AS DECIMAL(12,2)) IS NULL OR TRY_CAST(price AS DECIMAL(12,2)) < 0
  OR TRY_CAST(purchase_ts AS DATETIME2) IS NULL);

-- 3) الصالح
IF OBJECT_ID('silver.api_orders','U') IS NOT NULL DROP TABLE silver.api_orders;
SELECT
  order_id,
  CONCAT('api-', customer_id)                       AS customer_key,
  product_id, seller_id,
  LOWER(LTRIM(RTRIM(status)))                       AS status,
  CAST(price AS DECIMAL(12,2))                      AS price,
  CAST(freight AS DECIMAL(12,2))                    AS freight,
  CAST(purchase_ts AS DATETIME2)                    AS purchase_ts,
  CAST(updated_at AS DATETIME2)                     AS updated_at
INTO silver.api_orders
FROM #o
WHERE rn = 1
  AND customer_id IS NOT NULL AND customer_id NOT IN ('None','')
  AND TRY_CAST(price AS DECIMAL(12,2)) >= 0
  AND TRY_CAST(purchase_ts AS DATETIME2) IS NOT NULL;
