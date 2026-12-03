IF OBJECT_ID('silver.olist_orders','U') IS NOT NULL DROP TABLE silver.olist_orders;
SELECT
  order_id,
  CONCAT('olist-', customer_id)                               AS customer_key,
  LOWER(order_status)                                         AS status,
  TRY_CAST(NULLIF(order_purchase_timestamp,'') AS DATETIME2)      AS purchase_ts,
  TRY_CAST(NULLIF(order_approved_at,'') AS DATETIME2)             AS approved_ts,
  TRY_CAST(NULLIF(order_delivered_customer_date,'') AS DATETIME2) AS delivered_ts,
  TRY_CAST(NULLIF(order_estimated_delivery_date,'') AS DATETIME2) AS estimated_ts,
  DATEDIFF(DAY, TRY_CAST(NULLIF(order_purchase_timestamp,'') AS DATETIME2),
                TRY_CAST(NULLIF(order_delivered_customer_date,'') AS DATETIME2)) AS delivery_days,
  CASE WHEN TRY_CAST(NULLIF(order_delivered_customer_date,'') AS DATETIME2)
          > TRY_CAST(NULLIF(order_estimated_delivery_date,'') AS DATETIME2)
       THEN 1 ELSE 0 END                                      AS is_late
INTO silver.olist_orders
FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY _loaded_at DESC) rn
      FROM bronze.olist_orders) x
WHERE rn = 1;
