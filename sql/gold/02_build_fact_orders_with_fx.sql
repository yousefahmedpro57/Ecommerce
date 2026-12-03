IF OBJECT_ID('gold.fact_orders','U') IS NOT NULL DROP TABLE gold.fact_orders;

WITH olist AS (
  SELECT o.order_id, o.customer_key, i.product_id, i.seller_id, o.status,
         i.price, i.freight, o.purchase_ts, o.delivery_days, o.is_late, 'olist' AS source
  FROM silver.olist_orders o
  JOIN silver.olist_order_items i ON i.order_id = o.order_id
  WHERE o.purchase_ts IS NOT NULL
),
api AS (
  SELECT order_id, customer_key, product_id, seller_id, status,
         price, freight, purchase_ts,
         CAST(NULL AS INT) delivery_days, CAST(NULL AS INT) is_late, 'api' AS source
  FROM silver.api_orders
),
u AS (SELECT * FROM olist UNION ALL SELECT * FROM api),
u2 AS (
  SELECT *, CASE WHEN CAST(purchase_ts AS DATE) > '2018-10-31'
                 THEN CAST('2018-10-31' AS DATE)
                 ELSE CAST(purchase_ts AS DATE) END AS fx_date
  FROM u
)
SELECT
  u2.order_id,
  c.customer_sk, p.product_sk, s.seller_sk,
  CAST(FORMAT(u2.purchase_ts,'yyyyMMdd') AS INT) AS date_key,
  u2.status, u2.price, u2.freight, u2.price + u2.freight AS total_brl,
  CAST((u2.price + u2.freight) * usd.rate AS DECIMAL(14,2)) AS total_usd,
  CAST((u2.price + u2.freight) * eur.rate AS DECIMAL(14,2)) AS total_eur,
  u2.delivery_days, u2.is_late, u2.source
INTO gold.fact_orders
FROM u2
LEFT JOIN gold.dim_customer c ON c.customer_key = u2.customer_key
LEFT JOIN gold.dim_product  p ON p.product_id  = u2.product_id
LEFT JOIN gold.dim_seller   s ON s.seller_id   = u2.seller_id
LEFT JOIN silver.fx_rates usd ON usd.currency='USD' AND usd.rate_date = u2.fx_date
LEFT JOIN silver.fx_rates eur ON eur.currency='EUR' AND eur.rate_date = u2.fx_date;
