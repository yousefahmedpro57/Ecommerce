IF OBJECT_ID('silver.olist_order_items','U') IS NOT NULL DROP TABLE silver.olist_order_items;
SELECT order_id,
       TRY_CAST(order_item_id AS INT)            AS item_no,
       product_id, seller_id,
       TRY_CAST(price AS DECIMAL(12,2))          AS price,
       TRY_CAST(freight_value AS DECIMAL(12,2))  AS freight
INTO silver.olist_order_items
FROM bronze.olist_order_items;
GO
IF OBJECT_ID('silver.olist_payments','U') IS NOT NULL DROP TABLE silver.olist_payments;
SELECT order_id, payment_type,
       TRY_CAST(payment_installments AS INT)     AS installments,
       TRY_CAST(payment_value AS DECIMAL(12,2))  AS payment_value
INTO silver.olist_payments
FROM bronze.olist_order_payments;
