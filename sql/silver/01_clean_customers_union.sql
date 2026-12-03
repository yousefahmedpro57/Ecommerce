IF OBJECT_ID('silver.customers','U') IS NOT NULL DROP TABLE silver.customers;

SELECT customer_key, customer_id, customer_unique_id, name, email, phone,
       city, state, registered_at, source
INTO silver.customers
FROM (
    -- Olist
    SELECT
        CONCAT('olist-', customer_id)                 AS customer_key,
        customer_id,
        customer_unique_id,
        CAST(NULL AS NVARCHAR(200))                   AS name,
        CAST(NULL AS NVARCHAR(200))                   AS email,
        CAST(NULL AS NVARCHAR(100))                   AS phone,
        LOWER(LTRIM(RTRIM(customer_city)))            AS city,
        UPPER(LTRIM(RTRIM(customer_state)))           AS state,
        CAST(NULL AS DATETIME2)                       AS registered_at,
        'olist'                                       AS source,
        ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY _loaded_at DESC) AS rn
    FROM bronze.olist_customers

    UNION ALL

    -- Mock API (نشيل الـ duplicates ونسيب أحدث نسخة)
    SELECT
        CONCAT('api-', customer_id),
        customer_id,
        customer_id,
        name,
        LOWER(LTRIM(RTRIM(email))),
        phone,
        LOWER(LTRIM(RTRIM(city))),
        UPPER(LTRIM(RTRIM(state))),
        TRY_CAST(registered_at AS DATETIME2),
        'api',
        ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY updated_at DESC, _loaded_at DESC)
    FROM bronze.api_customers
) x
WHERE rn = 1;
