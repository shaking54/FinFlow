{{
    config(
        materialized='table',
        tags=['dimension', 'customers', 'scd_type_2']
    )
}}

WITH customer_changes AS (
    SELECT
        customer_id,
        name,
        email,
        phone,
        dob,
        country,
        source_created_at,
        source_updated_at,
        cdc_timestamp,
        loaded_at,
        LAG(email) OVER (PARTITION BY customer_id ORDER BY cdc_timestamp) as prev_email,
        LAG(country) OVER (PARTITION BY customer_id ORDER BY cdc_timestamp) as prev_country,
        LAG(phone) OVER (PARTITION BY customer_id ORDER BY cdc_timestamp) as prev_phone
    FROM {{ ref('stg_customers_deduped') }}
),

customer_scd AS (
    SELECT
        customer_id,
        name,
        email,
        phone,
        dob,
        country,
        cdc_timestamp as valid_from,
        LEAD(cdc_timestamp) OVER (PARTITION BY customer_id ORDER BY cdc_timestamp) as valid_to,
        CASE 
            WHEN LEAD(cdc_timestamp) OVER (PARTITION BY customer_id ORDER BY cdc_timestamp) IS NULL 
            THEN TRUE 
            ELSE FALSE 
        END as is_current,
        source_created_at,
        source_updated_at
    FROM customer_changes
    WHERE 
        -- Include first record or records where attributes changed
        prev_email IS NULL 
        OR email != prev_email 
        OR country != prev_country 
        OR phone != prev_phone
)

SELECT
    ROW_NUMBER() OVER (ORDER BY customer_id, valid_from) as customer_key,
    customer_id,
    name,
    email,
    phone,
    dob,
    country,
    valid_from,
    valid_to,
    is_current,
    CURRENT_TIMESTAMP as created_at,
    CURRENT_TIMESTAMP as updated_at
FROM customer_scd

