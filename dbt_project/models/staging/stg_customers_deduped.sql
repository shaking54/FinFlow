{{
    config(
        materialized='view',
        tags=['staging', 'customers']
    )
}}

WITH source_data AS (
    SELECT
        customer_id,
        name,
        email,
        phone,
        dob,
        country,
        source_created_at,
        source_updated_at,
        cdc_operation,
        cdc_timestamp,
        loaded_at,
        ROW_NUMBER() OVER (
            PARTITION BY customer_id 
            ORDER BY cdc_timestamp DESC, loaded_at DESC
        ) as rn
    FROM {{ source('olap', 'stg_customers') }}
    WHERE cdc_operation != 'DELETE'
)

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
    loaded_at
FROM source_data
WHERE rn = 1

