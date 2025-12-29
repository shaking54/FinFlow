{{
    config(
        materialized='view',
        tags=['staging', 'merchants']
    )
}}

WITH source_data AS (
    SELECT
        merchant_id,
        name,
        category,
        location,
        source_created_at,
        source_updated_at,
        cdc_operation,
        cdc_timestamp,
        loaded_at,
        ROW_NUMBER() OVER (
            PARTITION BY merchant_id 
            ORDER BY cdc_timestamp DESC, loaded_at DESC
        ) as rn
    FROM {{ source('olap', 'stg_merchants') }}
    WHERE cdc_operation != 'DELETE'
)

SELECT
    merchant_id,
    name,
    category,
    location,
    source_created_at,
    source_updated_at,
    cdc_timestamp,
    loaded_at
FROM source_data
WHERE rn = 1

