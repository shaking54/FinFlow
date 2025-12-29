{{
    config(
        materialized='table',
        tags=['dimension', 'merchants']
    )
}}

SELECT
    ROW_NUMBER() OVER (ORDER BY merchant_id) as merchant_key,
    merchant_id,
    name,
    category,
    location,
    CURRENT_TIMESTAMP as created_at,
    CURRENT_TIMESTAMP as updated_at
FROM {{ ref('stg_merchants_deduped') }}

