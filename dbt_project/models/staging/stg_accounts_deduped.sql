{{
    config(
        materialized='view',
        tags=['staging', 'accounts']
    )
}}

WITH source_data AS (
    SELECT
        account_id,
        customer_id,
        account_type,
        balance,
        status,
        source_created_at,
        source_updated_at,
        cdc_operation,
        cdc_timestamp,
        loaded_at,
        ROW_NUMBER() OVER (
            PARTITION BY account_id 
            ORDER BY cdc_timestamp DESC, loaded_at DESC
        ) as rn
    FROM {{ source('olap', 'stg_accounts') }}
    WHERE cdc_operation != 'DELETE'
)

SELECT
    account_id,
    customer_id,
    account_type,
    balance,
    status,
    source_created_at,
    source_updated_at,
    cdc_timestamp,
    loaded_at
FROM source_data
WHERE rn = 1

