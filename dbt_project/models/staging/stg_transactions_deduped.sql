{{
    config(
        materialized='view',
        tags=['staging', 'transactions']
    )
}}

WITH source_data AS (
    SELECT
        transaction_id,
        account_id,
        merchant_id,
        transaction_date,
        amount,
        transaction_type,
        status,
        description,
        source_created_at,
        source_updated_at,
        cdc_operation,
        cdc_timestamp,
        loaded_at,
        ROW_NUMBER() OVER (
            PARTITION BY transaction_id 
            ORDER BY cdc_timestamp DESC, loaded_at DESC
        ) as rn
    FROM {{ source('olap', 'stg_transactions') }}
    WHERE cdc_operation != 'DELETE'
)

SELECT
    transaction_id,
    account_id,
    merchant_id,
    transaction_date,
    amount,
    transaction_type,
    status,
    description,
    source_created_at,
    source_updated_at,
    cdc_timestamp,
    loaded_at
FROM source_data
WHERE rn = 1

