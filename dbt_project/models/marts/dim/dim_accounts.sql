{{
    config(
        materialized='table',
        tags=['dimension', 'accounts']
    )
}}

SELECT
    ROW_NUMBER() OVER (ORDER BY account_id) as account_key,
    account_id,
    customer_id,
    account_type,
    balance as current_balance,
    status,
    CURRENT_TIMESTAMP as created_at,
    CURRENT_TIMESTAMP as updated_at
FROM {{ ref('stg_accounts_deduped') }}

