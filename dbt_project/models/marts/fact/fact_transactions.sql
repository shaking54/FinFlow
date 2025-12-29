{{
    config(
        materialized='incremental',
        unique_key='transaction_id',
        on_schema_change='append_new_columns',
        tags=['fact', 'transactions']
    )
}}

WITH transactions AS (
    SELECT * FROM {{ ref('stg_transactions_deduped') }}
    {% if is_incremental() %}
        WHERE loaded_at > (SELECT MAX(updated_at) FROM {{ this }})
    {% endif %}
),

enriched_transactions AS (
    SELECT
        t.transaction_id,
        a.account_key,
        m.merchant_key,
        c.customer_key,
        dt.time_key,
        t.transaction_date,
        t.amount,
        t.transaction_type,
        t.status,
        t.description,
        CURRENT_TIMESTAMP as created_at,
        CURRENT_TIMESTAMP as updated_at
    FROM transactions t
    LEFT JOIN {{ ref('dim_accounts') }} a ON t.account_id = a.account_id
    LEFT JOIN {{ ref('dim_merchants') }} m ON t.merchant_id = m.merchant_id
    LEFT JOIN {{ ref('dim_customers') }} c ON a.customer_id = c.customer_id AND c.is_current = TRUE
    LEFT JOIN {{ ref('dim_time') }} dt ON DATE(t.transaction_date) = dt.date_value
)

SELECT
    ROW_NUMBER() OVER (ORDER BY transaction_date) as transaction_key,
    transaction_id,
    account_key,
    merchant_key,
    customer_key,
    time_key,
    transaction_date,
    amount,
    transaction_type,
    status,
    description,
    created_at,
    updated_at
FROM enriched_transactions

