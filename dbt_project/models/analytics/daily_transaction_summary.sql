{{
    config(
        materialized='table',
        tags=['analytics', 'reporting', 'daily']
    )
}}

WITH daily_stats AS (
    SELECT
        DATE(ft.transaction_date) as summary_date,
        COUNT(*) as total_transactions,
        SUM(ft.amount) as total_amount,
        SUM(CASE WHEN ft.transaction_type = 'Credit' THEN 1 ELSE 0 END) as credit_count,
        SUM(CASE WHEN ft.transaction_type = 'Credit' THEN ft.amount ELSE 0 END) as credit_amount,
        SUM(CASE WHEN ft.transaction_type = 'Debit' THEN 1 ELSE 0 END) as debit_count,
        SUM(CASE WHEN ft.transaction_type = 'Debit' THEN ft.amount ELSE 0 END) as debit_amount,
        AVG(ft.amount) as avg_transaction_amount,
        COUNT(DISTINCT ft.customer_key) as unique_customers,
        COUNT(DISTINCT ft.merchant_key) as unique_merchants
    FROM {{ ref('fact_transactions') }} ft
    GROUP BY DATE(ft.transaction_date)
)

SELECT
    summary_date,
    total_transactions,
    ROUND(total_amount::numeric, 2) as total_amount,
    credit_count,
    ROUND(credit_amount::numeric, 2) as credit_amount,
    debit_count,
    ROUND(debit_amount::numeric, 2) as debit_amount,
    ROUND(avg_transaction_amount::numeric, 2) as avg_transaction_amount,
    unique_customers,
    unique_merchants,
    CURRENT_TIMESTAMP as created_at,
    CURRENT_TIMESTAMP as updated_at
FROM daily_stats
ORDER BY summary_date DESC

