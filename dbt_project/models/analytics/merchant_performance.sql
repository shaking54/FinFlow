{{
    config(
        materialized='table',
        tags=['analytics', 'reporting', 'merchants']
    )
}}

WITH merchant_stats AS (
    SELECT
        m.merchant_id,
        m.name,
        m.category,
        m.location,
        COUNT(ft.transaction_id) as total_transactions,
        SUM(ft.amount) as total_revenue,
        AVG(ft.amount) as avg_transaction_amount,
        COUNT(DISTINCT ft.customer_key) as unique_customers,
        MIN(ft.transaction_date) as first_transaction_date,
        MAX(ft.transaction_date) as last_transaction_date
    FROM {{ ref('fact_transactions') }} ft
    INNER JOIN {{ ref('dim_merchants') }} m ON ft.merchant_key = m.merchant_key
    GROUP BY m.merchant_id, m.name, m.category, m.location
)

SELECT
    merchant_id,
    name,
    category,
    location,
    total_transactions,
    ROUND(total_revenue::numeric, 2) as total_revenue,
    ROUND(avg_transaction_amount::numeric, 2) as avg_transaction_amount,
    unique_customers,
    first_transaction_date,
    last_transaction_date,
    CURRENT_TIMESTAMP as created_at,
    CURRENT_TIMESTAMP as updated_at
FROM merchant_stats
ORDER BY total_revenue DESC

