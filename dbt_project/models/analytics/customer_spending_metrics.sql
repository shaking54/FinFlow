{{
    config(
        materialized='table',
        tags=['analytics', 'reporting', 'customers']
    )
}}

WITH customer_transactions AS (
    SELECT
        c.customer_id,
        c.name,
        c.email,
        c.country,
        COUNT(ft.transaction_id) as total_transactions,
        SUM(ft.amount) as total_spent,
        AVG(ft.amount) as avg_transaction_amount,
        MIN(ft.transaction_date) as first_transaction_date,
        MAX(ft.transaction_date) as last_transaction_date,
        DATE_PART('day', MAX(ft.transaction_date) - MIN(ft.transaction_date)) as days_active
    FROM {{ ref('fact_transactions') }} ft
    INNER JOIN {{ ref('dim_customers') }} c ON ft.customer_key = c.customer_key AND c.is_current = TRUE
    GROUP BY c.customer_id, c.name, c.email, c.country
),

favorite_merchants AS (
    SELECT
        c.customer_id,
        m.merchant_id as favorite_merchant_id,
        m.name as favorite_merchant_name,
        ROW_NUMBER() OVER (PARTITION BY c.customer_id ORDER BY COUNT(*) DESC) as merchant_rank
    FROM {{ ref('fact_transactions') }} ft
    INNER JOIN {{ ref('dim_customers') }} c ON ft.customer_key = c.customer_key AND c.is_current = TRUE
    INNER JOIN {{ ref('dim_merchants') }} m ON ft.merchant_key = m.merchant_key
    GROUP BY c.customer_id, m.merchant_id, m.name
)

SELECT
    ct.customer_id,
    ct.name,
    ct.email,
    ct.country,
    ct.total_transactions,
    ROUND(ct.total_spent::numeric, 2) as total_spent,
    ROUND(ct.avg_transaction_amount::numeric, 2) as avg_transaction_amount,
    ct.first_transaction_date,
    ct.last_transaction_date,
    ct.days_active::int,
    fm.favorite_merchant_id,
    fm.favorite_merchant_name,
    CURRENT_TIMESTAMP as created_at,
    CURRENT_TIMESTAMP as updated_at
FROM customer_transactions ct
LEFT JOIN favorite_merchants fm ON ct.customer_id = fm.customer_id AND fm.merchant_rank = 1
ORDER BY ct.total_spent DESC

