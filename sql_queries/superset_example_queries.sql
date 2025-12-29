-- Example SQL Queries for Superset Dashboards
-- Financial CDC Pipeline

-- ========================================
-- Real-Time Transactions Dashboard
-- ========================================

-- 1. Transaction Count (Last 5 Minutes)
SELECT 
    COUNT(*) as transaction_count,
    SUM(amount) as total_amount
FROM olap.fact_transactions
WHERE transaction_date >= NOW() - INTERVAL '5 minutes';

-- 2. Transaction Volume by Type (Last Hour)
SELECT 
    transaction_type,
    COUNT(*) as count,
    SUM(amount) as total_amount,
    AVG(amount) as avg_amount
FROM olap.fact_transactions
WHERE transaction_date >= NOW() - INTERVAL '1 hour'
GROUP BY transaction_type;

-- 3. Top 10 Merchants by Transaction Count (Today)
SELECT 
    m.name as merchant_name,
    m.category,
    COUNT(ft.transaction_id) as transaction_count,
    SUM(ft.amount) as total_revenue
FROM olap.fact_transactions ft
JOIN olap.dim_merchants m ON ft.merchant_key = m.merchant_key
WHERE DATE(ft.transaction_date) = CURRENT_DATE
GROUP BY m.name, m.category
ORDER BY transaction_count DESC
LIMIT 10;

-- 4. Transaction Trend (Last 24 Hours, Hourly)
SELECT 
    DATE_TRUNC('hour', transaction_date) as hour,
    COUNT(*) as transaction_count,
    SUM(amount) as total_amount
FROM olap.fact_transactions
WHERE transaction_date >= NOW() - INTERVAL '24 hours'
GROUP BY DATE_TRUNC('hour', transaction_date)
ORDER BY hour;

-- ========================================
-- Customer Analytics Dashboard
-- ========================================

-- 5. Customer Acquisition Trend (Daily, Last 30 Days)
SELECT 
    DATE(valid_from) as acquisition_date,
    COUNT(*) as new_customers
FROM olap.dim_customers
WHERE valid_from >= CURRENT_DATE - INTERVAL '30 days'
    AND is_current = TRUE
GROUP BY DATE(valid_from)
ORDER BY acquisition_date;

-- 6. Geographic Distribution (Top 10 Countries)
SELECT 
    c.country,
    COUNT(DISTINCT c.customer_id) as customer_count,
    COUNT(ft.transaction_id) as transaction_count,
    SUM(ft.amount) as total_spent
FROM olap.dim_customers c
JOIN olap.fact_transactions ft ON c.customer_key = ft.customer_key
WHERE c.is_current = TRUE
GROUP BY c.country
ORDER BY customer_count DESC
LIMIT 10;

-- 7. Top 20 Customers by Spending
SELECT 
    name,
    email,
    country,
    total_spent,
    total_transactions,
    avg_transaction_amount
FROM olap.customer_spending_metrics
ORDER BY total_spent DESC
LIMIT 20;

-- 8. Customer Lifetime Value Distribution
SELECT 
    CASE 
        WHEN total_spent < 1000 THEN '0-1K'
        WHEN total_spent < 5000 THEN '1K-5K'
        WHEN total_spent < 10000 THEN '5K-10K'
        WHEN total_spent < 50000 THEN '10K-50K'
        ELSE '50K+'
    END as spending_bracket,
    COUNT(*) as customer_count,
    SUM(total_spent) as bracket_total
FROM olap.customer_spending_metrics
GROUP BY spending_bracket
ORDER BY MIN(total_spent);

-- ========================================
-- Financial Metrics Dashboard
-- ========================================

-- 9. Daily Transaction Volume (Last 30 Days)
SELECT 
    summary_date,
    total_transactions,
    total_amount,
    credit_amount,
    debit_amount,
    avg_transaction_amount
FROM olap.daily_transaction_summary
WHERE summary_date >= CURRENT_DATE - INTERVAL '30 days'
ORDER BY summary_date;

-- 10. Monthly Comparison (Current vs Previous Month)
WITH current_month AS (
    SELECT 
        SUM(total_transactions) as transactions,
        SUM(total_amount) as amount
    FROM olap.daily_transaction_summary
    WHERE DATE_TRUNC('month', summary_date) = DATE_TRUNC('month', CURRENT_DATE)
),
previous_month AS (
    SELECT 
        SUM(total_transactions) as transactions,
        SUM(total_amount) as amount
    FROM olap.daily_transaction_summary
    WHERE DATE_TRUNC('month', summary_date) = DATE_TRUNC('month', CURRENT_DATE - INTERVAL '1 month')
)
SELECT 
    'Current Month' as period,
    cm.transactions,
    cm.amount,
    ROUND(((cm.transactions - pm.transactions)::numeric / pm.transactions * 100), 2) as transaction_growth_pct,
    ROUND(((cm.amount - pm.amount)::numeric / pm.amount * 100), 2) as amount_growth_pct
FROM current_month cm, previous_month pm
UNION ALL
SELECT 
    'Previous Month' as period,
    transactions,
    amount,
    NULL as transaction_growth_pct,
    NULL as amount_growth_pct
FROM previous_month;

-- 11. Account Balance Distribution
SELECT 
    CASE 
        WHEN current_balance < 1000 THEN '0-1K'
        WHEN current_balance < 5000 THEN '1K-5K'
        WHEN current_balance < 10000 THEN '5K-10K'
        WHEN current_balance < 50000 THEN '10K-50K'
        ELSE '50K+'
    END as balance_bracket,
    COUNT(*) as account_count,
    SUM(current_balance) as total_balance
FROM olap.dim_accounts
WHERE status = 'active'
GROUP BY balance_bracket
ORDER BY MIN(current_balance);

-- 12. Credit vs Debit Trend (Last 7 Days)
SELECT 
    summary_date,
    credit_count,
    debit_count,
    credit_amount,
    debit_amount
FROM olap.daily_transaction_summary
WHERE summary_date >= CURRENT_DATE - INTERVAL '7 days'
ORDER BY summary_date;

-- ========================================
-- Merchant Performance Dashboard
-- ========================================

-- 13. Top Performing Merchants
SELECT 
    name,
    category,
    total_revenue,
    total_transactions,
    avg_transaction_amount,
    unique_customers
FROM olap.merchant_performance
ORDER BY total_revenue DESC
LIMIT 20;

-- 14. Revenue by Merchant Category
SELECT 
    category,
    COUNT(*) as merchant_count,
    SUM(total_revenue) as category_revenue,
    SUM(total_transactions) as category_transactions,
    AVG(avg_transaction_amount) as avg_ticket_size
FROM olap.merchant_performance
GROUP BY category
ORDER BY category_revenue DESC;

-- 15. Merchant Growth (Compare Last 7 Days vs Previous 7 Days)
WITH recent_week AS (
    SELECT 
        m.merchant_id,
        m.name,
        COUNT(ft.transaction_id) as transactions,
        SUM(ft.amount) as revenue
    FROM olap.fact_transactions ft
    JOIN olap.dim_merchants m ON ft.merchant_key = m.merchant_key
    WHERE ft.transaction_date >= CURRENT_DATE - INTERVAL '7 days'
        AND ft.transaction_date < CURRENT_DATE
    GROUP BY m.merchant_id, m.name
),
previous_week AS (
    SELECT 
        m.merchant_id,
        COUNT(ft.transaction_id) as transactions,
        SUM(ft.amount) as revenue
    FROM olap.fact_transactions ft
    JOIN olap.dim_merchants m ON ft.merchant_key = m.merchant_key
    WHERE ft.transaction_date >= CURRENT_DATE - INTERVAL '14 days'
        AND ft.transaction_date < CURRENT_DATE - INTERVAL '7 days'
    GROUP BY m.merchant_id
)
SELECT 
    rw.name,
    rw.transactions as recent_transactions,
    pw.transactions as previous_transactions,
    ROUND(((rw.transactions - pw.transactions)::numeric / pw.transactions * 100), 2) as growth_pct,
    rw.revenue as recent_revenue,
    pw.revenue as previous_revenue
FROM recent_week rw
JOIN previous_week pw ON rw.merchant_id = pw.merchant_id
WHERE pw.transactions > 0
ORDER BY growth_pct DESC
LIMIT 20;

