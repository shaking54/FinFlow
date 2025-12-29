-- OLAP Database Schema for Financial CDC Pipeline
-- This schema represents the analytical database where data warehouse tables are stored

-- Create OLAP schema
CREATE SCHEMA IF NOT EXISTS olap;

-- Set search path
SET search_path TO olap, public;

-- ==============================
-- STAGING TABLES (Raw CDC Data)
-- ==============================

-- Staging table for customers (receives data from Kafka consumer)
CREATE TABLE IF NOT EXISTS olap.stg_customers (
    customer_id VARCHAR(50) PRIMARY KEY,
    name VARCHAR(255),
    email VARCHAR(255),
    phone VARCHAR(50),
    dob DATE,
    country VARCHAR(100),
    source_created_at TIMESTAMP,
    source_updated_at TIMESTAMP,
    cdc_operation VARCHAR(10), -- INSERT, UPDATE, DELETE
    cdc_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_stg_customers_loaded_at ON olap.stg_customers(loaded_at);

-- Staging table for merchants
CREATE TABLE IF NOT EXISTS olap.stg_merchants (
    merchant_id VARCHAR(50) PRIMARY KEY,
    name VARCHAR(255),
    category VARCHAR(100),
    location VARCHAR(255),
    source_created_at TIMESTAMP,
    source_updated_at TIMESTAMP,
    cdc_operation VARCHAR(10),
    cdc_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_stg_merchants_loaded_at ON olap.stg_merchants(loaded_at);

-- Staging table for accounts
CREATE TABLE IF NOT EXISTS olap.stg_accounts (
    account_id VARCHAR(50) PRIMARY KEY,
    customer_id VARCHAR(50),
    account_type VARCHAR(50),
    balance DECIMAL(15, 2),
    status VARCHAR(20),
    source_created_at TIMESTAMP,
    source_updated_at TIMESTAMP,
    cdc_operation VARCHAR(10),
    cdc_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_stg_accounts_customer_id ON olap.stg_accounts(customer_id);
CREATE INDEX idx_stg_accounts_loaded_at ON olap.stg_accounts(loaded_at);

-- Staging table for transactions
CREATE TABLE IF NOT EXISTS olap.stg_transactions (
    transaction_id VARCHAR(50) PRIMARY KEY,
    account_id VARCHAR(50),
    merchant_id VARCHAR(50),
    transaction_date TIMESTAMP,
    amount DECIMAL(15, 2),
    transaction_type VARCHAR(20),
    status VARCHAR(20),
    description TEXT,
    source_created_at TIMESTAMP,
    source_updated_at TIMESTAMP,
    cdc_operation VARCHAR(10),
    cdc_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_stg_transactions_account_id ON olap.stg_transactions(account_id);
CREATE INDEX idx_stg_transactions_merchant_id ON olap.stg_transactions(merchant_id);
CREATE INDEX idx_stg_transactions_date ON olap.stg_transactions(transaction_date);
CREATE INDEX idx_stg_transactions_loaded_at ON olap.stg_transactions(loaded_at);

-- ==============================
-- DATA WAREHOUSE TABLES
-- These will be populated by dbt models
-- ==============================

-- Dimension: Customers (SCD Type 2)
CREATE TABLE IF NOT EXISTS olap.dim_customers (
    customer_key SERIAL PRIMARY KEY,
    customer_id VARCHAR(50) NOT NULL,
    name VARCHAR(255),
    email VARCHAR(255),
    phone VARCHAR(50),
    dob DATE,
    country VARCHAR(100),
    valid_from TIMESTAMP NOT NULL,
    valid_to TIMESTAMP,
    is_current BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_dim_customers_id ON olap.dim_customers(customer_id);
CREATE INDEX idx_dim_customers_is_current ON olap.dim_customers(is_current);

-- Dimension: Merchants
CREATE TABLE IF NOT EXISTS olap.dim_merchants (
    merchant_key SERIAL PRIMARY KEY,
    merchant_id VARCHAR(50) UNIQUE NOT NULL,
    name VARCHAR(255),
    category VARCHAR(100),
    location VARCHAR(255),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_dim_merchants_id ON olap.dim_merchants(merchant_id);
CREATE INDEX idx_dim_merchants_category ON olap.dim_merchants(category);

-- Dimension: Accounts
CREATE TABLE IF NOT EXISTS olap.dim_accounts (
    account_key SERIAL PRIMARY KEY,
    account_id VARCHAR(50) UNIQUE NOT NULL,
    customer_id VARCHAR(50),
    account_type VARCHAR(50),
    current_balance DECIMAL(15, 2),
    status VARCHAR(20),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_dim_accounts_id ON olap.dim_accounts(account_id);
CREATE INDEX idx_dim_accounts_customer_id ON olap.dim_accounts(customer_id);

-- Dimension: Time
CREATE TABLE IF NOT EXISTS olap.dim_time (
    time_key SERIAL PRIMARY KEY,
    date_value DATE UNIQUE NOT NULL,
    year INT NOT NULL,
    quarter INT NOT NULL,
    month INT NOT NULL,
    month_name VARCHAR(20),
    week INT NOT NULL,
    day INT NOT NULL,
    day_name VARCHAR(20),
    is_weekend BOOLEAN,
    is_holiday BOOLEAN DEFAULT FALSE
);

CREATE INDEX idx_dim_time_date ON olap.dim_time(date_value);
CREATE INDEX idx_dim_time_year_month ON olap.dim_time(year, month);

-- Fact: Transactions
CREATE TABLE IF NOT EXISTS olap.fact_transactions (
    transaction_key SERIAL PRIMARY KEY,
    transaction_id VARCHAR(50) UNIQUE NOT NULL,
    account_key INT REFERENCES olap.dim_accounts(account_key),
    merchant_key INT REFERENCES olap.dim_merchants(merchant_key),
    customer_key INT REFERENCES olap.dim_customers(customer_key),
    time_key INT REFERENCES olap.dim_time(time_key),
    transaction_date TIMESTAMP NOT NULL,
    amount DECIMAL(15, 2) NOT NULL,
    transaction_type VARCHAR(20) NOT NULL,
    status VARCHAR(20),
    description TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_fact_transactions_id ON olap.fact_transactions(transaction_id);
CREATE INDEX idx_fact_transactions_account_key ON olap.fact_transactions(account_key);
CREATE INDEX idx_fact_transactions_merchant_key ON olap.fact_transactions(merchant_key);
CREATE INDEX idx_fact_transactions_customer_key ON olap.fact_transactions(customer_key);
CREATE INDEX idx_fact_transactions_time_key ON olap.fact_transactions(time_key);
CREATE INDEX idx_fact_transactions_date ON olap.fact_transactions(transaction_date);

-- ==============================
-- ANALYTICAL AGGREGATION TABLES
-- ==============================

-- Daily transaction summary
CREATE TABLE IF NOT EXISTS olap.daily_transaction_summary (
    summary_date DATE PRIMARY KEY,
    total_transactions INT,
    total_amount DECIMAL(15, 2),
    credit_count INT,
    credit_amount DECIMAL(15, 2),
    debit_count INT,
    debit_amount DECIMAL(15, 2),
    avg_transaction_amount DECIMAL(15, 2),
    unique_customers INT,
    unique_merchants INT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Customer spending metrics
CREATE TABLE IF NOT EXISTS olap.customer_spending_metrics (
    customer_id VARCHAR(50) PRIMARY KEY,
    total_transactions INT,
    total_spent DECIMAL(15, 2),
    avg_transaction_amount DECIMAL(15, 2),
    first_transaction_date TIMESTAMP,
    last_transaction_date TIMESTAMP,
    days_active INT,
    favorite_merchant_id VARCHAR(50),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Merchant performance metrics
CREATE TABLE IF NOT EXISTS olap.merchant_performance (
    merchant_id VARCHAR(50) PRIMARY KEY,
    total_transactions INT,
    total_revenue DECIMAL(15, 2),
    avg_transaction_amount DECIMAL(15, 2),
    unique_customers INT,
    first_transaction_date TIMESTAMP,
    last_transaction_date TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Grant privileges
GRANT ALL PRIVILEGES ON SCHEMA olap TO postgres;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA olap TO postgres;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA olap TO postgres;

-- Populate initial time dimension (2020-2030)
INSERT INTO olap.dim_time (date_value, year, quarter, month, month_name, week, day, day_name, is_weekend)
SELECT 
    date_value,
    EXTRACT(YEAR FROM date_value)::INT,
    EXTRACT(QUARTER FROM date_value)::INT,
    EXTRACT(MONTH FROM date_value)::INT,
    TO_CHAR(date_value, 'Month'),
    EXTRACT(WEEK FROM date_value)::INT,
    EXTRACT(DAY FROM date_value)::INT,
    TO_CHAR(date_value, 'Day'),
    EXTRACT(ISODOW FROM date_value) IN (6, 7)
FROM generate_series('2020-01-01'::DATE, '2030-12-31'::DATE, '1 day'::INTERVAL) AS date_value
ON CONFLICT (date_value) DO NOTHING;

-- Display summary
DO $$
BEGIN
    RAISE NOTICE 'OLAP schema created successfully!';
    RAISE NOTICE 'Staging tables: stg_customers, stg_merchants, stg_accounts, stg_transactions';
    RAISE NOTICE 'Dimension tables: dim_customers, dim_merchants, dim_accounts, dim_time';
    RAISE NOTICE 'Fact table: fact_transactions';
    RAISE NOTICE 'Analytical tables: daily_transaction_summary, customer_spending_metrics, merchant_performance';
END $$;

