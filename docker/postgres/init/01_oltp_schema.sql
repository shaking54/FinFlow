-- OLTP Database Schema for Financial CDC Pipeline
-- This schema represents the operational database where transactional data is stored

-- Create OLTP schema
CREATE SCHEMA IF NOT EXISTS oltp;

-- Set search path
SET search_path TO oltp, public;

-- Create customers table (master data)
CREATE TABLE IF NOT EXISTS oltp.customers (
    customer_id VARCHAR(50) PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    email VARCHAR(255) UNIQUE NOT NULL,
    phone VARCHAR(50),
    dob DATE,
    country VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create index on email for faster lookups
CREATE INDEX idx_customers_email ON oltp.customers(email);
CREATE INDEX idx_customers_country ON oltp.customers(country);

-- Create merchants table
CREATE TABLE IF NOT EXISTS oltp.merchants (
    merchant_id VARCHAR(50) PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    category VARCHAR(100),
    location VARCHAR(255),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create index on merchant category
CREATE INDEX idx_merchants_category ON oltp.merchants(category);

-- Create accounts table
CREATE TABLE IF NOT EXISTS oltp.accounts (
    account_id VARCHAR(50) PRIMARY KEY,
    customer_id VARCHAR(50) NOT NULL REFERENCES oltp.customers(customer_id),
    account_type VARCHAR(50) NOT NULL,
    balance DECIMAL(15, 2) DEFAULT 0.00,
    status VARCHAR(20) DEFAULT 'active',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create indexes on accounts
CREATE INDEX idx_accounts_customer_id ON oltp.accounts(customer_id);
CREATE INDEX idx_accounts_status ON oltp.accounts(status);

-- Create transactions table (fact table in OLTP)
CREATE TABLE IF NOT EXISTS oltp.transactions (
    transaction_id VARCHAR(50) PRIMARY KEY,
    account_id VARCHAR(50) NOT NULL REFERENCES oltp.accounts(account_id),
    merchant_id VARCHAR(50) NOT NULL REFERENCES oltp.merchants(merchant_id),
    transaction_date TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    amount DECIMAL(15, 2) NOT NULL,
    transaction_type VARCHAR(20) NOT NULL CHECK (transaction_type IN ('Credit', 'Debit')),
    status VARCHAR(20) DEFAULT 'completed',
    description TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create indexes on transactions for better query performance
CREATE INDEX idx_transactions_account_id ON oltp.transactions(account_id);
CREATE INDEX idx_transactions_merchant_id ON oltp.transactions(merchant_id);
CREATE INDEX idx_transactions_date ON oltp.transactions(transaction_date);
CREATE INDEX idx_transactions_type ON oltp.transactions(transaction_type);

-- Create trigger function to update updated_at timestamp
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Create triggers for updating updated_at on each table
CREATE TRIGGER update_customers_updated_at
    BEFORE UPDATE ON oltp.customers
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_merchants_updated_at
    BEFORE UPDATE ON oltp.merchants
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_accounts_updated_at
    BEFORE UPDATE ON oltp.accounts
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_transactions_updated_at
    BEFORE UPDATE ON oltp.transactions
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

-- Create a function to update account balance after transaction
CREATE OR REPLACE FUNCTION update_account_balance()
RETURNS TRIGGER AS $$
BEGIN
    IF NEW.status = 'completed' THEN
        IF NEW.transaction_type = 'Credit' THEN
            UPDATE oltp.accounts 
            SET balance = balance + NEW.amount 
            WHERE account_id = NEW.account_id;
        ELSIF NEW.transaction_type = 'Debit' THEN
            UPDATE oltp.accounts 
            SET balance = balance - NEW.amount 
            WHERE account_id = NEW.account_id;
        END IF;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Create trigger to automatically update account balance
CREATE TRIGGER update_balance_on_transaction
    AFTER INSERT ON oltp.transactions
    FOR EACH ROW
    EXECUTE FUNCTION update_account_balance();

-- Grant privileges
GRANT ALL PRIVILEGES ON SCHEMA oltp TO postgres;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA oltp TO postgres;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA oltp TO postgres;

-- Create publication for Debezium CDC
CREATE PUBLICATION finance_oltp_publication FOR TABLE 
    oltp.customers, 
    oltp.merchants, 
    oltp.accounts, 
    oltp.transactions;

-- Display summary
DO $$
BEGIN
    RAISE NOTICE 'OLTP schema created successfully!';
    RAISE NOTICE 'Tables: customers, merchants, accounts, transactions';
    RAISE NOTICE 'Publication: finance_oltp_publication';
END $$;

