"""
Fake Data Generator for Financial CDC Pipeline
Generates initial dataset of customers, merchants, accounts, and transactions
"""

import os
import sys
import random
import uuid
from datetime import datetime, timedelta
from faker import Faker
import psycopg2
from psycopg2.extras import execute_batch
import yaml

# Initialize Faker
fake = Faker()

class FinancialDataGenerator:
    def __init__(self, config_path='../config/database_config.yaml'):
        """Initialize the data generator with database configuration"""
        self.load_config(config_path)
        self.conn = None
        self.cursor = None
        
    def load_config(self, config_path):
        """Load database configuration from YAML file"""
        if os.path.exists(config_path):
            with open(config_path, 'r') as f:
                config = yaml.safe_load(f)
                self.db_config = config['oltp']
        else:
            # Fallback to environment variables or defaults
            self.db_config = {
                'host': os.getenv('POSTGRES_HOST', 'localhost'),
                'port': int(os.getenv('POSTGRES_PORT', 5432)),
                'database': os.getenv('POSTGRES_DB', 'finance'),
                'user': os.getenv('POSTGRES_USER', 'postgres'),
                'password': os.getenv('POSTGRES_PASSWORD', 'postgres')
            }
    
    def connect(self):
        """Connect to PostgreSQL database"""
        try:
            # Filter out 'schema' as it's not a valid psycopg2 connection parameter
            conn_params = {k: v for k, v in self.db_config.items() if k != 'schema'}
            self.conn = psycopg2.connect(**conn_params)
            self.cursor = self.conn.cursor()
            print(f"✓ Connected to database: {self.db_config['database']}")
        except Exception as e:
            print(f"✗ Failed to connect to database: {e}")
            sys.exit(1)
    
    def disconnect(self):
        """Close database connection"""
        if self.cursor:
            self.cursor.close()
        if self.conn:
            self.conn.close()
            print("✓ Database connection closed")
    
    def generate_customers(self, count=1000):
        """Generate fake customer data"""
        print(f"\n📊 Generating {count} customers...")
        customers = []
        
        for _ in range(count):
            customer = (
                str(uuid.uuid4())[:8],  # customer_id
                fake.name(),  # name
                fake.unique.email(),  # email
                fake.phone_number()[:50],  # phone
                fake.date_of_birth(minimum_age=18, maximum_age=80),  # dob
                fake.country(),  # country
            )
            customers.append(customer)
        
        # Insert customers
        query = """
            INSERT INTO oltp.customers (customer_id, name, email, phone, dob, country)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (email) DO NOTHING
        """
        
        execute_batch(self.cursor, query, customers)
        self.conn.commit()
        
        # Get actual customer_ids that were inserted (some may have been skipped due to conflicts)
        inserted_emails = [c[2] for c in customers]  # Get emails from the batch
        placeholders = ','.join(['%s'] * len(inserted_emails))
        self.cursor.execute(
            f"SELECT customer_id FROM oltp.customers WHERE email IN ({placeholders})",
            inserted_emails
        )
        customer_ids = [row[0] for row in self.cursor.fetchall()]
        
        print(f"✓ Inserted {len(customer_ids)} customers")
        
        return customer_ids
    
    def generate_merchants(self, count=5000):
        """Generate fake merchant data"""
        print(f"\n📊 Generating {count} merchants...")
        merchants = []
        
        categories = [
            'Grocery', 'Restaurant', 'Gas Station', 'Retail', 'Entertainment',
            'Healthcare', 'Travel', 'Online Shopping', 'Utilities', 'Education',
            'Automotive', 'Electronics', 'Fashion', 'Home & Garden', 'Sports'
        ]
        
        for _ in range(count):
            merchant = (
                str(uuid.uuid4())[:8],  # merchant_id
                fake.company(),  # name
                random.choice(categories),  # category
                f"{fake.city()}, {fake.country()}",  # location
            )
            merchants.append(merchant)
        
        # Insert merchants
        query = """
            INSERT INTO oltp.merchants (merchant_id, name, category, location)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (merchant_id) DO NOTHING
        """
        
        execute_batch(self.cursor, query, merchants)
        self.conn.commit()
        
        # Get actual merchant_ids that were inserted (some may have been skipped due to conflicts)
        inserted_merchant_ids = [m[0] for m in merchants]
        placeholders = ','.join(['%s'] * len(inserted_merchant_ids))
        self.cursor.execute(
            f"SELECT merchant_id FROM oltp.merchants WHERE merchant_id IN ({placeholders})",
            inserted_merchant_ids
        )
        merchant_ids = [row[0] for row in self.cursor.fetchall()]
        
        print(f"✓ Inserted {len(merchant_ids)} merchants")
        
        return merchant_ids
    
    def generate_accounts(self, customer_ids, count=2000):
        """Generate fake account data"""
        print(f"\n📊 Generating {count} accounts...")
        
        # Ensure we have valid customer_ids
        if not customer_ids:
            print("⚠ Warning: No customer IDs available. Skipping account generation.")
            return []
        
        # Verify customer_ids exist in database (safety check)
        placeholders = ','.join(['%s'] * len(customer_ids))
        self.cursor.execute(
            f"SELECT customer_id FROM oltp.customers WHERE customer_id IN ({placeholders})",
            customer_ids
        )
        valid_customer_ids = [row[0] for row in self.cursor.fetchall()]
        
        if len(valid_customer_ids) < len(customer_ids):
            print(f"⚠ Warning: {len(customer_ids) - len(valid_customer_ids)} customer IDs not found in database")
        
        if not valid_customer_ids:
            print("⚠ Error: No valid customer IDs found. Cannot generate accounts.")
            return []
        
        accounts = []
        account_types = ['Checking', 'Savings', 'Credit Card', 'Investment']
        
        for _ in range(count):
            account = (
                str(uuid.uuid4())[:8],  # account_id
                random.choice(valid_customer_ids),  # customer_id (use validated IDs)
                random.choice(account_types),  # account_type
                round(random.uniform(100, 50000), 2),  # balance
                random.choice(['active', 'active', 'active', 'inactive']),  # status (75% active)
            )
            accounts.append(account)
        
        # Insert accounts
        query = """
            INSERT INTO oltp.accounts (account_id, customer_id, account_type, balance, status)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (account_id) DO NOTHING
        """
        
        execute_batch(self.cursor, query, accounts)
        self.conn.commit()
        
        # Get actual account_ids that were inserted (some may have been skipped due to conflicts)
        inserted_account_ids = [a[0] for a in accounts]
        placeholders = ','.join(['%s'] * len(inserted_account_ids))
        self.cursor.execute(
            f"SELECT account_id FROM oltp.accounts WHERE account_id IN ({placeholders})",
            inserted_account_ids
        )
        account_ids = [row[0] for row in self.cursor.fetchall()]
        
        print(f"✓ Inserted {len(account_ids)} accounts")
        
        return account_ids
    
    def generate_transactions(self, account_ids, merchant_ids, count=10000):
        """Generate fake transaction data"""
        print(f"\n📊 Generating {count} transactions...")
        
        # Validate account_ids
        if not account_ids:
            print("⚠ Warning: No account IDs available. Skipping transaction generation.")
            return
        
        placeholders = ','.join(['%s'] * len(account_ids))
        self.cursor.execute(
            f"SELECT account_id FROM oltp.accounts WHERE account_id IN ({placeholders})",
            account_ids
        )
        valid_account_ids = [row[0] for row in self.cursor.fetchall()]
        
        if not valid_account_ids:
            print("⚠ Error: No valid account IDs found. Cannot generate transactions.")
            return
        
        # Validate merchant_ids
        if not merchant_ids:
            print("⚠ Warning: No merchant IDs available. Skipping transaction generation.")
            return
        
        placeholders = ','.join(['%s'] * len(merchant_ids))
        self.cursor.execute(
            f"SELECT merchant_id FROM oltp.merchants WHERE merchant_id IN ({placeholders})",
            merchant_ids
        )
        valid_merchant_ids = [row[0] for row in self.cursor.fetchall()]
        
        if not valid_merchant_ids:
            print("⚠ Error: No valid merchant IDs found. Cannot generate transactions.")
            return
        
        transactions = []
        
        # Generate transactions over the past 90 days
        start_date = datetime.now() - timedelta(days=90)
        
        for _ in range(count):
            transaction_date = fake.date_time_between(start_date=start_date, end_date='now')
            transaction_type = random.choice(['Credit', 'Debit', 'Debit'])  # 67% debit
            
            transaction = (
                str(uuid.uuid4())[:8],  # transaction_id
                random.choice(valid_account_ids),  # account_id (use validated IDs)
                random.choice(valid_merchant_ids),  # merchant_id (use validated IDs)
                transaction_date,  # transaction_date
                round(random.uniform(5, 1000), 2),  # amount
                transaction_type,  # transaction_type
                'completed',  # status
                fake.sentence(nb_words=6) if random.random() > 0.7 else None,  # description
            )
            transactions.append(transaction)
        
        # Insert transactions in batches
        query = """
            INSERT INTO oltp.transactions 
            (transaction_id, account_id, merchant_id, transaction_date, amount, 
             transaction_type, status, description)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (transaction_id) DO NOTHING
        """
        
        # Insert in smaller batches for better performance
        batch_size = 1000
        for i in range(0, len(transactions), batch_size):
            batch = transactions[i:i+batch_size]
            execute_batch(self.cursor, query, batch)
            self.conn.commit()
            print(f"  ✓ Inserted batch {i//batch_size + 1}/{(len(transactions)-1)//batch_size + 1}")
        
        print(f"✓ Inserted {len(transactions)} transactions")
    
    def get_statistics(self):
        """Print database statistics"""
        print("\n📈 Database Statistics:")
        print("=" * 50)
        
        tables = ['customers', 'merchants', 'accounts', 'transactions']
        for table in tables:
            self.cursor.execute(f"SELECT COUNT(*) FROM oltp.{table}")
            count = self.cursor.fetchone()[0]
            print(f"  {table.capitalize()}: {count:,} records")
    
    def generate_all(self, customers=1000, merchants=5000, accounts=2000, transactions=10000):
        """Generate all fake data"""
        print("\n" + "=" * 50)
        print("  Financial CDC Pipeline - Data Generator")
        print("=" * 50)
        
        self.connect()
        
        try:
            # Generate data in correct order (respecting foreign keys)
            customer_ids = self.generate_customers(customers)
            merchant_ids = self.generate_merchants(merchants)
            account_ids = self.generate_accounts(customer_ids, accounts)
            self.generate_transactions(account_ids, merchant_ids, transactions)
            
            # Show statistics
            self.get_statistics()
            
            print("\n✓ Data generation completed successfully!")
            
        except Exception as e:
            print(f"\n✗ Error during data generation: {e}")
            self.conn.rollback()
            raise
        
        finally:
            self.disconnect()


if __name__ == "__main__":
    # Parse command line arguments
    import argparse
    
    parser = argparse.ArgumentParser(description='Generate fake financial data')
    parser.add_argument('--customers', type=int, default=1000, help='Number of customers')
    parser.add_argument('--merchants', type=int, default=5000, help='Number of merchants')
    parser.add_argument('--accounts', type=int, default=2000, help='Number of accounts')
    parser.add_argument('--transactions', type=int, default=10000, help='Number of transactions')
    parser.add_argument('--config', type=str, default='../config/database_config.yaml', 
                        help='Path to config file')
    
    args = parser.parse_args()
    
    # Create generator and run
    generator = FinancialDataGenerator(config_path=args.config)
    generator.generate_all(
        customers=args.customers,
        merchants=args.merchants,
        accounts=args.accounts,
        transactions=args.transactions
    )

