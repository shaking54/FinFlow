"""
Continuous Data Generator for Financial CDC Pipeline
Continuously generates INSERT and UPDATE operations to simulate real-time OLTP activity
"""

import os
import sys
import time
import random
import uuid
from datetime import datetime
from faker import Faker
import psycopg2
import yaml
import signal

# Initialize Faker
fake = Faker()

# Helper function for immediate output
def log_print(*args, **kwargs):
    """Print and immediately flush output"""
    print(*args, **kwargs)
    sys.stdout.flush()

# Global flag for graceful shutdown
running = True

def signal_handler(sig, frame):
    """Handle SIGINT (Ctrl+C) for graceful shutdown"""
    global running
    log_print("\n\n🛑 Shutting down gracefully...")
    running = False

signal.signal(signal.SIGINT, signal_handler)


class ContinuousDataGenerator:
    def __init__(self, config_path='../config/database_config.yaml'):
        """Initialize the continuous data generator"""
        self.load_config(config_path)
        self.conn = None
        self.cursor = None
        self.customer_ids = []
        self.merchant_ids = []
        self.account_ids = []
        self.transaction_count = 0
        self.update_count = 0
        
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
            self.conn.autocommit = True
            self.cursor = self.conn.cursor()
            log_print(f"✓ Connected to database: {self.db_config['database']}")
        except Exception as e:
            log_print(f"✗ Failed to connect to database: {e}")
            sys.exit(1)
    
    def disconnect(self):
        """Close database connection"""
        if self.cursor:
            self.cursor.close()
        if self.conn:
            self.conn.close()
            log_print("✓ Database connection closed")
    
    def load_existing_ids(self):
        """Load existing IDs from database"""
        log_print("\n📥 Loading existing data...")
        
        # Load customer IDs
        self.cursor.execute("SELECT customer_id FROM oltp.customers LIMIT 1000")
        self.customer_ids = [row[0] for row in self.cursor.fetchall()]
        log_print(f"  ✓ Loaded {len(self.customer_ids)} customer IDs")
        
        # Load merchant IDs
        self.cursor.execute("SELECT merchant_id FROM oltp.merchants LIMIT 1000")
        self.merchant_ids = [row[0] for row in self.cursor.fetchall()]
        log_print(f"  ✓ Loaded {len(self.merchant_ids)} merchant IDs")
        
        # Load account IDs (only active accounts)
        self.cursor.execute("SELECT account_id FROM oltp.accounts WHERE status = 'active' LIMIT 500")
        self.account_ids = [row[0] for row in self.cursor.fetchall()]
        log_print(f"  ✓ Loaded {len(self.account_ids)} active account IDs")
        
        if not self.customer_ids or not self.merchant_ids or not self.account_ids:
            log_print("\n⚠️  Warning: Not enough data in database!")
            log_print("   Please run fake_data_generator.py first to populate initial data.")
            sys.exit(1)
    
    def insert_transaction(self):
        """Insert a new transaction"""
        try:
            transaction = {
                'transaction_id': str(uuid.uuid4())[:8],
                'account_id': random.choice(self.account_ids),
                'merchant_id': random.choice(self.merchant_ids),
                'transaction_date': datetime.now(),
                'amount': round(random.uniform(5, 1000), 2),
                'transaction_type': random.choice(['Credit', 'Debit', 'Debit']),
                'status': 'completed',
                'description': fake.sentence(nb_words=6) if random.random() > 0.7 else None
            }
            
            query = """
                INSERT INTO oltp.transactions 
                (transaction_id, account_id, merchant_id, transaction_date, 
                 amount, transaction_type, status, description)
                VALUES (%(transaction_id)s, %(account_id)s, %(merchant_id)s, 
                        %(transaction_date)s, %(amount)s, %(transaction_type)s, 
                        %(status)s, %(description)s)
            """
            
            self.cursor.execute(query, transaction)
            self.transaction_count += 1
            
            log_print(f"💳 Transaction #{self.transaction_count}: {transaction['transaction_type']} "
                  f"${transaction['amount']:.2f} at {transaction['merchant_id'][:6]}...")
            
        except Exception as e:
            log_print(f"✗ Error inserting transaction: {e}")
    
    def update_customer(self):
        """Update a random customer's information"""
        try:
            customer_id = random.choice(self.customer_ids)
            
            # Randomly update email or country
            if random.random() > 0.5:
                new_email = fake.email()
                query = "UPDATE oltp.customers SET email = %s WHERE customer_id = %s"
                self.cursor.execute(query, (new_email, customer_id))
                log_print(f"👤 Updated customer {customer_id[:6]}... email to {new_email}")
            else:
                new_country = fake.country()
                query = "UPDATE oltp.customers SET country = %s WHERE customer_id = %s"
                self.cursor.execute(query, (new_country, customer_id))
                log_print(f"👤 Updated customer {customer_id[:6]}... country to {new_country}")
            
            self.update_count += 1
            
        except Exception as e:
            log_print(f"✗ Error updating customer: {e}")
    
    def update_account_balance(self):
        """Update a random account balance"""
        try:
            account_id = random.choice(self.account_ids)
            
            # Get current balance
            self.cursor.execute("SELECT balance FROM oltp.accounts WHERE account_id = %s", (account_id,))
            result = self.cursor.fetchone()
            if result:
                current_balance = float(result[0])
                # Add or subtract a random amount
                change = round(random.uniform(-500, 500), 2)
                new_balance = max(0, current_balance + change)  # Don't go negative
                
                query = "UPDATE oltp.accounts SET balance = %s WHERE account_id = %s"
                self.cursor.execute(query, (new_balance, account_id))
                
                action = "increased" if change > 0 else "decreased"
                log_print(f"💰 Account {account_id[:6]}... balance {action} by ${abs(change):.2f} "
                      f"(${current_balance:.2f} → ${new_balance:.2f})")
                
                self.update_count += 1
            
        except Exception as e:
            log_print(f"✗ Error updating account balance: {e}")
    
    def insert_new_customer(self):
        """Insert a new customer (occasionally)"""
        try:
            customer_id = str(uuid.uuid4())[:8]
            
            query = """
                INSERT INTO oltp.customers (customer_id, name, email, phone, dob, country)
                VALUES (%s, %s, %s, %s, %s, %s)
            """
            
            self.cursor.execute(query, (
                customer_id,
                fake.name(),
                fake.unique.email(),
                fake.phone_number()[:50],
                fake.date_of_birth(minimum_age=18, maximum_age=80),
                fake.country()
            ))
            
            self.customer_ids.append(customer_id)
            log_print(f"🆕 New customer registered: {customer_id}")
            
        except Exception as e:
            log_print(f"✗ Error inserting new customer: {e}")
    
    def run(self, interval_min=1, interval_max=5):
        """Run continuous data generation"""
        log_print("\n" + "=" * 60)
        log_print("  Financial CDC Pipeline - Continuous Data Generator")
        log_print("=" * 60)
        log_print(f"\n⚙️  Configuration:")
        log_print(f"   Database: {self.db_config['host']}:{self.db_config['port']}/{self.db_config['database']}")
        log_print(f"   Interval: {interval_min}-{interval_max} seconds")
        log_print(f"\n▶️  Starting continuous generation... (Press Ctrl+C to stop)\n")
        
        self.connect()
        self.load_existing_ids()
        
        start_time = datetime.now()
        
        try:
            while running:
                # Randomly choose an operation
                operation = random.choices(
                    ['transaction', 'update_customer', 'update_balance', 'new_customer'],
                    weights=[70, 10, 15, 5],  # 70% transactions, 10% customer updates, 15% balance updates, 5% new customers
                    k=1
                )[0]
                
                if operation == 'transaction':
                    self.insert_transaction()
                elif operation == 'update_customer':
                    self.update_customer()
                elif operation == 'update_balance':
                    self.update_account_balance()
                elif operation == 'new_customer':
                    self.insert_new_customer()
                
                # Print statistics every 50 operations
                total_ops = self.transaction_count + self.update_count
                if total_ops % 50 == 0 and total_ops > 0:
                    runtime = (datetime.now() - start_time).total_seconds()
                    ops_per_min = (total_ops / runtime) * 60
                    log_print(f"\n📊 Statistics: {self.transaction_count} transactions, "
                          f"{self.update_count} updates | "
                          f"Rate: {ops_per_min:.1f} ops/min\n")
                
                # Random sleep interval
                sleep_time = random.uniform(interval_min, interval_max)
                time.sleep(sleep_time)
                
        except KeyboardInterrupt:
            log_print("\n\n🛑 Interrupted by user")
        except Exception as e:
            log_print(f"\n✗ Error during generation: {e}")
        finally:
            # Print final statistics
            runtime = (datetime.now() - start_time).total_seconds()
            total_ops = self.transaction_count + self.update_count
            
            log_print("\n" + "=" * 60)
            log_print("  Final Statistics")
            log_print("=" * 60)
            log_print(f"  Runtime: {runtime:.1f} seconds ({runtime/60:.1f} minutes)")
            log_print(f"  Total Transactions: {self.transaction_count}")
            log_print(f"  Total Updates: {self.update_count}")
            log_print(f"  Total Operations: {total_ops}")
            log_print(f"  Average Rate: {(total_ops / runtime * 60):.1f} operations/minute")
            log_print("=" * 60)
            
            self.disconnect()


if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description='Generate continuous financial data')
    parser.add_argument('--min-interval', type=float, default=1.0, 
                        help='Minimum interval between operations (seconds)')
    parser.add_argument('--max-interval', type=float, default=5.0, 
                        help='Maximum interval between operations (seconds)')
    parser.add_argument('--config', type=str, default='../config/database_config.yaml', 
                        help='Path to config file')
    
    args = parser.parse_args()
    
    # Create generator and run
    generator = ContinuousDataGenerator(config_path=args.config)
    generator.run(interval_min=args.min_interval, interval_max=args.max_interval)

