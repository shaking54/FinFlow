"""
Kafka Consumer for Financial CDC Pipeline
Consumes CDC events from Kafka topics and processes them into OLAP staging tables
"""

import os
import sys
import json
import signal
from datetime import datetime
from confluent_kafka import Consumer, KafkaError, KafkaException
import psycopg2
import yaml

# Import processors
from processors.customer_processor import CustomerProcessor
from processors.account_processor import AccountProcessor
from processors.transaction_processor import TransactionProcessor
from processors.merchant_processor import MerchantProcessor

# Global flag for graceful shutdown
running = True

# Helper function for immediate output
def log_print(*args, **kwargs):
    """Print and immediately flush output"""
    print(*args, **kwargs)
    sys.stdout.flush()

def signal_handler(sig, frame):
    """Handle SIGINT (Ctrl+C) for graceful shutdown"""
    global running
    log_print("\n\n🛑 Shutting down consumer gracefully...")
    running = False

signal.signal(signal.SIGINT, signal_handler)


class FinancialCDCConsumer:
    """Kafka consumer for processing CDC events"""
    
    def __init__(self, config_path='../config/database_config.yaml'):
        """Initialize the CDC consumer"""
        self.load_config(config_path)
        self.consumer = None
        self.db_conn = None
        self.processors = {}
        self.stats = {
            'customers': 0,
            'accounts': 0,
            'transactions': 0,
            'merchants': 0,
            'errors': 0,
            'total': 0
        }
    
    def load_config(self, config_path):
        """Load configuration from YAML file"""
        if os.path.exists(config_path):
            with open(config_path, 'r') as f:
                config = yaml.safe_load(f)
                self.db_config = config['olap']
                self.kafka_config = config['kafka']
        else:
            # Fallback to environment variables or defaults
            self.db_config = {
                'host': os.getenv('POSTGRES_HOST', 'localhost'),
                'port': int(os.getenv('POSTGRES_PORT', 5432)),
                'database': os.getenv('POSTGRES_DB', 'finance'),
                'user': os.getenv('POSTGRES_USER', 'postgres'),
                'password': os.getenv('POSTGRES_PASSWORD', 'postgres')
            }
            self.kafka_config = {
                'bootstrap_servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'),
                'consumer_group': os.getenv('KAFKA_GROUP_ID', 'financial-cdc-consumer'),
                'auto_offset_reset': os.getenv('KAFKA_AUTO_OFFSET_RESET', 'earliest')
            }
    
    def connect_database(self):
        """Connect to PostgreSQL OLAP database"""
        try:
            # Filter out 'schema' as it's not a valid psycopg2 connection parameter
            conn_params = {k: v for k, v in self.db_config.items() if k != 'schema'}
            self.db_conn = psycopg2.connect(**conn_params)
            # Set autocommit to False - we want explicit transaction control
            self.db_conn.autocommit = False
            log_print(f"✓ Connected to OLAP database: {self.db_config['database']}")
            log_print(f"  Database connection autocommit: {self.db_conn.autocommit}")
        except Exception as e:
            log_print(f"✗ Failed to connect to database: {e}")
            import traceback
            traceback.print_exc()
            sys.exit(1)
    
    def initialize_processors(self):
        """Initialize event processors"""
        self.processors = {
            'customers': CustomerProcessor(self.db_conn),
            'accounts': AccountProcessor(self.db_conn),
            'transactions': TransactionProcessor(self.db_conn),
            'merchants': MerchantProcessor(self.db_conn)
        }
        log_print("✓ Initialized event processors")
    
    def create_consumer(self):
        """Create and configure Kafka consumer"""
        try:
            conf = {
                'bootstrap.servers': self.kafka_config['bootstrap_servers'],
                'group.id': self.kafka_config['consumer_group'],
                'auto.offset.reset': self.kafka_config['auto_offset_reset'],
                'enable.auto.commit': False,  # Manual commit for reliability
                'session.timeout.ms': 30000,
                'max.poll.interval.ms': 300000
            }
            
            self.consumer = Consumer(conf)
            
            # Subscribe to all CDC topics
            topics = [
                'finance_oltp.oltp.customers',
                'finance_oltp.oltp.accounts',
                'finance_oltp.oltp.transactions',
                'finance_oltp.oltp.merchants'
            ]
            
            self.consumer.subscribe(topics)
            log_print(f"✓ Subscribed to topics: {', '.join(topics)}")
            
        except Exception as e:
            log_print(f"✗ Failed to create Kafka consumer: {e}")
            sys.exit(1)
    
    def extract_table_name(self, topic):
        """Extract table name from topic name"""
        # Topic format: finance_oltp.oltp.{table_name}
        parts = topic.split('.')
        if len(parts) >= 3:
            return parts[-1]
        return None
    
    def process_message(self, msg):
        """
        Process a single Kafka message
        
        Args:
            msg: Kafka message
        
        Returns:
            bool: True if processing was successful
        """
        try:
            # Get topic and extract table name
            topic = msg.topic()
            table_name = self.extract_table_name(topic)
            
            if not table_name:
                log_print(f"⚠️  Could not extract table name from topic: {topic}")
                return False
            
            # Parse message value
            value = msg.value()
            if value is None:
                log_print(f"⚠️  Empty message in topic: {topic}")
                return True  # Not an error, just skip
            
            # Parse JSON
            try:
                message = json.loads(value.decode('utf-8'))
                
                # Handle schema-enabled format (has 'payload' wrapper)
                if 'payload' in message:
                    event = message['payload']
                else:
                    event = message
                    
            except json.JSONDecodeError as e:
                log_print(f"✗ Failed to parse JSON from topic {topic}: {e}")
                return False
            
            # Get appropriate processor
            processor = self.processors.get(table_name)
            if not processor:
                log_print(f"⚠️  No processor found for table: {table_name}")
                return False
            
            # Process the event
            success = processor.process_event(event)
            
            if success:
                self.stats[table_name] += 1
                self.stats['total'] += 1
                
                # Print progress every 10 messages
                if self.stats['total'] % 10 == 0:
                    log_print(f"📊 Processed {self.stats['total']} events | "
                          f"C:{self.stats['customers']} A:{self.stats['accounts']} "
                          f"T:{self.stats['transactions']} M:{self.stats['merchants']}")
            else:
                self.stats['errors'] += 1
            
            return success
            
        except Exception as e:
            log_print(f"✗ Error processing message: {e}")
            self.stats['errors'] += 1
            return False
    
    def run(self):
        """Run the consumer loop"""
        log_print("\n" + "=" * 60)
        log_print("  Financial CDC Pipeline - Kafka Consumer")
        log_print("=" * 60)
        log_print(f"\n⚙️  Configuration:")
        log_print(f"   Kafka: {self.kafka_config['bootstrap_servers']}")
        log_print(f"   Consumer Group: {self.kafka_config['consumer_group']}")
        log_print(f"   Database: {self.db_config['host']}:{self.db_config['port']}/{self.db_config['database']}")
        log_print(f"\n▶️  Starting consumer... (Press Ctrl+C to stop)\n")
        
        # Connect to database and initialize
        self.connect_database()
        self.initialize_processors()
        self.create_consumer()
        
        start_time = datetime.now()
        last_commit_time = datetime.now()
        commit_interval = 5  # Commit every 5 seconds
        last_status_time = datetime.now()
        status_interval = 10  # Print status every 10 seconds
        
        log_print("✓ Consumer is running and waiting for messages...")
        log_print("  (If no messages appear, check: make check-kafka-messages)\n")
        
        try:
            while running:
                # Poll for messages
                msg = self.consumer.poll(timeout=1.0)
                
                if msg is None:
                    # No message, print status periodically
                    current_time = datetime.now()
                    if (current_time - last_status_time).total_seconds() >= status_interval:
                        log_print(f"⏳ Waiting for messages... (processed {self.stats['total']} events so far)")
                        last_status_time = current_time
                    continue
                
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        # End of partition, not an error
                        continue
                    else:
                        raise KafkaException(msg.error())
                
                # Process the message
                try:
                    success = self.process_message(msg)
                    if not success:
                        log_print(f"⚠️  Warning: Failed to process message from topic {msg.topic()}")
                except Exception as e:
                    log_print(f"✗ Exception processing message: {e}")
                    import traceback
                    traceback.print_exc()
                    success = False
                
                # Commit offsets periodically
                current_time = datetime.now()
                if (current_time - last_commit_time).total_seconds() >= commit_interval:
                    try:
                        self.consumer.commit(asynchronous=False)
                        last_commit_time = current_time
                    except Exception as e:
                        log_print(f"✗ Error committing Kafka offsets: {e}")
                
        except KeyboardInterrupt:
            log_print("\n\n🛑 Interrupted by user")
        except Exception as e:
            log_print(f"\n✗ Error in consumer loop: {e}")
        finally:
            # Final commit
            log_print("\n📝 Committing final offsets...")
            self.consumer.commit()
            
            # Close consumer
            log_print("🔌 Closing Kafka consumer...")
            self.consumer.close()
            
            # Close processors
            for processor in self.processors.values():
                processor.close()
            
            # Close database connection
            if self.db_conn:
                self.db_conn.close()
                log_print("✓ Database connection closed")
            
            # Print final statistics
            runtime = (datetime.now() - start_time).total_seconds()
            
            log_print("\n" + "=" * 60)
            log_print("  Final Statistics")
            log_print("=" * 60)
            log_print(f"  Runtime: {runtime:.1f} seconds ({runtime/60:.1f} minutes)")
            log_print(f"  Total Events Processed: {self.stats['total']}")
            log_print(f"    - Customers: {self.stats['customers']}")
            log_print(f"    - Accounts: {self.stats['accounts']}")
            log_print(f"    - Transactions: {self.stats['transactions']}")
            log_print(f"    - Merchants: {self.stats['merchants']}")
            log_print(f"  Errors: {self.stats['errors']}")
            if runtime > 0:
                log_print(f"  Average Rate: {(self.stats['total'] / runtime * 60):.1f} events/minute")
            log_print("=" * 60)


if __name__ == "__main__":
    import argparse
    
    try:
        parser = argparse.ArgumentParser(description='Consume CDC events from Kafka')
        parser.add_argument('--config', type=str, default='../config/database_config.yaml',
                            help='Path to config file')
        
        args = parser.parse_args()
        
        log_print("🚀 Starting Kafka Consumer...")
        log_print(f"📁 Config file: {args.config}")
        
        # Create and run consumer
        consumer = FinancialCDCConsumer(config_path=args.config)
        consumer.run()
        
    except KeyboardInterrupt:
        log_print("\n\n🛑 Consumer stopped by user")
        sys.exit(0)
    except Exception as e:
        log_print(f"\n✗ Fatal error: {e}")
        import traceback
        traceback.print_exc()
        sys.exit(1)

