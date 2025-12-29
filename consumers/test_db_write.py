#!/usr/bin/env python3
"""
Test script to verify database connectivity and write permissions
"""

import sys
import psycopg2
from datetime import datetime
import yaml

print("=" * 60, flush=True)
print("DATABASE WRITE TEST", flush=True)
print("=" * 60, flush=True)

# Load config
with open('../config/database_config.yaml', 'r') as f:
    config = yaml.safe_load(f)
    db_config = config['olap']

print(f"\n1. Connecting to {db_config['host']}:{db_config['port']}/{db_config['database']}...", flush=True)

# Connect
conn_params = {k: v for k, v in db_config.items() if k != 'schema'}
conn = psycopg2.connect(**conn_params)
conn.autocommit = False
cursor = conn.cursor()

print("   ✓ Connected successfully", flush=True)

# Test write to stg_customers
test_data = {
    'customer_id': 'TEST_' + datetime.now().strftime('%Y%m%d%H%M%S'),
    'first_name': 'Test',
    'last_name': 'Consumer',
    'email': f'test_{datetime.now().timestamp()}@example.com',
    'phone': '555-0000',
    'date_of_birth': '1990-01-01',
    'address': '123 Test St',
    'city': 'TestCity',
    'state': 'TS',
    'zip_code': '12345',
    'registration_date': datetime.now(),
    'cdc_operation': 'INSERT',
    'loaded_at': datetime.now()
}

print("\n2. Testing write to olap.stg_customers...", flush=True)

try:
    columns = ', '.join(test_data.keys())
    placeholders = ', '.join(['%s'] * len(test_data))
    values = list(test_data.values())
    
    query = f"""
        INSERT INTO olap.stg_customers ({columns})
        VALUES ({placeholders})
        ON CONFLICT (customer_id)
        DO UPDATE SET loaded_at = EXCLUDED.loaded_at
    """
    
    cursor.execute(query, values)
    conn.commit()
    print(f"   ✓ Successfully inserted test record: {test_data['customer_id']}", flush=True)
    
except Exception as e:
    print(f"   ✗ Failed to insert: {e}", flush=True)
    import traceback
    traceback.print_exc()
    conn.rollback()
    sys.exit(1)

# Verify the record
print("\n3. Verifying record was written...", flush=True)
cursor.execute("SELECT COUNT(*) FROM olap.stg_customers WHERE customer_id = %s", (test_data['customer_id'],))
count = cursor.fetchone()[0]

if count == 1:
    print(f"   ✓ Record verified in database", flush=True)
else:
    print(f"   ✗ Record not found!", flush=True)
    sys.exit(1)

# Check total records
cursor.execute("SELECT COUNT(*) FROM olap.stg_customers")
total = cursor.fetchone()[0]
print(f"\n4. Total records in olap.stg_customers: {total}", flush=True)

# Clean up test record
print(f"\n5. Cleaning up test record...", flush=True)
cursor.execute("DELETE FROM olap.stg_customers WHERE customer_id = %s", (test_data['customer_id'],))
conn.commit()
print("   ✓ Test record deleted", flush=True)

cursor.close()
conn.close()

print("\n" + "=" * 60, flush=True)
print("✓ DATABASE WRITE TEST PASSED!", flush=True)
print("=" * 60, flush=True)
print("\nThe consumer should be able to write to staging tables.", flush=True)
print("If the consumer is not writing, check:", flush=True)
print("  1. Is the consumer actually running?", flush=True)
print("  2. Are there messages in Kafka? (make check-kafka-messages)", flush=True)
print("  3. Check consumer logs for errors", flush=True)
print("=" * 60, flush=True)

