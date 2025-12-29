# Quick Fix: Start Fresh with Clean Data

The pipeline has been set up correctly, but there's old data in Kafka with encoding issues.

## Steps to Fix:

### 1. Stop Everything
```bash
# Stop consumer and generator
pkill -f kafka_consumer.py
pkill -f continuous_generator.py
```

### 2. Clean All Data
```bash
cd /Users/edward/Shaking/DataEngineer/Financial-CDC-Pipeline

# Stop services
make stop

# Clean volumes
docker volume prune -f

# Restart
make start

# Wait for services to be ready (~30 seconds)
sleep 30
```

### 3. Initialize Fresh
```bash
# Initialize database
make init-db

# Register Debezium (already fixed to not unwrap)
make register-cdc

# Generate fresh data
make generate-data
```

### 4. Delete Consumer Group & Start Consumer
```bash
# Delete old consumer group
docker exec finance-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --group financial-cdc-consumer \
  --delete 2>/dev/null || true

# Start consumer
make start-consumer
```

### 5. Verify Data Flow
```bash
# In another terminal
make check-data-flow
```

You should see data flowing through:
- OLTP → Kafka → OLAP Staging

### 6. Run dbt Transformations
```bash
make dbt-run
```

## Alternative: Run Without Restarting

If you don't want to restart Docker:

1. **Stop consumer**: `pkill -f kafka_consumer.py`
2. **Generate one new record**:
```bash
docker exec finance-postgres psql -U postgres -d finance -c "
INSERT INTO oltp.customers (customer_id, name, email, phone, country, dob) 
VALUES ('test_' || NOW()::text, 'Test User', 'test@test.com', '555-1234', 'USA', '1990-01-01');
"
```
3. **Start consumer**: `make start-consumer`
4. **Check if test record appears**: `make check-olap-staging`

If this works, the pipeline is functional!

