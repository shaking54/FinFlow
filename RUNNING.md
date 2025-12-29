# Running the Financial CDC Pipeline

## Quick Start

### 1. Start the Infrastructure

```bash
make start
```

Wait for all services to be healthy (~30 seconds).

### 2. Initialize the Database

```bash
make init-db
make register-cdc
```

### 3. Generate Initial Data

```bash
make generate-data
```

This will create:
- 1,000 customers
- 5,000 merchants
- 2,000 accounts
- 10,000 transactions

### 4. Start the Consumer (Process CDC Events)

**Option A: Using Make (recommended)**
```bash
make start-consumer
```

**Option B: Run directly**
```bash
cd consumers
./run_consumer.sh
```

**Option C: Manual activation**
```bash
cd consumers
conda activate data-engineer
python -u kafka_consumer.py --config ../config/database_config.yaml
```

The consumer will:
- ✓ Connect to Kafka and PostgreSQL
- ✓ Subscribe to CDC topics
- ✓ Process events and insert into OLAP staging tables
- ✓ Show progress every 100 events
- ✓ Display statistics every 60 seconds

**Output example:**
```
🚀 Starting Kafka Consumer...
📁 Config file: ../config/database_config.yaml

============================================================
  Financial CDC Pipeline - Kafka Consumer
============================================================

⚙️  Configuration:
   Kafka: localhost:9092
   Consumer Group: financial-cdc-consumer
   Database: localhost:5432/finance

▶️  Starting consumer... (Press Ctrl+C to stop)

✓ Connected to Kafka and database
✓ Subscribed to topics: finance_oltp.oltp.customers, finance_oltp.oltp.accounts, ...
✓ Consumer is running and waiting for messages...

Processing customer event: CREATE - customer_id: abc123
Processing account event: CREATE - account_id: def456
...
✓ Processed 100 events (10 events/sec)
...
```

### 5. Start Continuous Data Generation (Optional)

In a **separate terminal**:

```bash
make start-generator
```

Or directly:
```bash
cd generators
./run_generator.sh
```

This generates new transactions continuously.

### 6. Run dbt Transformations

```bash
make dbt-run
```

This will:
- Deduplicate staging data
- Build dimension tables (SCD Type 2)
- Build fact tables
- Create aggregated marts

### 7. Access Services

- **Superset (BI)**: http://localhost:8088 (admin/admin)
- **Airflow**: http://localhost:8080 (airflow/airflow)
- **Kafka UI**: http://localhost:8000

## Troubleshooting

### Consumer Shows No Output

**Problem**: Running `make start-consumer` shows no output.

**Cause**: `conda run` buffers output.

**Solution**: Use the wrapper script:
```bash
cd consumers
./run_consumer.sh
```

### No Messages in Kafka

**Problem**: Consumer says "Waiting for messages..."

**Check**:
```bash
make check-kafka-messages
```

If all topics show 0 or low numbers:
1. Ensure Debezium is registered: `make register-cdc`
2. Generate data AFTER registering CDC: `make generate-data`

### Consumer Already Read All Messages

**Problem**: Consumer starts but processes nothing.

**Check consumer group offsets**:
```bash
docker exec finance-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --group financial-cdc-consumer \
  --describe
```

**Reset offsets** (read from beginning):
```bash
make stop  # Stop all services first
make start
# Wait for services to be ready
make init-db
make register-cdc

# Reset consumer group
docker exec finance-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --group financial-cdc-consumer \
  --reset-offsets --to-earliest \
  --topic 'finance_oltp.oltp.*' \
  --execute

# Start fresh
make start-consumer
```

### Database Connection Issues

**Problem**: "Failed to connect to database"

**Check PostgreSQL**:
```bash
docker exec finance-postgres psql -U postgres -d finance -c "SELECT version();"
```

**Check network**:
```bash
docker ps | grep finance
```

All containers should be "Up" and "healthy".

### Permission Denied on Scripts

**Problem**: `./run_consumer.sh: Permission denied`

**Fix**:
```bash
chmod +x consumers/run_consumer.sh
chmod +x generators/run_generator.sh
```

## Data Flow

```
OLTP Database (PostgreSQL)
    ↓ (Debezium CDC)
Kafka Topics
    ↓ (kafka_consumer.py)
OLAP Staging Tables (PostgreSQL)
    ↓ (dbt transformations)
OLAP Dimension & Fact Tables
    ↓ (Superset)
Dashboards & Analytics
```

## Monitoring

### Check Data in Each Stage

**1. OLTP (Source)**
```bash
make check-oltp-data
```

**2. Kafka (CDC Stream)**
```bash
make check-kafka-messages
```

**3. OLAP Staging (Consumer Output)**
```bash
make check-olap-staging
```

**4. OLAP Final (dbt Output)**
```bash
docker exec finance-postgres psql -U postgres -d finance -c "
SELECT 'dim_customers' as table_name, COUNT(*) FROM olap.dim_customers
UNION ALL SELECT 'dim_accounts', COUNT(*) FROM olap.dim_accounts
UNION ALL SELECT 'fact_transactions', COUNT(*) FROM olap.fact_transactions;
"
```

## Useful Commands

### View Consumer Logs in Real-Time
```bash
# If running in background, check the terminal file
tail -f ~/.cursor/projects/.../terminals/*.txt
```

### Consume Kafka Topic Directly
```bash
make consume-topic TOPIC=finance_oltp.oltp.transactions
```

### Check dbt Models
```bash
make dbt-test
make dbt-docs
```

### Clean Everything and Start Fresh
```bash
make clean
make start
make init-db
make register-cdc
make generate-data
make start-consumer  # In one terminal
make start-generator # In another terminal (optional)
```

## Notes

- **Always start the consumer before or shortly after generating data** to process CDC events.
- The consumer can be stopped (Ctrl+C) and restarted - it will continue from where it left off.
- The generator can run continuously in the background to simulate real-time data.
- Run `dbt-run` periodically to refresh the analytical tables.

