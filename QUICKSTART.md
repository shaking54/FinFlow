# 🚀 Quick Start Guide

This guide will get your Financial CDC Pipeline up and running in 5 minutes!

## Prerequisites Check

```bash
# Check if Docker is installed
docker --version

# Check if Docker Compose is installed
docker-compose --version

# Check if Make is installed
make --version
```

## Step-by-Step Setup

### 1. Initial Setup (30 seconds)

```bash
cd Financial-CDC-Pipeline

# Create environment file
make setup

# Start all services
make start
```

**Expected Output**: All Docker containers starting (PostgreSQL, Kafka, Zookeeper, Debezium, Airflow, Superset)

### 2. Wait for Services (30 seconds)

```bash
# Check service status
make status

# Wait until all services are healthy
# You should see "Up" status for all containers
```

### 3. Register CDC Connector (1 minute)

```bash
# Register Debezium CDC connector
make register-cdc

# Verify connector is running
make check-cdc
```

**Expected Output**: JSON response showing connector status as "RUNNING"

### 4. Generate Initial Data (1 minute)

```bash
# Generate fake financial data
make generate-data
```

**Expected Output**: 
- ✓ Inserted 1000 customers
- ✓ Inserted 5000 merchants
- ✓ Inserted 2000 accounts
- ✓ Inserted 10000 transactions

### 5. Start Real-Time Processing (2 minutes)

Open **3 terminal windows** in the project directory:

#### Terminal 1: Kafka Consumer
```bash
make start-consumer
```
**Expected**: Consumer starts and processes CDC events from Kafka

#### Terminal 2: Data Generator
```bash
make start-generator
```
**Expected**: Continuous transaction generation (1-5 seconds interval)

#### Terminal 3: dbt Transformations
```bash
make dbt-full
```
**Expected**: dbt models run successfully, creating dimensional tables

### 6. Access Dashboards (1 minute)

```bash
# Open Kafka UI (view topics and messages)
make kafka-ui
# → http://localhost:8080

# Open Airflow (view DAGs and schedules)
make airflow-webserver
# → http://localhost:8082 (admin/admin)

# Open Superset (create dashboards)
make superset-webserver
# → http://localhost:8088 (admin/admin)
```

## Verify Everything is Working

### Check Data Flow

```bash
# Check OLTP database (source)
docker exec -it finance-postgres psql -U postgres -d finance -c \
  "SELECT COUNT(*) FROM oltp.transactions;"

# Check OLAP staging (after CDC)
docker exec -it finance-postgres psql -U postgres -d finance -c \
  "SELECT COUNT(*) FROM olap.stg_transactions;"

# Check OLAP fact table (after dbt)
docker exec -it finance-postgres psql -U postgres -d finance -c \
  "SELECT COUNT(*) FROM olap.fact_transactions;"
```

**Expected**: All three counts should be similar (within a few records)

### Check CDC Lag

```bash
# View CDC monitoring
make check-cdc

# View Kafka topics
make list-topics
```

### View Real-Time Data

```bash
# Consume transaction messages
make consume-topic TOPIC=finance_oltp.oltp.transactions
```

Press `Ctrl+C` to stop consuming.

## Common Issues & Solutions

### Issue: "Port already in use"

```bash
# Check what's using the port
lsof -i :5432  # PostgreSQL
lsof -i :9092  # Kafka
lsof -i :8088  # Superset

# Stop conflicting services or change ports in docker-compose.yml
```

### Issue: "Out of memory"

```bash
# Increase Docker memory to at least 8GB
# Docker Desktop → Settings → Resources → Memory

# Or stop some services:
docker stop finance-superset finance-kafka-ui
```

### Issue: "CDC connector fails to start"

```bash
# Check PostgreSQL wal_level
docker exec -it finance-postgres psql -U postgres -c "SHOW wal_level;"

# If not 'logical', restart:
make restart
sleep 30
make register-cdc
```

### Issue: "No data in OLAP tables"

```bash
# 1. Check if data generator is running (Terminal 2)
# 2. Check if consumer is running (Terminal 1)
# 3. Check CDC connector status
make check-cdc

# 4. Restart consumer if needed
# Stop Terminal 1 (Ctrl+C) and restart:
make start-consumer
```

## Next Steps

### 1. Explore Superset Dashboards

1. Open Superset: http://localhost:8088
2. Login: admin/admin
3. Add Database Connection:
   - **Type**: PostgreSQL
   - **Host**: postgres
   - **Port**: 5432
   - **Database**: finance
   - **Username**: postgres
   - **Password**: postgres
   - **Schema**: olap

4. Add Datasets:
   - `olap.daily_transaction_summary`
   - `olap.customer_spending_metrics`
   - `olap.merchant_performance`
   - `olap.fact_transactions`

5. Create Charts using example queries from `sql_queries/superset_example_queries.sql`

### 2. Schedule dbt Transformations

1. Open Airflow: http://localhost:8082
2. Login: admin/admin
3. Enable DAGs:
   - `dbt_transformation_pipeline` (runs every 15 minutes)
   - `data_quality_monitoring` (runs hourly)

### 3. Monitor Data Quality

```bash
# Manually trigger quality check
make airflow-trigger-quality

# View results in Airflow UI
```

### 4. Customize Configuration

Edit `config/.env` to change:
- Database credentials
- Kafka settings
- Generator intervals
- Consumer settings

Then restart:
```bash
make restart
```

## Useful Commands Reference

```bash
# View all available commands
make help

# Check service status
make status

# View logs
make logs

# Stop all services
make stop

# Clean up everything
make clean

# Database shell
make db-shell

# dbt documentation
make dbt-docs
make dbt-serve  # View at http://localhost:8085
```

## Project Information

```bash
# Display project info
make info

# Validate configuration
make validate
```

## Stopping the Project

```bash
# Stop data generator (Terminal 2)
# Press Ctrl+C

# Stop consumer (Terminal 1)
# Press Ctrl+C

# Stop all Docker services
make stop

# Or completely remove all data
make clean
```

## Getting Help

- Run `make help` for all commands
- Check `README.md` for detailed documentation
- View logs: `make logs`
- Check service health: `make status`

## Success Checklist

- [ ] All Docker containers are running (`make status`)
- [ ] CDC connector is registered and running (`make check-cdc`)
- [ ] Initial data is generated (10,000+ transactions)
- [ ] Kafka consumer is processing events
- [ ] Data generator is creating new transactions
- [ ] dbt models have run successfully
- [ ] Can query fact_transactions table
- [ ] Can access Superset UI
- [ ] Can access Airflow UI
- [ ] Can view data in Kafka UI

## Performance Tips

1. **Adjust Generator Speed**: Edit `generators/continuous_generator.py` to change intervals
2. **Batch Size**: Increase dbt batch size in `dbt_project/dbt_project.yml`
3. **Consumer Threads**: Add more consumers by running `make start-consumer` in multiple terminals
4. **Database Tuning**: Adjust PostgreSQL settings in `docker-compose.yml`

---

**🎉 Congratulations! Your Financial CDC Pipeline is now running!**

For more details, see the full [README.md](README.md)

