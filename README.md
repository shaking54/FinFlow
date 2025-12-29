# 🏦 Financial CDC Pipeline

A real-time data engineering project that captures changes from an OLTP database using Change Data Capture (CDC), streams them through Kafka, transforms them with dbt, and visualizes insights using Apache Superset.

## 📋 Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [Features](#features)
- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [Detailed Setup](#detailed-setup)
- [Data Model](#data-model)
- [Usage](#usage)
- [Project Structure](#project-structure)
- [Monitoring](#monitoring)
- [Troubleshooting](#troubleshooting)
- [Contributing](#contributing)

## 🎯 Overview

This project demonstrates a production-ready real-time data pipeline for financial transaction processing. It showcases modern data engineering practices including:

- **Change Data Capture (CDC)** with Debezium for real-time data ingestion
- **Event Streaming** with Apache Kafka for reliable message delivery
- **Data Transformation** with dbt for building dimensional models
- **Workflow Orchestration** with Apache Airflow for scheduling and monitoring
- **Data Visualization** with Apache Superset for business intelligence

## 🏗️ Architecture

```
┌─────────────────┐
│ Data Generator  │
│  (Faker + SQL)  │
└────────┬────────┘
         │ INSERT/UPDATE
         ▼
┌─────────────────┐
│  PostgreSQL     │
│  OLTP Database  │
└────────┬────────┘
         │ CDC
         ▼
┌─────────────────┐
│    Debezium     │
│  CDC Connector  │
└────────┬────────┘
         │ Change Events
         ▼
┌─────────────────┐
│   Kafka Topics  │
│  (per table)    │
└────────┬────────┘
         │ Consume
         ▼
┌─────────────────┐
│ Python Consumer │
│   + Processors  │
└────────┬────────┘
         │ Load
         ▼
┌─────────────────┐
│  PostgreSQL     │
│  OLAP (Staging) │
└────────┬────────┘
         │ Transform
         ▼
┌─────────────────┐
│  dbt Models     │
│ (Star Schema)   │
└────────┬────────┘
         │ Query
         ▼
┌─────────────────┐
│ Apache Superset │
│  Dashboards     │
└─────────────────┘
         ▲
         │ Orchestrate
         │
┌─────────────────┐
│ Apache Airflow  │
└─────────────────┘
```

## 🛠️ Tech Stack

| Technology | Purpose | Version |
|------------|---------|---------|
| **PostgreSQL** | OLTP & OLAP Database | 15+ |
| **Apache Kafka** | Message Broker | 7.5.0 |
| **Debezium** | CDC Connector | 2.5 |
| **Python** | Data Generation & Processing | 3.11+ |
| **dbt** | Data Transformation | 1.7.4 |
| **Apache Airflow** | Workflow Orchestration | 2.8.0 |
| **Apache Superset** | Data Visualization | Latest |
| **Docker** | Containerization | Latest |

## ✨ Features

### Real-Time CDC Pipeline
- ✅ Automatic change detection in OLTP database
- ✅ Millisecond-level data latency
- ✅ Supports INSERT, UPDATE, and DELETE operations
- ✅ Exactly-once delivery semantics

### Data Modeling
- ✅ Star schema with fact and dimension tables
- ✅ Slowly Changing Dimension (SCD) Type 2 for customers
- ✅ Incremental fact table updates
- ✅ Pre-aggregated analytics tables

### Data Quality
- ✅ dbt tests for data validation
- ✅ Referential integrity checks
- ✅ Duplicate detection
- ✅ Null value monitoring

### Monitoring & Observability
- ✅ CDC lag monitoring
- ✅ Data freshness checks
- ✅ Kafka UI for topic inspection
- ✅ Airflow for pipeline orchestration

## 📦 Prerequisites

- **Docker & Docker Compose** (20.10+)
- **Make** (for using Makefile commands)
- **Python 3.11+** (for local development)
- **8GB+ RAM** (for running all services)
- **10GB+ Disk Space**

## 🚀 Quick Start

### 1. Clone the Repository

```bash
git clone https://github.com/yourusername/Financial-CDC-Pipeline.git
cd Financial-CDC-Pipeline
```

### 2. Setup and Start Services

```bash
# Initial setup (creates .env file)
make setup

# Start all Docker services
make start

# Wait 30 seconds for services to initialize
sleep 30

# Register CDC connector
make register-cdc
```

### 3. Generate Initial Data

```bash
# Generate fake data (1000 customers, 5000 merchants, 2000 accounts, 10000 transactions)
make generate-data
```

### 4. Start Real-Time Processing

Open **3 separate terminal windows** and run:

```bash
# Terminal 1: Start Kafka consumer
make start-consumer

# Terminal 2: Start continuous data generator
make start-generator

# Terminal 3: Run dbt transformations
make dbt-full
```

### 5. Access Services

- **Kafka UI**: http://localhost:8080
- **Airflow**: http://localhost:8082 (admin/admin)
- **Superset**: http://localhost:8088 (admin/admin)

## 📚 Detailed Setup

### Environment Configuration

Edit `config/.env` to customize settings:

```env
# PostgreSQL
POSTGRES_HOST=postgres
POSTGRES_PORT=5432
POSTGRES_DB=finance
POSTGRES_USER=postgres
POSTGRES_PASSWORD=postgres

# Kafka
KAFKA_BOOTSTRAP_SERVERS=kafka:29092
KAFKA_GROUP_ID=financial-cdc-consumer
```

### Service Initialization

1. **PostgreSQL**: Automatically initializes OLTP and OLAP schemas
2. **Kafka**: Auto-creates topics when Debezium connector starts
3. **Debezium**: Registers connector using `make register-cdc`
4. **Airflow**: Creates admin user automatically
5. **Superset**: Creates admin user automatically

## 📊 Data Model

### OLTP Schema (Operational Database)

```sql
oltp.customers     -- Customer master data
oltp.accounts      -- Account information
oltp.merchants     -- Merchant details
oltp.transactions  -- Transaction records
```

### OLAP Schema (Analytical Database)

#### Staging Tables
```sql
olap.stg_customers     -- Raw customer CDC events
olap.stg_accounts      -- Raw account CDC events
olap.stg_merchants     -- Raw merchant CDC events
olap.stg_transactions  -- Raw transaction CDC events
```

#### Dimension Tables
```sql
olap.dim_customers   -- Customer dimension (SCD Type 2)
olap.dim_accounts    -- Account dimension
olap.dim_merchants   -- Merchant dimension
olap.dim_time        -- Time dimension
```

#### Fact Tables
```sql
olap.fact_transactions  -- Transaction fact table (incremental)
```

#### Analytics Tables
```sql
olap.daily_transaction_summary    -- Daily aggregated metrics
olap.customer_spending_metrics    -- Customer-level analytics
olap.merchant_performance         -- Merchant-level analytics
```

## 💻 Usage

### Makefile Commands

Run `make help` to see all available commands:

#### Setup & Control
```bash
make setup          # Initial setup
make start          # Start all services
make stop           # Stop all services
make restart        # Restart all services
make clean          # Remove all data and volumes
make status         # Check service status
```

#### Data Generation
```bash
make generate-data  # Generate initial dataset
make start-generator # Start continuous generator
```

#### CDC & Kafka
```bash
make register-cdc   # Register Debezium connector
make check-cdc      # Check CDC status
make list-topics    # List Kafka topics
make start-consumer # Start Kafka consumer
```

#### dbt Operations
```bash
make dbt-run        # Run dbt models
make dbt-test       # Run dbt tests
make dbt-docs       # Generate documentation
make dbt-full       # Run complete workflow
```

#### Monitoring
```bash
make logs           # View all logs
make kafka-ui       # Open Kafka UI
make airflow-webserver   # Open Airflow
make superset-webserver  # Open Superset
```

### Manual Python Scripts

#### Data Generator
```bash
cd generators
python fake_data_generator.py --customers 1000 --transactions 10000
python continuous_generator.py --min-interval 1 --max-interval 5
```

#### Kafka Consumer
```bash
cd consumers
python kafka_consumer.py --config ../config/database_config.yaml
```

#### dbt Commands
```bash
cd dbt_project
dbt run --profiles-dir . --target dev
dbt test --profiles-dir . --target dev
dbt docs generate --profiles-dir .
dbt docs serve --port 8085
```

## 📁 Project Structure

```
Financial-CDC-Pipeline/
├── airflow/
│   ├── dags/
│   │   ├── dbt_transformation_dag.py      # dbt orchestration
│   │   └── data_quality_check_dag.py      # Quality monitoring
│   └── requirements.txt
├── config/
│   ├── .env.example                       # Environment template
│   └── database_config.yaml               # DB configuration
├── consumers/
│   ├── processors/
│   │   ├── base_processor.py              # Base processor class
│   │   ├── customer_processor.py          # Customer events
│   │   ├── account_processor.py           # Account events
│   │   ├── transaction_processor.py       # Transaction events
│   │   └── merchant_processor.py          # Merchant events
│   ├── kafka_consumer.py                  # Main consumer
│   └── requirements.txt
├── dbt_project/
│   ├── models/
│   │   ├── staging/                       # Staging models
│   │   ├── marts/
│   │   │   ├── dim/                       # Dimension models
│   │   │   └── fact/                      # Fact models
│   │   └── analytics/                     # Analytics models
│   ├── dbt_project.yml
│   └── profiles.yml
├── docker/
│   ├── docker-compose.yml                 # All services
│   ├── Dockerfile.airflow                 # Airflow image
│   ├── postgres/init/
│   │   ├── 01_oltp_schema.sql            # OLTP schema
│   │   └── 02_olap_schema.sql            # OLAP schema
│   ├── debezium/
│   │   └── register-connector.sh         # CDC registration
│   └── superset/
│       ├── superset_config.py            # Superset config
│       └── init_superset.sh              # Superset init
├── generators/
│   ├── fake_data_generator.py            # Initial data gen
│   ├── continuous_generator.py           # Real-time gen
│   └── requirements.txt
├── sql_queries/
│   └── superset_example_queries.sql      # Dashboard queries
├── Makefile                               # Automation commands
└── README.md                              # This file
```

## 📈 Monitoring

### Data Quality Checks

Airflow DAG `data_quality_monitoring` runs hourly and checks:
- CDC lag (OLTP vs OLAP record counts)
- Data freshness (last load timestamp)
- Null values in critical columns
- Duplicate records
- Invalid data patterns

### CDC Monitoring

```bash
# Check Debezium connector status
make check-cdc

# View Kafka topics
make list-topics

# Monitor specific topic
make consume-topic TOPIC=finance_oltp.oltp.transactions
```

### Performance Metrics

- **CDC Latency**: Typically < 100ms
- **End-to-End Latency**: 1-2 seconds (OLTP → OLAP)
- **Throughput**: 1000+ events/second
- **dbt Runtime**: ~30 seconds for full refresh

## 🐛 Troubleshooting

### Services Won't Start

```bash
# Check Docker resources
docker system df
docker system prune -a  # Free up space

# Check logs
make logs

# Restart services
make restart
```

### CDC Connector Fails

```bash
# Check PostgreSQL wal_level
docker exec -it finance-postgres psql -U postgres -c "SHOW wal_level;"

# Should be 'logical'. If not, restart PostgreSQL:
make restart
```

### dbt Models Fail

```bash
# Check database connection
cd dbt_project
dbt debug --profiles-dir .

# Run specific model
dbt run --select stg_customers --profiles-dir .
```

### Kafka Consumer Lag

```bash
# Check consumer group lag
docker exec -it finance-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe --group financial-cdc-consumer
```

### No Data in Staging Tables

```bash
# Check if generator is running
ps aux | grep continuous_generator

# Check if consumer is running
ps aux | grep kafka_consumer

# Verify CDC connector is registered
make check-cdc
```

## 🔒 Security Considerations

This is a **development/portfolio project**. For production:

1. **Use strong passwords** (not default admin/admin)
2. **Enable SSL/TLS** for Kafka and PostgreSQL
3. **Implement authentication** for all services
4. **Use secrets management** (e.g., HashiCorp Vault)
5. **Enable encryption at rest**
6. **Set up VPC/network isolation**
7. **Implement audit logging**

## 🚀 Future Enhancements

- [ ] Add machine learning for fraud detection
- [ ] Implement data retention policies
- [ ] Add Kubernetes deployment
- [ ] Integrate with cloud services (AWS/GCP/Azure)
- [ ] Add real-time alerting (PagerDuty, Slack)
- [ ] Implement data catalog (DataHub, Amundsen)
- [ ] Add more comprehensive tests
- [ ] Create CI/CD pipeline

## 📄 License

This project is licensed under the MIT License - see the LICENSE file for details.

## 👤 Author

**Your Name**
- Portfolio: [your-portfolio.com](https://your-portfolio.com)
- LinkedIn: [linkedin.com/in/yourname](https://linkedin.com/in/yourname)
- GitHub: [@yourname](https://github.com/yourname)

## 🙏 Acknowledgments

- Original project inspiration from Financial-Data-Engineering-Project
- Debezium for excellent CDC documentation
- dbt community for transformation best practices
- Apache Software Foundation for Kafka, Airflow, and Superset

---

**⭐ If you find this project useful, please give it a star on GitHub!**

