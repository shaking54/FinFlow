.PHONY: help setup start stop restart clean init-db register-cdc generate-data start-generator start-consumer dbt-run dbt-test superset-init logs status

# Default target
.DEFAULT_GOAL := help

# Color output
BLUE := \033[0;34m
GREEN := \033[0;32m
YELLOW := \033[1;33m
RED := \033[0;31m
NC := \033[0m # No Color

help: ## Show this help message
	@echo "$(BLUE)Financial CDC Pipeline - Available Commands$(NC)"
	@echo "=========================================="
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "$(GREEN)%-20s$(NC) %s\n", $$1, $$2}'

# ======================
# Setup Commands
# ======================

setup: ## Initial setup (create .env file)
	@echo "$(BLUE)Setting up project...$(NC)"
	@if [ ! -f config/.env ]; then \
		cp config/.env.example config/.env; \
		echo "$(GREEN)✓ Created .env file from .env.example$(NC)"; \
	else \
		echo "$(YELLOW)⚠ .env file already exists$(NC)"; \
	fi
	@echo "$(GREEN)✓ Setup complete!$(NC)"
	@echo "$(YELLOW)Please review and update config/.env with your settings$(NC)"

# ======================
# Docker Commands
# ======================

start: ## Start all Docker containers
	@echo "$(BLUE)Starting all services...$(NC)"
	cd docker && docker-compose up -d
	@echo "$(GREEN)✓ All services started!$(NC)"
	@$(MAKE) status

stop: ## Stop all Docker containers
	@echo "$(BLUE)Stopping all services...$(NC)"
	cd docker && docker-compose down
	@echo "$(GREEN)✓ All services stopped!$(NC)"

restart: stop start ## Restart all Docker containers

clean: ## Remove all containers, volumes, and data
	@echo "$(RED)⚠️  This will delete all data! Are you sure? [y/N]$(NC)" && read ans && [ $${ans:-N} = y ]
	@echo "$(BLUE)Cleaning up...$(NC)"
	cd docker && docker-compose down -v
	@echo "$(GREEN)✓ Cleanup complete!$(NC)"

logs: ## View logs from all containers
	cd docker && docker-compose logs -f

status: ## Check status of all services
	@echo "$(BLUE)Service Status:$(NC)"
	@cd docker && docker-compose ps

# ======================
# Database Commands
# ======================

init-db: ## Initialize database schemas (run after first start)
	@echo "$(BLUE)Initializing database schemas...$(NC)"
	@echo "$(YELLOW)Running OLAP schema initialization...$(NC)"
	docker exec -i finance-postgres psql -U postgres -d finance < docker/postgres/init/02_olap_schema.sql
	@echo "$(GREEN)✓ Database initialization complete!$(NC)"

db-shell: ## Open PostgreSQL shell
	@echo "$(BLUE)Opening PostgreSQL shell...$(NC)"
	docker exec -it finance-postgres psql -U postgres -d finance

check-staging-tables: ## Check if staging tables exist
	@echo "$(BLUE)Checking staging tables...$(NC)"
	docker exec finance-postgres psql -U postgres -d finance -c "SELECT table_name FROM information_schema.tables WHERE table_schema = 'olap' AND table_name LIKE 'stg_%' ORDER BY table_name;" || echo "$(YELLOW)No staging tables found. Run 'make init-db' to create them.$(NC)"

# ======================
# CDC Commands
# ======================

register-cdc: ## Register Debezium CDC connector
	@echo "$(BLUE)Registering Debezium CDC connector...$(NC)"
	@sleep 5  # Wait for services to be ready
	bash docker/debezium/register-connector.sh
	@echo "$(GREEN)✓ CDC connector registered!$(NC)"

check-cdc: ## Check CDC connector status
	@echo "$(BLUE)Checking CDC connector status...$(NC)"
	curl -s http://localhost:8083/connectors/postgres-oltp-connector/status | jq '.'

list-topics: ## List Kafka topics
	@echo "$(BLUE)Listing Kafka topics...$(NC)"
	docker exec -it finance-kafka kafka-topics --bootstrap-server localhost:9092 --list

consume-topic: ## Consume messages from a Kafka topic (Usage: make consume-topic TOPIC=finance_oltp.oltp.transactions)
	@echo "$(BLUE)Consuming from topic: $(TOPIC)$(NC)"
	docker exec -it finance-kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic $(TOPIC) --from-beginning

check-oltp-data: ## Check if OLTP tables have data
	@echo "$(BLUE)Checking OLTP data...$(NC)"
	docker exec finance-postgres psql -U postgres -d finance -c "SELECT 'customers' as table_name, COUNT(*) as row_count FROM oltp.customers UNION ALL SELECT 'accounts', COUNT(*) FROM oltp.accounts UNION ALL SELECT 'merchants', COUNT(*) FROM oltp.merchants UNION ALL SELECT 'transactions', COUNT(*) FROM oltp.transactions;"

check-olap-staging: ## Check OLAP staging tables row counts
	@echo "$(BLUE)Checking OLAP staging tables...$(NC)"
	docker exec finance-postgres psql -U postgres -d finance -c "SELECT 'stg_customers' as table_name, COUNT(*) as row_count FROM olap.stg_customers UNION ALL SELECT 'stg_accounts', COUNT(*) FROM olap.stg_accounts UNION ALL SELECT 'stg_merchants', COUNT(*) FROM olap.stg_merchants UNION ALL SELECT 'stg_transactions', COUNT(*) FROM olap.stg_transactions;"

check-kafka-messages: ## Check message count in Kafka topics
	@echo "$(BLUE)Checking Kafka topic message counts...$(NC)"
	@echo "$(YELLOW)Note: This shows partition offsets. Higher numbers = more messages$(NC)"
	@for topic in finance_oltp.oltp.customers finance_oltp.oltp.accounts finance_oltp.oltp.merchants finance_oltp.oltp.transactions; do \
		echo ""; \
		echo "Topic: $$topic"; \
		docker exec finance-kafka kafka-run-class kafka.tools.GetOffsetShell --broker-list localhost:9092 --topic $$topic --time -1 2>/dev/null || echo "  Topic does not exist or has no messages"; \
	done

check-data-flow: ## Check data at each stage of the pipeline
	@echo "$(BLUE)════════════════════════════════════════════════════════════$(NC)"
	@echo "$(BLUE)  Data Flow Diagnostic Report$(NC)"
	@echo "$(BLUE)════════════════════════════════════════════════════════════$(NC)"
	@echo ""
	@echo "$(CYAN)1. OLTP (Source Database):$(NC)"
	@make --no-print-directory check-oltp-data | tail -n +2
	@echo ""
	@echo "$(CYAN)2. Kafka (CDC Stream):$(NC)"
	@make --no-print-directory check-kafka-messages | grep -E "(Topic:|Messages:)" || echo "  No topics found"
	@echo ""
	@echo "$(CYAN)3. OLAP Staging (Consumer Output):$(NC)"
	@make --no-print-directory check-olap-staging | tail -n +2
	@echo ""
	@echo "$(YELLOW)💡 Troubleshooting:$(NC)"
	@echo "  - If OLTP has data but Kafka is empty: make register-cdc"
	@echo "  - If Kafka has messages but Staging is empty: make start-consumer"
	@echo "  - If all have data: make dbt-run"
	@echo ""

# ======================
# Data Generator Commands
# ======================

generate-data: ## Generate initial dataset
	@echo "$(BLUE)Generating initial dataset...$(NC)"
	cd generators && conda run -n data-engineer python fake_data_generator.py \
		--customers 1000 \
		--merchants 5000 \
		--accounts 2000 \
		--transactions 10000
	@echo "$(GREEN)✓ Initial data generated!$(NC)"

start-generator: ## Start continuous data generator (Ctrl+C to stop)
	@echo "$(BLUE)Starting continuous data generator...$(NC)"
	@echo "$(YELLOW)Press Ctrl+C to stop$(NC)"
	@echo ""
	@cd generators && ./run_generator.sh

# ======================
# Kafka Consumer Commands
# ======================

start-consumer: ## Start Kafka CDC consumer (Ctrl+C to stop)
	@echo "$(BLUE)Starting Kafka CDC consumer...$(NC)"
	@echo "$(YELLOW)Press Ctrl+C to stop$(NC)"
	@echo ""
	@cd consumers && ./run_consumer.sh

reset-consumer: ## Reset consumer group to reprocess all messages
	@echo "$(BLUE)Resetting consumer group offsets...$(NC)"
	@./scripts/reset-consumer.sh

# ======================
# dbt Commands
# ======================

dbt-deps: ## Install dbt dependencies
	@echo "$(BLUE)Installing dbt dependencies...$(NC)"
	cd dbt_project && conda run -n data-engineer dbt deps --profiles-dir .

dbt-run: ## Run dbt models
	@echo "$(BLUE)Running dbt models...$(NC)"
	cd dbt_project && conda run -n data-engineer dbt run --profiles-dir . --target dev
	@echo "$(GREEN)✓ dbt models executed!$(NC)"

dbt-run-full: ## Run dbt models with full refresh (for incremental models)
	@echo "$(BLUE)Running dbt models with full refresh...$(NC)"
	cd dbt_project && conda run -n data-engineer dbt run --profiles-dir . --target dev --full-refresh
	@echo "$(GREEN)✓ dbt models executed with full refresh!$(NC)"

dbt-test: ## Run dbt tests
	@echo "$(BLUE)Running dbt tests...$(NC)"
	cd dbt_project && conda run -n data-engineer dbt test --profiles-dir . --target dev
	@echo "$(GREEN)✓ dbt tests complete!$(NC)"

dbt-docs: ## Generate dbt documentation
	@echo "$(BLUE)Generating dbt documentation...$(NC)"
	cd dbt_project && conda run -n data-engineer dbt docs generate --profiles-dir . --target dev
	@echo "$(GREEN)✓ Documentation generated!$(NC)"

dbt-serve: ## Serve dbt documentation
	@echo "$(BLUE)Serving dbt documentation at http://localhost:8085$(NC)"
	cd dbt_project && conda run -n data-engineer dbt docs serve --profiles-dir . --port 8085

dbt-full: dbt-deps dbt-run dbt-test dbt-docs ## Run complete dbt workflow

# ======================
# Airflow Commands
# ======================

airflow-webserver: ## Open Airflow web UI
	@echo "$(BLUE)Opening Airflow at http://localhost:8082$(NC)"
	@echo "$(YELLOW)Default credentials: admin/admin$(NC)"
	open http://localhost:8082 || xdg-open http://localhost:8082 || echo "$(YELLOW)Please open http://localhost:8082 in your browser$(NC)"

airflow-trigger-dbt: ## Manually trigger dbt transformation DAG
	@echo "$(BLUE)Triggering dbt transformation DAG...$(NC)"
	docker exec -it finance-airflow-webserver airflow dags trigger dbt_transformation_pipeline
	@echo "$(GREEN)✓ DAG triggered!$(NC)"

airflow-trigger-quality: ## Manually trigger data quality check DAG
	@echo "$(BLUE)Triggering data quality check DAG...$(NC)"
	docker exec -it finance-airflow-webserver airflow dags trigger data_quality_monitoring
	@echo "$(GREEN)✓ DAG triggered!$(NC)"

# ======================
# Superset Commands
# ======================

superset-init: ## Initialize Superset
	@echo "$(BLUE)Initializing Superset...$(NC)"
	bash docker/superset/init_superset.sh
	@echo "$(GREEN)✓ Superset initialized!$(NC)"

superset-webserver: ## Open Superset web UI
	@echo "$(BLUE)Opening Superset at http://localhost:8088$(NC)"
	@echo "$(YELLOW)Default credentials: admin/admin$(NC)"
	open http://localhost:8088 || xdg-open http://localhost:8088 || echo "$(YELLOW)Please open http://localhost:8088 in your browser$(NC)"

# ======================
# Monitoring Commands
# ======================

kafka-ui: ## Open Kafka UI
	@echo "$(BLUE)Opening Kafka UI at http://localhost:8080$(NC)"
	open http://localhost:8080 || xdg-open http://localhost:8080 || echo "$(YELLOW)Please open http://localhost:8080 in your browser$(NC)"

# ======================
# Complete Workflows
# ======================

quick-start: setup start ## Quick start: setup and start all services
	@echo "$(GREEN)✓ Quick start complete!$(NC)"
	@echo "$(YELLOW)Next steps:$(NC)"
	@echo "  1. Wait 30 seconds for services to initialize"
	@echo "  2. Run: make register-cdc"
	@echo "  3. Run: make generate-data"
	@echo "  4. Run: make start-consumer (in a new terminal)"
	@echo "  5. Run: make start-generator (in a new terminal)"
	@echo "  6. Run: make dbt-full"
	@echo "  7. Access Superset: make superset-webserver"

full-pipeline: ## Run complete pipeline end-to-end
	@echo "$(BLUE)Running complete pipeline...$(NC)"
	@$(MAKE) start
	@echo "$(YELLOW)Waiting 30 seconds for services to initialize...$(NC)"
	@sleep 30
	@$(MAKE) register-cdc
	@$(MAKE) generate-data
	@echo "$(GREEN)✓ Pipeline setup complete!$(NC)"
	@echo "$(YELLOW)Now run in separate terminals:$(NC)"
	@echo "  Terminal 1: make start-consumer"
	@echo "  Terminal 2: make start-generator"
	@echo "  Then run: make dbt-full"

# ======================
# Development Commands
# ======================

install-deps: ## Install python dependencies in conda env 'de'
	@echo "$(BLUE)Installing python dependencies in conda env 'de'...$(NC)"
	conda run -n data-engineer pip install -r generators/requirements.txt
	conda run -n data-engineer pip install -r consumers/requirements.txt
	conda run -n data-engineer pip install -r airflow/requirements.txt
	@echo "$(GREEN)✓ Dependencies installed!$(NC)"

validate: ## Validate configuration files
	@echo "$(BLUE)Validating configuration...$(NC)"
	@if [ -f config/.env ]; then \
		echo "$(GREEN)✓ .env file exists$(NC)"; \
	else \
		echo "$(RED)✗ .env file not found. Run 'make setup'$(NC)"; \
	fi
	@if [ -f docker/docker-compose.yml ]; then \
		cd docker && docker-compose config > /dev/null && echo "$(GREEN)✓ docker-compose.yml is valid$(NC)"; \
	fi
	@echo "$(GREEN)✓ Validation complete!$(NC)"

# ======================
# Information Commands
# ======================

info: ## Display project information
	@echo "$(BLUE)========================================$(NC)"
	@echo "$(BLUE)  Financial CDC Pipeline$(NC)"
	@echo "$(BLUE)========================================$(NC)"
	@echo ""
	@echo "$(GREEN)Services:$(NC)"
	@echo "  - PostgreSQL: localhost:5432"
	@echo "  - Kafka: localhost:9092"
	@echo "  - Kafka UI: http://localhost:8080"
	@echo "  - Debezium: localhost:8083"
	@echo "  - Airflow: http://localhost:8082"
	@echo "  - Superset: http://localhost:8088"
	@echo ""
	@echo "$(GREEN)Key Files:$(NC)"
	@echo "  - Config: config/.env"
	@echo "  - Docker: docker/docker-compose.yml"
	@echo "  - dbt: dbt_project/"
	@echo "  - Generators: generators/"
	@echo "  - Consumers: consumers/"
	@echo ""
	@echo "$(YELLOW)Run 'make help' for available commands$(NC)"

