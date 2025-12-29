#!/bin/bash
# Complete system reset to fix decimal encoding issues

set -e

echo "=========================================="
echo "   Financial CDC Pipeline - Full Reset"
echo "=========================================="
echo ""

# Stop consumer and generator
echo "1. Stopping running processes..."
pkill -f kafka_consumer.py || true
pkill -f continuous_generator.py || true
sleep 2

# Stop Docker services
echo "2. Stopping Docker services..."
cd /Users/edward/Shaking/DataEngineer/Financial-CDC-Pipeline
make stop

# Clean volumes
echo "3. Cleaning Docker volumes..."
docker volume prune -f

# Start services
echo "4. Starting services..."
make start

echo "5. Waiting for services to be ready (45 seconds)..."
sleep 45

# Initialize database
echo "6. Initializing database..."
make init-db

# Register CDC connector (with fixed configuration)
echo "7. Registering Debezium CDC connector..."
make register-cdc

# Generate fresh data
echo "8. Generating initial dataset..."
make generate-data

echo ""
echo "=========================================="
echo "   Setup Complete!"
echo "=========================================="
echo ""
echo "Next steps:"
echo "  1. Start consumer:  make start-consumer"
echo "  2. Check data flow: make check-data-flow"
echo "  3. Run dbt:         make dbt-run"
echo ""
echo "The consumer should now correctly process amounts!"

