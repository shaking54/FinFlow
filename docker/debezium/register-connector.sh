#!/bin/bash

# Wait for Debezium Connect to be ready
echo "Waiting for Debezium Connect to be ready..."
until curl -f http://localhost:8083/connectors 2>/dev/null; do
    echo "Debezium Connect is not ready yet. Retrying in 5 seconds..."
    sleep 5
done

echo "Debezium Connect is ready!"

# Register the PostgreSQL CDC connector
echo "Registering PostgreSQL CDC connector..."

curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d '{
    "name": "postgres-oltp-connector",
    "config": {
      "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
      "plugin.name": "pgoutput",
      "database.hostname": "postgres",
      "database.port": "5432",
      "database.user": "postgres",
      "database.password": "postgres",
      "database.dbname": "finance",
      "topic.prefix": "finance_oltp",
      "table.include.list": "oltp.customers,oltp.accounts,oltp.transactions,oltp.merchants",
      "publication.autocreate.mode": "filtered",
      "slot.name": "finance_oltp_slot",
      "heartbeat.interval.ms": "10000",
      "key.converter": "org.apache.kafka.connect.json.JsonConverter",
      "key.converter.schemas.enable": "false",
      "value.converter": "org.apache.kafka.connect.json.JsonConverter",
      "value.converter.schemas.enable": "true",
      "decimal.handling.mode": "double"
    }
  }'

echo ""
echo "Connector registration complete!"

# Check connector status
echo "Checking connector status..."
sleep 3
curl -s http://localhost:8083/connectors/postgres-oltp-connector/status | jq '.'

