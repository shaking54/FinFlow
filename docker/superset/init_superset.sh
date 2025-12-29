#!/bin/bash

# Superset Initialization Script
# This script sets up Superset with database connections and initial dashboards

echo "🚀 Initializing Superset..."

# Wait for Superset to be ready
until curl -f http://localhost:8088/health 2>/dev/null; do
    echo "Waiting for Superset to be ready..."
    sleep 5
done

echo "✓ Superset is ready!"

# Note: Dashboard creation is typically done through the UI
# This script provides the connection string that can be used

echo ""
echo "=" * 60
echo "  Superset Connection Information"
echo "=" * 60
echo ""
echo "Database Connection String:"
echo "postgresql://postgres:postgres@postgres:5432/finance"
echo ""
echo "OLAP Schema: olap"
echo ""
echo "Key Tables to Add as Datasets:"
echo "  - olap.fact_transactions"
echo "  - olap.dim_customers"
echo "  - olap.dim_merchants"
echo "  - olap.dim_accounts"
echo "  - olap.daily_transaction_summary"
echo "  - olap.customer_spending_metrics"
echo "  - olap.merchant_performance"
echo ""
echo "Access Superset at: http://localhost:8088"
echo "Default credentials: admin/admin"
echo ""

