#!/bin/bash
# Reset Kafka consumer group to read from the beginning

set -e

echo "🔄 Resetting Consumer Group Offsets..."
echo ""
echo "⚠️  This will make the consumer re-process all messages from the beginning."
echo ""

# Check if consumer is running
CONSUMER_COUNT=$(ps aux | grep "kafka_consumer.py" | grep -v grep | wc -l)
if [ "$CONSUMER_COUNT" -gt 0 ]; then
    echo "❌ ERROR: Consumer is currently running!"
    echo "   Please stop the consumer first (Ctrl+C) and try again."
    exit 1
fi

echo "📋 Current Consumer Group Status:"
docker exec finance-kafka kafka-consumer-groups \
    --bootstrap-server localhost:9092 \
    --group financial-cdc-consumer \
    --describe 2>/dev/null || echo "No offsets found"

echo ""
echo "🔄 Resetting offsets to earliest (beginning)..."

# Reset for all topics
for topic in finance_oltp.oltp.customers finance_oltp.oltp.accounts finance_oltp.oltp.merchants finance_oltp.oltp.transactions; do
    echo "  Resetting $topic..."
    docker exec finance-kafka kafka-consumer-groups \
        --bootstrap-server localhost:9092 \
        --group financial-cdc-consumer \
        --topic "$topic" \
        --reset-offsets --to-earliest \
        --execute 2>/dev/null || echo "    (Topic may not exist)"
done

echo ""
echo "✅ Consumer group reset complete!"
echo ""
echo "📋 New Consumer Group Status:"
docker exec finance-kafka kafka-consumer-groups \
    --bootstrap-server localhost:9092 \
    --group financial-cdc-consumer \
    --describe 2>/dev/null || echo "No offsets found"

echo ""
echo "✅ Done! Now run: make start-consumer"

