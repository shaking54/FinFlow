#!/bin/bash
# Wrapper script to run the Kafka consumer with conda environment

set -e

echo "🚀 Starting Kafka Consumer..."
echo ""

# Get the directory where this script is located
SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
cd "$SCRIPT_DIR"

# Initialize conda for bash
eval "$(conda shell.bash hook)"

# Activate the conda environment
echo "📦 Activating conda environment 'data-engineer'..."
conda activate data-engineer

# Run the consumer
echo "▶️  Starting consumer script..."
echo ""
python -u kafka_consumer.py --config ../config/database_config.yaml

