#!/bin/bash
# Wrapper script to run the continuous data generator with conda environment

set -e

echo "🚀 Starting Continuous Data Generator..."
echo ""

# Get the directory where this script is located
SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
cd "$SCRIPT_DIR"

# Initialize conda for bash
eval "$(conda shell.bash hook)"

# Activate the conda environment
echo "📦 Activating conda environment 'data-engineer'..."
conda activate data-engineer

# Run the generator
echo "▶️  Starting generator script..."
echo "$(tput setaf 3)Press Ctrl+C to stop$(tput sgr0)"
echo ""
python -u continuous_generator.py

