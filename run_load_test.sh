#!/bin/bash

# Load Test Runner Script

# Find Poetry
POETRY_CMD=""
if command -v poetry &> /dev/null; then
    POETRY_CMD="poetry"
elif [ -f ~/.local/bin/poetry ]; then
    POETRY_CMD="$HOME/.local/bin/poetry"
elif [ -f ~/.poetry/bin/poetry ]; then
    POETRY_CMD="$HOME/.poetry/bin/poetry"
fi

if [ -z "$POETRY_CMD" ]; then
    echo "❌ Poetry is not installed!"
    echo "Please install Poetry first:"
    echo "  curl -sSL https://install.python-poetry.org | python3 -"
    exit 1
fi

# Check if Kafka is running
if ! docker ps | grep -q broker; then
    echo "⚠️  Kafka broker is not running!"
    echo "Please start Kafka infrastructure first: ./start.sh"
    exit 1
fi

echo "🚀 Running Load Test..."
echo ""

cd "$(dirname "$0")"
$POETRY_CMD run python tests/load_test.py

