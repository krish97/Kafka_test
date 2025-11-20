#!/bin/bash

# Kafka Ride-Sharing Platform Startup Script

set -e

echo "🚀 Starting Kafka Ride-Sharing Platform..."
echo ""

# Check if Docker is running
if ! docker ps > /dev/null 2>&1; then
    echo "❌ Docker daemon is not running!"
    echo "Please start Docker Desktop or run: sudo systemctl start docker"
    exit 1
fi

# Clean up any existing containers/networks first
echo "🧹 Cleaning up any existing containers..."
docker-compose down 2>/dev/null || true

# Start Docker Compose services
echo "📦 Starting Kafka infrastructure (Zookeeper, Broker, Schema Registry, Kafka UI)..."
docker-compose up -d

echo "⏳ Waiting for Kafka services to be ready..."
sleep 10

# Check if services are up
if ! docker ps | grep -q broker; then
    echo "❌ Failed to start Kafka services"
    exit 1
fi

echo "✅ Kafka infrastructure is running!"
echo ""
echo "📊 Kafka UI available at: http://localhost:8080"
echo "🔌 Kafka Broker: localhost:9092"
echo "📝 Schema Registry: http://localhost:8081"
echo "🔍 ksqlDB Server: http://localhost:8088"
echo ""

# Create logs directory
mkdir -p logs

# Check if Poetry is installed (check common locations)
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
    echo "  Or visit: https://python-poetry.org/docs/#installation"
    exit 1
fi

echo "📦 Installing dependencies with Poetry..."
$POETRY_CMD install
echo "✅ Dependencies installed!"

echo ""
echo "🎯 Starting services..."
echo ""

# Always use Poetry
POETRY_RUN="$POETRY_CMD run"

# Start Matching Service (Faust)
echo "🔀 Starting Matching Service..."
$POETRY_RUN faust -A services.matching.app worker --loglevel info > logs/matching.log 2>&1 &
MATCHING_PID=$!
echo "   Matching Service PID: $MATCHING_PID"

sleep 3

# Start Rider Service
echo "👤 Starting Rider Service..."
$POETRY_RUN uvicorn services.rider.main:app --host 0.0.0.0 --port 8001 > logs/rider.log 2>&1 &
RIDER_PID=$!
echo "   Rider Service PID: $RIDER_PID"

sleep 2

# Start Driver Service
echo "🚗 Starting Driver Service..."
$POETRY_RUN uvicorn services.driver.main:app --host 0.0.0.0 --port 8002 > logs/driver.log 2>&1 &
DRIVER_PID=$!
echo "   Driver Service PID: $DRIVER_PID"

# Save PIDs
echo $MATCHING_PID > logs/matching.pid
echo $RIDER_PID > logs/rider.pid
echo $DRIVER_PID > logs/driver.pid

sleep 3

echo ""
echo "✅ All services started!"
echo ""
echo "📍 Service Endpoints:"
echo "   👤 Rider API:    http://localhost:8001"
echo "   🚗 Driver API:   http://localhost:8002"
echo "   📊 Kafka UI:     http://localhost:8080"
echo "   🔍 ksqlDB:       http://localhost:8088"
echo ""
echo "💡 Run Analytics:"
echo "   ./analytics/run_analytics.sh"
echo ""
echo "📝 Logs:"
echo "   Matching: logs/matching.log"
echo "   Rider:    logs/rider.log"
echo "   Driver:   logs/driver.log"
echo ""
echo "🛑 To stop services, run: ./stop.sh"
echo ""

