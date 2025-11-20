#!/bin/bash

# Stop script for Kafka Ride-Sharing Platform

echo "🛑 Stopping Kafka Ride-Sharing Platform..."

# Stop Python services
if [ -f logs/matching.pid ]; then
    MATCHING_PID=$(cat logs/matching.pid)
    if ps -p $MATCHING_PID > /dev/null 2>&1; then
        echo "Stopping Matching Service (PID: $MATCHING_PID)..."
        kill $MATCHING_PID
    fi
    rm logs/matching.pid
fi

if [ -f logs/rider.pid ]; then
    RIDER_PID=$(cat logs/rider.pid)
    if ps -p $RIDER_PID > /dev/null 2>&1; then
        echo "Stopping Rider Service (PID: $RIDER_PID)..."
        kill $RIDER_PID
    fi
    rm logs/rider.pid
fi

if [ -f logs/driver.pid ]; then
    DRIVER_PID=$(cat logs/driver.pid)
    if ps -p $DRIVER_PID > /dev/null 2>&1; then
        echo "Stopping Driver Service (PID: $DRIVER_PID)..."
        kill $DRIVER_PID
    fi
    rm logs/driver.pid
fi

# Stop Docker Compose services
echo "Stopping Kafka infrastructure..."
docker-compose down

echo "✅ All services stopped!"

