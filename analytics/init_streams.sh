#!/bin/bash

# Quick script to initialize all ksqlDB streams

KSQLDB_SERVER="http://localhost:8088"

echo "🔧 Initializing ksqlDB streams..."
echo ""

# Check if ksqlDB is running
if ! curl -s "$KSQLDB_SERVER/info" > /dev/null 2>&1; then
    echo "❌ ksqlDB server is not running!"
    echo "Please start Kafka infrastructure first: ./start.sh"
    exit 1
fi

# Function to execute a query
execute_query() {
    local query="$1"
    local description="$2"
    
    echo "Creating: $description"
    curl -s -X POST "$KSQLDB_SERVER/ksql" \
        -H "Content-Type: application/vnd.ksql.v1+json; charset=utf-8" \
        -d "{
            \"ksql\": \"$query\",
            \"streamsProperties\": {}
        }" | python3 -m json.tool 2>/dev/null | grep -E "(error|message|@type)" || echo "✅ Success"
    echo ""
}

# Create streams
execute_query \
    "CREATE STREAM IF NOT EXISTS driver_locations_stream (driver_id VARCHAR, latitude DOUBLE, longitude DOUBLE, status VARCHAR) WITH (KAFKA_TOPIC='driver-locations', VALUE_FORMAT='AVRO', KEY_FORMAT='KAFKA');" \
    "driver_locations_stream"

execute_query \
    "CREATE STREAM IF NOT EXISTS ride_requests_stream (ride_id VARCHAR, rider_id VARCHAR, latitude DOUBLE, longitude DOUBLE, destination_latitude DOUBLE, destination_longitude DOUBLE, type VARCHAR) WITH (KAFKA_TOPIC='ride-requests', VALUE_FORMAT='AVRO', KEY_FORMAT='KAFKA');" \
    "ride_requests_stream"

execute_query \
    "CREATE STREAM IF NOT EXISTS ride_matches_stream (match_id VARCHAR, ride_id VARCHAR, rider_id VARCHAR, driver_id VARCHAR, estimated_arrival_time DOUBLE) WITH (KAFKA_TOPIC='ride-matches', VALUE_FORMAT='AVRO', KEY_FORMAT='KAFKA');" \
    "ride_matches_stream"

echo "✅ Stream initialization complete!"
echo ""
echo "You can now run analytics queries using:"
echo "  ./analytics/run_analytics.sh"
echo "  or"
echo "  poetry run python analytics/analytics_client.py"

