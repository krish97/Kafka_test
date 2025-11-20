#!/bin/bash

# Analytics Runner Script for ksqlDB
# This script helps you run SQL queries on Kafka topics

KSQLDB_SERVER="http://localhost:8088"

echo "📊 ksqlDB Analytics Runner"
echo "=========================="
echo ""

# Check if ksqlDB is running
if ! curl -s "$KSQLDB_SERVER/info" > /dev/null 2>&1; then
    echo "❌ ksqlDB server is not running!"
    echo "Please start Kafka infrastructure first: ./start.sh"
    echo "Or start Docker services: docker-compose up -d"
    exit 1
fi

echo "✅ ksqlDB server is running at $KSQLDB_SERVER"
echo ""

# Function to execute a query
execute_query() {
    local query="$1"
    echo "Executing: $query"
    echo ""
    
    curl -s -X POST "$KSQLDB_SERVER/ksql" \
        -H "Content-Type: application/vnd.ksql.v1+json; charset=utf-8" \
        -d "{
            \"ksql\": \"$query\",
            \"streamsProperties\": {}
        }" | python3 -m json.tool 2>/dev/null || curl -s -X POST "$KSQLDB_SERVER/ksql" \
        -H "Content-Type: application/vnd.ksql.v1+json; charset=utf-8" \
        -d "{
            \"ksql\": \"$query\",
            \"streamsProperties\": {}
        }"
    echo ""
    echo "---"
    echo ""
}

# Function to initialize streams (create them if they don't exist)
initialize_streams() {
    echo "🔧 Initializing streams..."
    echo ""
    
    # Option 1: Create topics explicitly first (safer)
    echo "  Checking/Creating Kafka topics..."
    docker exec broker kafka-topics --create --if-not-exists --bootstrap-server localhost:9092 --replication-factor 1 --partitions 1 --topic driver-locations > /dev/null 2>&1
    docker exec broker kafka-topics --create --if-not-exists --bootstrap-server localhost:9092 --replication-factor 1 --partitions 1 --topic ride-requests > /dev/null 2>&1
    docker exec broker kafka-topics --create --if-not-exists --bootstrap-server localhost:9092 --replication-factor 1 --partitions 1 --topic ride-matches > /dev/null 2>&1
    
    # Option 2: Create streams with PARTITIONS defined (in case topics still don't exist)
    # Note: We added PARTITIONS=1 to ensure topics are created if missing
    
    execute_query "CREATE STREAM IF NOT EXISTS driver_locations_stream (driver_id VARCHAR, latitude DOUBLE, longitude DOUBLE, status VARCHAR) WITH (KAFKA_TOPIC='driver-locations', VALUE_FORMAT='AVRO', KEY_FORMAT='KAFKA', PARTITIONS=1);"
    
    execute_query "CREATE STREAM IF NOT EXISTS ride_requests_stream (ride_id VARCHAR, rider_id VARCHAR, latitude DOUBLE, longitude DOUBLE, destination_latitude DOUBLE, destination_longitude DOUBLE, type VARCHAR) WITH (KAFKA_TOPIC='ride-requests', VALUE_FORMAT='AVRO', KEY_FORMAT='KAFKA', PARTITIONS=1);"
    
    execute_query "CREATE STREAM IF NOT EXISTS ride_matches_stream (match_id VARCHAR, ride_id VARCHAR, rider_id VARCHAR, driver_id VARCHAR, estimated_arrival_time DOUBLE) WITH (KAFKA_TOPIC='ride-matches', VALUE_FORMAT='AVRO', KEY_FORMAT='KAFKA', PARTITIONS=1);"
    
    echo "✅ Streams initialized!"
    echo "⚠️  Note: If you see no data, make sure to run the load test: ./run_load_test.sh"
    echo ""
}

# Function to show available queries
show_menu() {
    echo "Available Analytics Queries:"
    echo ""
    echo "1.  Initialize/Create all streams"
    echo "2.  Create driver locations stream"
    echo "3.  Create ride requests stream"
    echo "4.  Create ride matches stream"
    echo "5.  Count available drivers"
    echo "6.  List available drivers"
    echo "7.  Ride requests per minute"
    echo "8.  Ride requests by type"
    echo "9.  Matches per minute"
    echo "10. Average arrival time"
    echo "11. List busy drivers"
    echo "12. Recent ride requests (last 5 min)"
    echo "13. Match success rate"
    echo "14. Driver activity"
    echo "15. Open ksqlDB CLI"
    echo "16. Open ksqlDB Web UI"
    echo "0.  Exit"
    echo ""
}

# Interactive mode
if [ "$1" == "" ]; then
    # Initialize streams first
    initialize_streams
    
    while true; do
        show_menu
        read -p "Select a query (0-16): " choice
        
        case $choice in
            1)
                initialize_streams
                ;;
            2)
                execute_query "CREATE STREAM IF NOT EXISTS driver_locations_stream (driver_id VARCHAR, latitude DOUBLE, longitude DOUBLE, status VARCHAR) WITH (KAFKA_TOPIC='driver-locations', VALUE_FORMAT='AVRO', KEY_FORMAT='KAFKA', PARTITIONS=1);"
                ;;
            3)
                execute_query "CREATE STREAM IF NOT EXISTS ride_requests_stream (ride_id VARCHAR, rider_id VARCHAR, latitude DOUBLE, longitude DOUBLE, destination_latitude DOUBLE, destination_longitude DOUBLE, type VARCHAR) WITH (KAFKA_TOPIC='ride-requests', VALUE_FORMAT='AVRO', KEY_FORMAT='KAFKA', PARTITIONS=1);"
                ;;
            4)
                execute_query "CREATE STREAM IF NOT EXISTS ride_matches_stream (match_id VARCHAR, ride_id VARCHAR, rider_id VARCHAR, driver_id VARCHAR, estimated_arrival_time DOUBLE) WITH (KAFKA_TOPIC='ride-matches', VALUE_FORMAT='AVRO', KEY_FORMAT='KAFKA', PARTITIONS=1);"
                ;;
            5)
                execute_query "SELECT COUNT(*) AS available_count FROM driver_locations_stream WHERE status = 'Available' GROUP BY status EMIT CHANGES LIMIT 1;"
                ;;
            6)
                execute_query "SELECT driver_id, LATEST_BY_OFFSET(latitude) AS latitude, LATEST_BY_OFFSET(longitude) AS longitude FROM driver_locations_stream WHERE status = 'Available' GROUP BY driver_id EMIT CHANGES LIMIT 10;"
                ;;
            7)
                execute_query "SELECT TIMESTAMPTOSTRING(WINDOWSTART, 'yyyy-MM-dd HH:mm:ss') AS window_start, COUNT(*) AS request_count FROM ride_requests_stream WINDOW TUMBLING (SIZE 60 SECONDS) GROUP BY WINDOWSTART EMIT CHANGES LIMIT 5;"
                ;;
            8)
                execute_query "SELECT type, COUNT(*) AS request_count FROM ride_requests_stream GROUP BY type EMIT CHANGES LIMIT 10;"
                ;;
            9)
                execute_query "SELECT TIMESTAMPTOSTRING(WINDOWSTART, 'yyyy-MM-dd HH:mm:ss') AS window_start, COUNT(*) AS match_count FROM ride_matches_stream WINDOW TUMBLING (SIZE 60 SECONDS) GROUP BY WINDOWSTART EMIT CHANGES LIMIT 5;"
                ;;
            10)
                execute_query "SELECT AVG(estimated_arrival_time) AS avg_arrival_time_minutes, COUNT(*) AS total_matches FROM ride_matches_stream EMIT CHANGES LIMIT 1;"
                ;;
            11)
                execute_query "SELECT driver_id, LATEST_BY_OFFSET(latitude) AS latitude, LATEST_BY_OFFSET(longitude) AS longitude FROM driver_locations_stream WHERE status = 'Busy' GROUP BY driver_id EMIT CHANGES LIMIT 10;"
                ;;
            12)
                execute_query "SELECT ride_id, rider_id, latitude, longitude, type FROM ride_requests_stream WHERE ROWTIME >= UNIX_TIMESTAMP() - 300000 EMIT CHANGES LIMIT 10;"
                ;;
            13)
                echo "Note: Simplified view - showing Match counts vs Request counts separately (Success Rate approximation requires complex joins)"
                execute_query "
                SELECT 'Requests' as type, count(*) as count FROM ride_requests_stream WINDOW TUMBLING (SIZE 1 MINUTES) GROUP BY WINDOWSTART EMIT CHANGES LIMIT 1;
                "
                execute_query "
                SELECT 'Matches' as type, count(*) as count FROM ride_matches_stream WINDOW TUMBLING (SIZE 1 MINUTES) GROUP BY WINDOWSTART EMIT CHANGES LIMIT 1;
                "
                ;;
            14)
                execute_query "SELECT driver_id, COUNT(*) AS location_updates, LATEST_BY_OFFSET(status) AS current_status FROM driver_locations_stream GROUP BY driver_id EMIT CHANGES LIMIT 10;"
                ;;
            15)
                echo "Opening ksqlDB CLI..."
                docker exec -it ksqldb-cli ksql http://ksqldb-server:8088
                ;;
            16)
                echo "Opening ksqlDB Web UI..."
                echo "ksqlDB REST API: http://localhost:8088"
                echo "ksqlDB CLI: docker exec -it ksqldb-cli ksql http://ksqldb-server:8088"
                xdg-open "http://localhost:8088" 2>/dev/null || echo "Please open http://localhost:8088 in your browser"
                ;;
            0)
                echo "Exiting..."
                exit 0
                ;;
            *)
                echo "Invalid choice. Please try again."
                ;;
        esac
        
        echo ""
        read -p "Press Enter to continue..."
    done
else
    # Non-interactive mode - execute specific query
    execute_query "$1"
fi

