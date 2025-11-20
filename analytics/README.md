# Analytics with ksqlDB

This directory contains SQL queries and tools for running analytics on the Kafka ride-sharing platform using ksqlDB.

## What is ksqlDB?

ksqlDB is a database for building stream processing applications on top of Apache Kafka. It provides a SQL-like interface to query and transform data in Kafka topics in real-time.

## Prerequisites

1. Kafka infrastructure must be running (via `./start.sh` or `docker-compose up -d`)
2. ksqlDB server should be running (included in docker-compose.yml)

## Quick Start

### Option 1: Python Analytics Client (Recommended)

Run the Python-based analytics client:

```bash
poetry run python analytics/analytics_client.py
```

Or run a specific query:
```bash
poetry run python analytics/analytics_client.py "SELECT COUNT(*) FROM driver_locations_stream WHERE status = 'Available'"
```

### Option 2: Interactive Analytics Script

Run the interactive analytics script:

```bash
./analytics/run_analytics.sh
```

This provides a menu-driven interface to run common analytics queries.

### Option 2: ksqlDB CLI

Connect to ksqlDB CLI:

```bash
docker exec -it ksqldb-cli ksql http://ksqldb-server:8088
```

Then run queries from `queries.sql`:

```sql
-- Create streams
CREATE STREAM driver_locations_stream (
    driver_id VARCHAR,
    latitude DOUBLE,
    longitude DOUBLE,
    status VARCHAR
) WITH (
    KAFKA_TOPIC='driver-locations',
    VALUE_FORMAT='AVRO',
    KEY_FORMAT='KAFKA'
);

-- Query available drivers
SELECT driver_id, latitude, longitude 
FROM driver_locations_stream 
WHERE status = 'Available' 
EMIT CHANGES;
```

### Option 3: ksqlDB REST API

Use curl or any HTTP client:

```bash
curl -X POST http://localhost:8088/ksql \
  -H "Content-Type: application/vnd.ksql.v1+json; charset=utf-8" \
  -d '{
    "ksql": "SELECT * FROM driver_locations_stream WHERE status = '\''Available'\'' EMIT CHANGES LIMIT 10;",
    "streamsProperties": {}
  }'
```

## Common Analytics Queries

### 1. Count Available Drivers

```sql
SELECT COUNT(*) AS available_count
FROM driver_locations_stream
WHERE status = 'Available'
GROUP BY status
EMIT CHANGES;
```

### 2. List Available Drivers with Locations

```sql
SELECT 
    driver_id,
    LATEST_BY_OFFSET(latitude) AS latitude,
    LATEST_BY_OFFSET(longitude) AS longitude
FROM driver_locations_stream
WHERE status = 'Available'
GROUP BY driver_id
EMIT CHANGES;
```

### 3. Ride Requests Per Minute

```sql
SELECT 
    TIMESTAMPTOSTRING(WINDOWSTART, 'yyyy-MM-dd HH:mm:ss') AS window_start,
    COUNT(*) AS request_count
FROM ride_requests_stream
WINDOW TUMBLING (SIZE 60 SECONDS)
GROUP BY WINDOWSTART
EMIT CHANGES;
```

### 4. Ride Requests by Type

```sql
SELECT 
    type,
    COUNT(*) AS request_count
FROM ride_requests_stream
GROUP BY type
EMIT CHANGES;
```

### 5. Successful Matches Per Minute

```sql
SELECT 
    TIMESTAMPTOSTRING(WINDOWSTART, 'yyyy-MM-dd HH:mm:ss') AS window_start,
    COUNT(*) AS match_count
FROM ride_matches_stream
WINDOW TUMBLING (SIZE 60 SECONDS)
GROUP BY WINDOWSTART
EMIT CHANGES;
```

### 6. Average Estimated Arrival Time

```sql
SELECT 
    AVG(estimated_arrival_time) AS avg_arrival_time_minutes,
    COUNT(*) AS total_matches
FROM ride_matches_stream
EMIT CHANGES;
```

### 7. Busy Drivers

```sql
SELECT 
    driver_id,
    LATEST_BY_OFFSET(latitude) AS latitude,
    LATEST_BY_OFFSET(longitude) AS longitude
FROM driver_locations_stream
WHERE status = 'Busy'
GROUP BY driver_id
EMIT CHANGES;
```

### 8. Recent Ride Requests (Last 5 Minutes)

```sql
SELECT 
    ride_id,
    rider_id,
    latitude,
    longitude,
    type,
    TIMESTAMPTOSTRING(ROWTIME, 'yyyy-MM-dd HH:mm:ss') AS request_time
FROM ride_requests_stream
WHERE ROWTIME >= UNIX_TIMESTAMP() - 300000
EMIT CHANGES;
```

## Creating Persistent Queries (Tables)

For aggregations that you want to query repeatedly:

```sql
-- Create a table of available drivers
CREATE TABLE available_drivers AS
SELECT 
    driver_id,
    LATEST_BY_OFFSET(latitude) AS latitude,
    LATEST_BY_OFFSET(longitude) AS longitude,
    LATEST_BY_OFFSET(status) AS status
FROM driver_locations_stream
WHERE status = 'Available'
GROUP BY driver_id;

-- Query the table
SELECT * FROM available_drivers;
```

## Monitoring Real-Time Streams

To monitor streams in real-time, use `EMIT CHANGES`:

```sql
-- Monitor new ride requests
SELECT ride_id, rider_id, latitude, longitude, type 
FROM ride_requests_stream 
EMIT CHANGES;

-- Monitor new matches
SELECT match_id, ride_id, driver_id, estimated_arrival_time 
FROM ride_matches_stream 
EMIT CHANGES;

-- Monitor driver status changes
SELECT driver_id, status, latitude, longitude 
FROM driver_locations_stream 
EMIT CHANGES;
```

## Useful ksqlDB Commands

```sql
-- List all streams
SHOW STREAMS;

-- List all tables
SHOW TABLES;

-- Describe a stream
DESCRIBE driver_locations_stream;

-- Drop a stream
DROP STREAM IF EXISTS driver_locations_stream;

-- List running queries
SHOW QUERIES;

-- Terminate a query
TERMINATE <query_id>;
```

## Troubleshooting

1. **Stream not found**: Make sure you've created the stream first using the CREATE STREAM command
2. **No data**: Ensure data is being produced to Kafka topics (run load test or use APIs)
3. **Schema errors**: Verify Schema Registry is running and schemas are registered
4. **Connection errors**: Check that ksqlDB server is running: `docker ps | grep ksqldb`

## Resources

- [ksqlDB Documentation](https://docs.ksqldb.io/)
- [ksqlDB SQL Reference](https://docs.ksqldb.io/en/latest/developer-guide/ksqldb-reference/)
- [ksqlDB Tutorial](https://ksqldb.io/tutorials.html)

