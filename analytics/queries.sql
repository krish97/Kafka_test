-- ksqlDB Analytics Queries for Ride-Sharing Platform
-- Run these queries in ksqlDB CLI or REST API

-- ============================================
-- 1. CREATE STREAMS FROM KAFKA TOPICS
-- ============================================

-- Create stream for driver locations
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

-- Create stream for ride requests
CREATE STREAM ride_requests_stream (
    ride_id VARCHAR,
    rider_id VARCHAR,
    latitude DOUBLE,
    longitude DOUBLE,
    destination_latitude DOUBLE,
    destination_longitude DOUBLE,
    type VARCHAR
) WITH (
    KAFKA_TOPIC='ride-requests',
    VALUE_FORMAT='AVRO',
    KEY_FORMAT='KAFKA'
);

-- Create stream for ride matches
CREATE STREAM ride_matches_stream (
    match_id VARCHAR,
    ride_id VARCHAR,
    rider_id VARCHAR,
    driver_id VARCHAR,
    estimated_arrival_time DOUBLE
) WITH (
    KAFKA_TOPIC='ride-matches',
    VALUE_FORMAT='AVRO',
    KEY_FORMAT='KAFKA'
);

-- ============================================
-- 2. ANALYTICS QUERIES
-- ============================================

-- Query 1: Count of available drivers (real-time)
CREATE TABLE available_drivers_count AS
SELECT 
    COUNT(*) AS available_count
FROM driver_locations_stream
WHERE status = 'Available'
GROUP BY status;

-- Query 2: Current available drivers with locations
CREATE TABLE available_drivers AS
SELECT 
    driver_id,
    LATEST_BY_OFFSET(latitude) AS latitude,
    LATEST_BY_OFFSET(longitude) AS longitude,
    LATEST_BY_OFFSET(status) AS status
FROM driver_locations_stream
WHERE status = 'Available'
GROUP BY driver_id;

-- Query 3: Total ride requests per minute
CREATE TABLE ride_requests_per_minute AS
SELECT 
    TIMESTAMPTOSTRING(WINDOWSTART, 'yyyy-MM-dd HH:mm:ss') AS window_start,
    COUNT(*) AS request_count
FROM ride_requests_stream
WINDOW TUMBLING (SIZE 60 SECONDS)
GROUP BY WINDOWSTART;

-- Query 4: Ride requests by type (Pool, Standard, Premium)
CREATE TABLE ride_requests_by_type AS
SELECT 
    type,
    COUNT(*) AS request_count
FROM ride_requests_stream
GROUP BY type;

-- Query 5: Successful matches per minute
CREATE TABLE matches_per_minute AS
SELECT 
    TIMESTAMPTOSTRING(WINDOWSTART, 'yyyy-MM-dd HH:mm:ss') AS window_start,
    COUNT(*) AS match_count
FROM ride_matches_stream
WINDOW TUMBLING (SIZE 60 SECONDS)
GROUP BY WINDOWSTART;

-- Query 6: Average estimated arrival time
CREATE TABLE avg_arrival_time AS
SELECT 
    AVG(estimated_arrival_time) AS avg_arrival_time_minutes,
    COUNT(*) AS total_matches
FROM ride_matches_stream;

-- Query 7: Active rides (drivers that are busy)
CREATE TABLE busy_drivers AS
SELECT 
    driver_id,
    LATEST_BY_OFFSET(latitude) AS latitude,
    LATEST_BY_OFFSET(longitude) AS longitude
FROM driver_locations_stream
WHERE status = 'Busy'
GROUP BY driver_id;

-- Query 8: Ride requests in last 5 minutes
CREATE TABLE recent_ride_requests AS
SELECT 
    ride_id,
    rider_id,
    latitude,
    longitude,
    type,
    TIMESTAMPTOSTRING(ROWTIME, 'yyyy-MM-dd HH:mm:ss') AS request_time
FROM ride_requests_stream
WHERE ROWTIME >= UNIX_TIMESTAMP() - 300000;  -- 5 minutes ago

-- Query 9: Match success rate (matches vs requests)
CREATE TABLE match_success_rate AS
SELECT 
    (SELECT COUNT(*) FROM ride_matches_stream) AS total_matches,
    (SELECT COUNT(*) FROM ride_requests_stream) AS total_requests,
    CAST((SELECT COUNT(*) FROM ride_matches_stream) AS DOUBLE) / 
    CAST((SELECT COUNT(*) FROM ride_requests_stream) AS DOUBLE) * 100 AS success_rate_percent;

-- Query 10: Driver activity (most active drivers)
CREATE TABLE driver_activity AS
SELECT 
    driver_id,
    COUNT(*) AS location_updates,
    LATEST_BY_OFFSET(status) AS current_status
FROM driver_locations_stream
GROUP BY driver_id;

-- ============================================
-- 3. PULL QUERIES (One-time queries)
-- ============================================

-- Get current count of available drivers
-- SELECT * FROM available_drivers_count;

-- Get all available drivers
-- SELECT * FROM available_drivers;

-- Get ride requests in the last minute
-- SELECT * FROM ride_requests_per_minute WHERE ROWTIME >= UNIX_TIMESTAMP() - 60000;

-- Get recent matches
-- SELECT * FROM matches_per_minute WHERE ROWTIME >= UNIX_TIMESTAMP() - 60000;

-- ============================================
-- 4. PUSH QUERIES (Continuous queries)
-- ============================================

-- Monitor new ride requests in real-time
-- SELECT ride_id, rider_id, latitude, longitude, type 
-- FROM ride_requests_stream 
-- EMIT CHANGES;

-- Monitor new matches in real-time
-- SELECT match_id, ride_id, driver_id, estimated_arrival_time 
-- FROM ride_matches_stream 
-- EMIT CHANGES;

-- Monitor driver status changes
-- SELECT driver_id, status, latitude, longitude 
-- FROM driver_locations_stream 
-- EMIT CHANGES;

