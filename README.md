# Kafka Ride-Sharing Platform

A ride-sharing platform MVP built with Kafka, FastAPI, and Faust for real-time ride matching.

## Architecture

- **Rider Service** (FastAPI): Accepts ride requests from riders
- **Driver Service** (FastAPI): Accepts driver location updates
- **Matching Service** (Faust): Stream processing engine that matches rides with available drivers
- **Kafka Infrastructure**: Zookeeper, Kafka Broker, Schema Registry, and Kafka UI

## Prerequisites

- Docker and Docker Compose
- Python 3.9+
- Poetry (optional, can use pip/venv)

## Quick Start

### Option 1: Using the startup script (Recommended)

1. Make scripts executable:
   ```bash
   chmod +x start.sh stop.sh
   ```

2. Start all services:
   ```bash
   ./start.sh
   ```

3. Stop all services:
   ```bash
   ./stop.sh
   ```

### Option 2: Manual startup

1. **Start Kafka Infrastructure:**
   ```bash
   docker-compose up -d
   ```

2. **Install Dependencies:**

   With Poetry:
   ```bash
   poetry install
   ```

   Or with pip:
   ```bash
   python3 -m venv venv
   source venv/bin/activate
   pip install fastapi uvicorn confluent-kafka[avro,schema-registry] faust-streaming requests avro
   ```

3. **Start Services:**

   Matching Service (in one terminal):
   ```bash
   poetry run faust -A services.matching.app worker --loglevel info
   # or without poetry:
   faust -A services.matching.app worker --loglevel info
   ```

   Rider Service (in another terminal):
   ```bash
   poetry run uvicorn services.rider.main:app --host 0.0.0.0 --port 8001
   # or without poetry:
   uvicorn services.rider.main:app --host 0.0.0.0 --port 8001
   ```

   Driver Service (in another terminal):
   ```bash
   poetry run uvicorn services.driver.main:app --host 0.0.0.0 --port 8002
   # or without poetry:
   uvicorn services.driver.main:app --host 0.0.0.0 --port 8002
   ```

## Service Endpoints

- **Rider API**: http://localhost:8001
  - POST `/request-ride` - Request a ride
- **Driver API**: http://localhost:8002
  - POST `/update-location` - Update driver location
- **Kafka UI**: http://localhost:8080
- **Schema Registry**: http://localhost:8081
- **ksqlDB Server**: http://localhost:8088
  - REST API for SQL queries on Kafka topics

## Usage Examples

### Update Driver Location
```bash
curl -X POST http://localhost:8002/update-location \
  -H "Content-Type: application/json" \
  -d '{
    "driver_id": "driver-1",
    "latitude": 37.7749,
    "longitude": -122.4194,
    "status": "Available"
  }'
```

### Request a Ride
```bash
curl -X POST http://localhost:8001/request-ride \
  -H "Content-Type: application/json" \
  -d '{
    "rider_id": "rider-1",
    "latitude": 37.7849,
    "longitude": -122.4094,
    "destination_latitude": 37.7949,
    "destination_longitude": -122.3994,
    "type": "Pool"
  }'
```

## Topics

- `ride-requests`: Ride requests from riders
- `driver-locations`: Driver location updates
- `ride-matches`: Matched rides with drivers

## Analytics with ksqlDB

Run SQL queries on Kafka topics for real-time analytics:

```bash
# Interactive analytics menu
./analytics/run_analytics.sh

# Or use ksqlDB CLI directly
docker exec -it ksqldb-cli ksql http://ksqldb-server:8088
```

### Example Analytics Queries

- **Count available drivers**: `SELECT COUNT(*) FROM driver_locations_stream WHERE status = 'Available'`
- **Ride requests per minute**: Windowed aggregation of ride requests
- **Match success rate**: Compare matches vs requests
- **Driver activity**: Track driver location updates

See [analytics/README.md](analytics/README.md) for complete documentation and more queries.

## Project Structure

```
.
├── analytics/          # ksqlDB SQL queries and analytics tools
│   ├── queries.sql     # SQL queries for analytics
│   ├── run_analytics.sh # Interactive analytics script
│   └── README.md        # Analytics documentation
├── common/              # Shared utilities and configurations
│   ├── config.py       # Kafka configuration
│   ├── producer.py     # Kafka producer wrapper
│   ├── consumer.py     # Kafka consumer wrapper
│   └── schemas/        # Avro schemas
├── services/
│   ├── rider/          # Rider service (FastAPI)
│   ├── driver/         # Driver service (FastAPI)
│   └── matching/       # Matching service (Faust)
├── tests/              # Integration and load tests
└── docker-compose.yml  # Kafka infrastructure setup
```

## Running Tests

### Load Test

Run the load test to generate high-volume traffic:

```bash
./run_load_test.sh
```

Or manually with Poetry:
```bash
poetry run python tests/load_test.py
```

The load test will:
- Generate 1,000,000 messages using 4 parallel processes
- Simulate driver location updates (80% of traffic)
- Simulate ride requests (20% of traffic)
- Measure throughput and performance metrics

### Integration Test

Run the end-to-end integration test:

```bash
poetry run python tests/integration_test.py
```

This test verifies the complete flow:
1. Starts the matching engine
2. Produces a driver location update
3. Produces a ride request
4. Verifies that a match is created

## Troubleshooting

1. **Docker daemon not running:**
   - Start Docker Desktop or run: `sudo systemctl start docker`

2. **Port already in use:**
   - Check if services are already running: `docker ps`
   - Stop existing services: `docker-compose down`

3. **Schema Registry errors:**
   - Wait a few seconds after starting Docker services for Schema Registry to initialize

4. **Service connection errors:**
   - Ensure Kafka infrastructure is running: `docker ps`
   - Check service logs in the `logs/` directory

5. **ModuleNotFoundError when running tests:**
   - Always use Poetry to run tests: `poetry run python tests/load_test.py`
   - Or use the helper script: `./run_load_test.sh`

