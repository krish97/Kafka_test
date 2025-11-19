import os

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
SCHEMA_REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8081")

TOPIC_RIDE_REQUESTS = "ride-requests"
TOPIC_DRIVER_LOCATIONS = "driver-locations"
TOPIC_RIDE_MATCHES = "ride-matches"
