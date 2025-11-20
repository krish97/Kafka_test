import faust
import logging
import uuid
from common import config, utils
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import StringSerializer, StringDeserializer, MessageField, SerializationContext

# Setup Logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Schema Registry Setup
schema_registry_conf = {'url': config.SCHEMA_REGISTRY_URL}
schema_registry_client = SchemaRegistryClient(schema_registry_conf)

# Deserializers
ride_request_schema = utils.load_schema("ride_request")
ride_request_deserializer = AvroDeserializer(schema_registry_client, ride_request_schema)

driver_location_schema = utils.load_schema("driver_location")
driver_location_deserializer = AvroDeserializer(schema_registry_client, driver_location_schema)

# Serializers (for producing matches)
ride_match_schema = utils.load_schema("ride_match")
ride_match_serializer = AvroSerializer(schema_registry_client, ride_match_schema)
string_serializer = StringSerializer('utf_8')

# Helper to deserialize manually (since Faust's codec system is complex with Confluent SR)
def deserialize_avro(bytes_data, deserializer):
    if bytes_data is None:
        return None
    # Confluent Avro wire format has a 5-byte header. 
    # The deserializer expects the full byte array including header.
    try:
        return deserializer(bytes_data, None)
    except Exception as e:
        logger.error(f"Deserialization error: {e}")
        return None

# Faust App
app = faust.App(
    'matching-engine',
    broker=f'kafka://{config.KAFKA_BOOTSTRAP_SERVERS}',
    store='memory://',
)

# Topics
# We use raw bytes (value_type=bytes) and deserialize manually
ride_requests_topic = app.topic(config.TOPIC_RIDE_REQUESTS, value_type=bytes)
driver_locations_topic = app.topic(config.TOPIC_DRIVER_LOCATIONS, value_type=bytes)
ride_matches_topic = app.topic(config.TOPIC_RIDE_MATCHES, value_type=bytes)

# Table to store driver state
# Key: Driver ID (str), Value: Driver Data (dict)
drivers_table = app.Table('drivers-table', default=dict)

@app.agent(driver_locations_topic)
async def process_drivers(locations):
    async for key_bytes, value_bytes in locations.items():
        # Key is usually bytes too if not specified
        driver_id = key_bytes.decode('utf-8') if isinstance(key_bytes, bytes) else str(key_bytes)
        
        driver_data = deserialize_avro(value_bytes, driver_location_deserializer)
        
        if driver_data:
            # Update table
            drivers_table[driver_id] = driver_data
            logger.info(f"Updated driver {driver_id}: {driver_data['status']}")

@app.agent(ride_requests_topic)
async def match_rides(requests):
    async for key_bytes, req_bytes in requests.items():
        ride_req = deserialize_avro(req_bytes, ride_request_deserializer)
        
        if not ride_req:
            continue
            
        logger.info(f"Processing request for ride {ride_req.get('ride_id')}")
        
        # Simple Greedy Matching: Find first available driver
        # In production, use a geospatial index (e.g. R-tree, Geohash)
        matched_driver = None
        
        for driver_id, driver in drivers_table.items():
            if driver.get('status') == 'Available':
                # Calculate distance (simplified euclidean for MVP)
                # dist = sqrt((lat1-lat2)^2 + (lon1-lon2)^2)
                dist = ((ride_req['latitude'] - driver['latitude'])**2 + 
                        (ride_req['longitude'] - driver['longitude'])**2)**0.5
                
                # Simplified: Just pick the first one within a range or just the first one
                matched_driver = driver
                break
        
        if matched_driver:
            match_id = str(uuid.uuid4())
            match_data = {
                "match_id": match_id,
                "ride_id": ride_req['ride_id'],
                "rider_id": ride_req['rider_id'],
                "driver_id": matched_driver['driver_id'],
                "estimated_arrival_time": 5.0 # Mock value
            }
            
            # Produce match
            # Note: Faust's send() usually expects the topic's value_type.
            # We need to serialize before sending since our topic is bytes.
            
            try:
                match_bytes = ride_match_serializer(match_data, SerializationContext(config.TOPIC_RIDE_MATCHES, MessageField.VALUE))
                match_key_bytes = string_serializer(match_id)
                
                await ride_matches_topic.send(key=match_key_bytes, value=match_bytes)
                
                # Mark driver as Busy
                matched_driver['status'] = 'Busy'
                drivers_table[matched_driver['driver_id']] = matched_driver
                
                logger.info(f"Matched Ride {ride_req['ride_id']} with Driver {matched_driver['driver_id']}")
            except Exception as e:
                logger.error(f"Error producing match: {e}")
        else:
            logger.warning(f"No drivers available for ride {ride_req['ride_id']}")


