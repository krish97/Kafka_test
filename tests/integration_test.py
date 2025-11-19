import time
import uuid
import subprocess
import sys
import os
import logging
from common import config
from common.producer import RideSharingProducer
from common.consumer import RideSharingConsumer
from confluent_kafka.serialization import StringSerializer, StringDeserializer

# Setup Logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("IntegrationTest")

def test_end_to_end_flow():
    # 1. Start Matching Engine (Faust Worker)
    logger.info("Starting Matching Engine...")
    # Ensure we can import services.matching.app
    env = os.environ.copy()
    env["PYTHONPATH"] = os.getcwd()
    
    # We run faust worker in background
    # Note: We assume Kafka is running.
    matching_process = subprocess.Popen(
        [sys.executable, "-m", "faust", "-A", "services.matching.app", "worker", "-l", "info"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=env
    )
    
    try:
        # Give it a moment to start up and connect to Kafka
        time.sleep(10) 
        
        # 2. Produce Driver Location
        logger.info("Producing Driver Location...")
        driver_producer = RideSharingProducer(
            schema_name="driver_location",
            topic=config.TOPIC_DRIVER_LOCATIONS,
            key_serializer=StringSerializer('utf_8')
        )
        
        driver_id = f"driver-{uuid.uuid4()}"
        driver_data = {
            "driver_id": driver_id,
            "latitude": 40.7128,
            "longitude": -74.0060,
            "status": "Available"
        }
        driver_producer.produce(data=driver_data, key=driver_id)
        driver_producer.flush()
        
        # Give time for Faust to process the driver update
        time.sleep(2)
        
        # 3. Produce Ride Request
        logger.info("Producing Ride Request...")
        rider_producer = RideSharingProducer(
            schema_name="ride_request",
            topic=config.TOPIC_RIDE_REQUESTS,
            key_serializer=StringSerializer('utf_8')
        )
        
        ride_id = f"ride-{uuid.uuid4()}"
        rider_id = f"rider-{uuid.uuid4()}"
        request_data = {
            "ride_id": ride_id,
            "rider_id": rider_id,
            "latitude": 40.7130, # Very close to driver
            "longitude": -74.0062,
            "destination_latitude": 40.7580,
            "destination_longitude": -73.9855,
            "type": "Premium"
        }
        rider_producer.produce(data=request_data, key=ride_id)
        rider_producer.flush()
        
        # 4. Consume Ride Match
        logger.info("Waiting for Ride Match...")
        consumer = RideSharingConsumer(
            schema_name="ride_match",
            topic=config.TOPIC_RIDE_MATCHES,
            group_id="integration-test-group",
            key_deserializer=StringDeserializer('utf_8')
        )
        
        start_time = time.time()
        match_found = False
        while time.time() - start_time < 30: # Wait up to 30 seconds
            msg = consumer.consume(timeout=1.0)
            if msg:
                value = msg.value()
                logger.info(f"Received Match: {value}")
                
                if value['ride_id'] == ride_id:
                    assert value['driver_id'] == driver_id, "Matched driver should be the one we created"
                    match_found = True
                    break
        
        consumer.close()
        
        if match_found:
            logger.info("TEST PASSED: Ride Match successful!")
        else:
            logger.error("TEST FAILED: No match received.")
            sys.exit(1)

    finally:
        logger.info("Stopping Matching Engine...")
        matching_process.terminate()
        stdout, stderr = matching_process.communicate()
        # Uncomment to debug Faust logs
        # print(stderr.decode())

if __name__ == "__main__":
    test_end_to_end_flow()

