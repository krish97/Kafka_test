import time
import uuid
import random
import multiprocessing
from common import config
from common.producer import RideSharingProducer
from confluent_kafka.serialization import StringSerializer

# Configuration
TOTAL_MESSAGES = 1_000_000
NUM_PROCESSES = 4  # Adjust based on CPU cores
BATCH_SIZE = 1000

def producer_worker(count, worker_id):
    """
    Worker function to produce a subset of messages.
    """
    # Initialize producer per process (important for confluent-kafka)
    driver_producer = RideSharingProducer(
        schema_name="driver_location",
        topic=config.TOPIC_DRIVER_LOCATIONS,
        key_serializer=StringSerializer('utf_8')
    )
    
    rider_producer = RideSharingProducer(
        schema_name="ride_request",
        topic=config.TOPIC_RIDE_REQUESTS,
        key_serializer=StringSerializer('utf_8')
    )

    print(f"Worker {worker_id} starting to produce {count} messages...")
    
    start_time = time.time()
    
    for i in range(count):
        # Simulate Driver Location (80% of traffic)
        if i % 10 < 8:
            driver_id = f"driver-{random.randint(1, 1000)}"
            driver_data = {
                "driver_id": driver_id,
                "latitude": 40.7128 + random.uniform(-0.01, 0.01),
                "longitude": -74.0060 + random.uniform(-0.01, 0.01),
                "status": random.choice(["Available", "Busy"])
            }
            driver_producer.produce(data=driver_data, key=driver_id)
            
        # Simulate Ride Request (20% of traffic)
        else:
            ride_id = str(uuid.uuid4())
            request_data = {
                "ride_id": ride_id,
                "rider_id": f"rider-{random.randint(1, 10000)}",
                "latitude": 40.7128 + random.uniform(-0.01, 0.01),
                "longitude": -74.0060 + random.uniform(-0.01, 0.01),
                "destination_latitude": 40.7580 + random.uniform(-0.01, 0.01),
                "destination_longitude": -73.9855 + random.uniform(-0.01, 0.01),
                "type": random.choice(["Pool", "Standard", "Premium"])
            }
            rider_producer.produce(data=request_data, key=ride_id)
        
        if i % BATCH_SIZE == 0:
            driver_producer.producer.poll(0)
            rider_producer.producer.poll(0)

    # Flush remaining
    driver_producer.flush()
    rider_producer.flush()
    
    duration = time.time() - start_time
    print(f"Worker {worker_id} finished. Rate: {count/duration:.2f} msgs/sec")

def run_load_test():
    print(f"Starting Load Test: {TOTAL_MESSAGES} messages using {NUM_PROCESSES} processes.")
    
    messages_per_worker = TOTAL_MESSAGES // NUM_PROCESSES
    processes = []
    
    start_time = time.time()
    
    for i in range(NUM_PROCESSES):
        p = multiprocessing.Process(
            target=producer_worker, 
            args=(messages_per_worker, i)
        )
        processes.append(p)
        p.start()
        
    for p in processes:
        p.join()
        
    total_duration = time.time() - start_time
    print(f"\nTotal Load Test Duration: {total_duration:.2f} seconds")
    print(f"Overall Throughput: {TOTAL_MESSAGES/total_duration:.2f} msgs/sec")

if __name__ == "__main__":
    run_load_test()

