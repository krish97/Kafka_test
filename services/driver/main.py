from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from common.producer import RideSharingProducer
from common import config
from confluent_kafka.serialization import StringSerializer

app = FastAPI()

# Initialize Producer
producer = RideSharingProducer(
    schema_name="driver_location",
    topic=config.TOPIC_DRIVER_LOCATIONS,
    key_serializer=StringSerializer('utf_8')
)

class DriverUpdate(BaseModel):
    driver_id: str
    latitude: float
    longitude: float
    status: str = "Available"

@app.post("/update-location")
async def update_location(update: DriverUpdate):
    try:
        value = {
            "driver_id": update.driver_id,
            "latitude": update.latitude,
            "longitude": update.longitude,
            "status": update.status
        }
        
        # Use driver_id as key to ensure ordering in the same partition
        producer.produce(data=value, key=update.driver_id)
        producer.flush()
        
        return {"status": "success", "driver_id": update.driver_id}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

