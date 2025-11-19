import uuid
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from common.producer import RideSharingProducer
from common import config
from confluent_kafka.serialization import StringSerializer

app = FastAPI()

# Initialize Producer
producer = RideSharingProducer(
    schema_name="ride_request",
    topic=config.TOPIC_RIDE_REQUESTS,
    key_serializer=StringSerializer('utf_8')
)

class RideRequest(BaseModel):
    rider_id: str
    latitude: float
    longitude: float
    destination_latitude: float
    destination_longitude: float
    type: str = "Pool"

@app.post("/request-ride")
async def request_ride(request: RideRequest):
    try:
        ride_id = str(uuid.uuid4())
        
        value = {
            "ride_id": ride_id,
            "rider_id": request.rider_id,
            "latitude": request.latitude,
            "longitude": request.longitude,
            "destination_latitude": request.destination_latitude,
            "destination_longitude": request.destination_longitude,
            "type": request.type
        }
        
        producer.produce(data=value, key=ride_id)
        producer.flush()
        
        return {"status": "success", "ride_id": ride_id}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

