from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from common import config, utils

class RideSharingProducer:
    def __init__(self, schema_name, topic, key_serializer=None):
        self.topic = topic
        
        schema_registry_conf = {'url': config.SCHEMA_REGISTRY_URL}
        schema_registry_client = SchemaRegistryClient(schema_registry_conf)
        
        schema_str = utils.load_schema(schema_name)
        avro_serializer = AvroSerializer(schema_registry_client, schema_str)

        producer_conf = {
            'bootstrap.servers': config.KAFKA_BOOTSTRAP_SERVERS,
            'value.serializer': avro_serializer,
            'key.serializer': key_serializer,
            'enable.idempotence': True,
            'acks': 'all',
            'retries': 5,
            'max.in.flight.requests.per.connection': 5
        }

        self.producer = SerializingProducer(producer_conf)

    def delivery_report(self, err, msg):
        if err is not None:
            print(f"Delivery failed for record {msg.key()}: {err}")
        else:
            print(f"Record {msg.key()} produced to {msg.topic()} [{msg.partition()}] @ {msg.offset()}")

    def produce(self, data, key=None):
        self.producer.produce(
            topic=self.topic, 
            key=key, 
            value=data, 
            on_delivery=self.delivery_report
        )
        self.producer.poll(0)

    def flush(self):
        self.producer.flush()

