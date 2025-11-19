from confluent_kafka import DeserializingConsumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from common import config, utils

class RideSharingConsumer:
    def __init__(self, schema_name, topic, group_id, key_deserializer=None):
        self.topic = topic
        
        schema_registry_conf = {'url': config.SCHEMA_REGISTRY_URL}
        schema_registry_client = SchemaRegistryClient(schema_registry_conf)
        
        schema_str = utils.load_schema(schema_name)
        avro_deserializer = AvroDeserializer(schema_registry_client, schema_str)

        consumer_conf = {
            'bootstrap.servers': config.KAFKA_BOOTSTRAP_SERVERS,
            'key.deserializer': key_deserializer,
            'value.deserializer': avro_deserializer,
            'group.id': group_id,
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': True
        }

        self.consumer = DeserializingConsumer(consumer_conf)
        self.consumer.subscribe([topic])

    def consume(self, timeout=1.0):
        try:
            msg = self.consumer.poll(timeout)
            if msg is None:
                return None
            if msg.error():
                print(f"Consumer error: {msg.error()}")
                return None
            return msg
        except Exception as e:
            print(f"Error consuming message: {e}")
            return None

    def close(self):
        self.consumer.close()

