import json
import logging
from confluent_kafka import Producer
from google.protobuf.json_format import MessageToDict
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

class KafkaProducer:
    def __init__(self, bootstrap_servers: str, topic: str):
        self.topic = topic
        conf = {
            'bootstrap.servers': bootstrap_servers,
            'acks': 'all',
            'retries': 3,
            'retry.backoff.ms': 500,
            'request.timeout.ms': 5000,
        }
        self.producer = Producer(conf)

    def send_event(self, key: int, event):
        event_dict = MessageToDict(event, preserving_proto_field_name=True, always_print_fields_with_no_presence=True)
        value_json = json.dumps(event_dict, ensure_ascii=False)
        value_bytes = value_json.encode('utf-8')

        try:
            self.producer.produce(self.topic, key=str(key), value=value_bytes)
            self.producer.flush()
            logger.info(f"Event sent: key={key}, type={event.event_type}")
        except Exception as e:
            logger.error(f"Failed to send: {e}")
            raise
        return None
