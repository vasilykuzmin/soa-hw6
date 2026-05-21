from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
import sys
import signal
import logging
import os
import traceback
import datetime
import json
from google.protobuf.json_format import Parse, ParseDict

from event_consumer import EventConsumer
from warehouse_events_pb2 import WarehouseEvent

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

CASSANDRA_ADDRESS = os.getenv("CASSANDRA_ADDRESS", "cassandra")
CASSANDRA_PORT = int(os.getenv("CASSANDRA_PORT", "9042"))
CASSANDRA_KEYSPACE = os.getenv('CASSANDRA_KEYSPACE', 'warehouse')

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9093")
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'warehouse-events')
KAFKA_GROUP_ID = os.getenv('KAFKA_GROUP_ID', 'warehouse-state-consumer')
KAFKA_DLQ_TOPIC = os.getenv('KAFKA_DLQ_TOPIC', 'warehouse-events-dlq')

conf = {
    'bootstrap.servers': KAFKA_BROKER,
    'group.id': KAFKA_GROUP_ID,
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False,
    'session.timeout.ms': 6000,
}

producer_conf = {
    'bootstrap.servers': KAFKA_BROKER,
    'acks': 'all',
    'retries': 3,
    'retry.backoff.ms': 500,
    'request.timeout.ms': 5000,
}

running = True

def signal_handler(sig, frame):
    global running
    logger.info("Shutting down consumer...")
    running = False

def main():
    logger.info(f"Starting")

    event_consumer = EventConsumer(CASSANDRA_ADDRESS, CASSANDRA_PORT, CASSANDRA_KEYSPACE)
    event_producer = Producer(producer_conf)

    consumer = Consumer(conf)
    consumer.subscribe([KAFKA_TOPIC])

    logger.info(f"Consuming from topic '{KAFKA_TOPIC}' ...")

    try:
        while running:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    logger.debug(f"Reached end of partition {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")
                else:
                    raise KafkaException(msg.error())
            else:
                try:
                    raw_event = msg.value().decode('utf-8')
                    event = Parse(raw_event, WarehouseEvent())
                    event_consumer.consume(event)
                except Exception as e:
                    broken_event = {
                        'event': raw_event,
                        'err': str(e),
                        'stacktrace': traceback.format_exc(),
                        'kafka_partition': msg.partition(),
                        'kafka_offset': msg.offset(),
                        'timestamp': datetime.datetime.now().isoformat(),
                    }

                    logger.error(f'Error processing event: {broken_event}')
                    event_producer.produce(KAFKA_DLQ_TOPIC, value=json.dumps(broken_event))
                    event_producer.flush()

                consumer.commit(message=msg, asynchronous=False)

    except KeyboardInterrupt:
        logger.info("Interrupted by user")
    except KafkaException as e:
        logger.error(f"Kafka error: {e}")
        sys.exit(1)
    finally:
        consumer.close()
        logger.info("Consumer closed")

if __name__ == "__main__":
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    main()
