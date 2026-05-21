import asyncio
import logging
import re
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException, Request
from google.protobuf.json_format import ParseDict, ParseError
from warehouse_events_pb2 import WarehouseEvent
from producer import KafkaProducer
from generator import EventGenerator
from dotenv import load_dotenv
import os

load_dotenv()

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9093")
TOPIC = os.getenv("KAFKA_TOPIC", "warehouse-events")
SYNTHETIC_MODE = os.getenv("SYNTHETIC_MODE", "false").lower() == "true"

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

producer = None
generator = None
generator_task = None

@asynccontextmanager
async def lifespan(app: FastAPI):
    global producer, generator, generator_task
    producer = KafkaProducer(bootstrap_servers=KAFKA_BROKER, topic=TOPIC)
    logger.info("Kafka producer initialized")

    if SYNTHETIC_MODE:
        generator = EventGenerator(producer)
        logger.info("Synthetic event generator started")
        generator.run()
        logger.info("Synthetic event generator stopped")

    yield

    logger.info("Shutdown complete")

app = FastAPI(lifespan=lifespan)

@app.post("/event")
async def accept_event(request: Request):
    try:
        body = await request.json()
        event = ParseDict(body, WarehouseEvent())
    except ParseError as e:
        raise HTTPException(status_code=400, detail=f"Invalid event schema: {str(e)}")
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Invalid JSON: {str(e)}")

    try:
        result = producer.send_event(key=event.event_id, event=event)
        return {"status": "ok", "event_id": event.event_id}
    except Exception as e:
        logger.error(f"Failed to send event: {e}")
        raise HTTPException(status_code=500, detail="Kafka producer error")

@app.get("/health")
def health():
    return {"status": "alive"}
