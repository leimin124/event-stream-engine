import asyncio
import time
import uuid
from typing import Any

from fastapi import BackgroundTasks, FastAPI
from fastapi.responses import StreamingResponse
from prometheus_fastapi_instrumentator import Instrumentator

from app.core.config import settings
from app.core.logger import CommonLogger
from app.models.events import IngestEvent
from app.services.engine import AsyncStreamManager, HighThroughputProcessor
from app.services.hydration import run_hydration_loop
from app.services.message_processor import FakeRecord

app = FastAPI(title=settings.PROJECT_NAME, version="3.0")

# Instrument the app with Prometheus metrics
Instrumentator().instrument(app).expose(app)

processor = HighThroughputProcessor()
stream_manager = AsyncStreamManager()
api_logger = CommonLogger("API_Gateway")


@app.get("/health")
async def health_check():
    return {
        "status": "healthy",
        "version": "3.0",
        "service": settings.PROJECT_NAME,
        "mode": "stream",
    }


@app.post("/ingest", status_code=202)
async def ingest(event: IngestEvent, background_tasks: BackgroundTasks):
    """
    High-throughput order event ingestion.
    Converts and processes event through FSM and schemas in background.
    """

    async def pipeline():
        event_dict = {
            "correlation_id": event.correlation_id,
            "message_type": event.message_type,
            "major_version": event.major_version,
            "payload": event.payload,
        }
        processed = await processor.process(event_dict)
        await stream_manager.emit(processed)

    background_tasks.add_task(pipeline)
    return {"status": "accepted", "correlation_id": event.correlation_id}


@app.get("/stream")
async def stream():
    """
    Real-time SSE (Server-Sent Events) output stream.
    """

    async def event_generator():
        async for event in stream_manager.subscribe():
            # Emit processed events in JSON lines
            yield f"data: {event.to_dict()}\n\n"

    return StreamingResponse(event_generator(), media_type="text/event-stream")


# Showcase mock objects for Kafka hydration simulation
class MockKafkaConsumer:
    def __init__(self, records: list[FakeRecord]):
        self.records = records
        self.polled = False

    def poll(self, timeout_ms: int):
        if not self.polled:
            self.polled = True
            return self.records
        return []

    def commit(self):
        pass


class MockKafkaProducer:
    def __init__(self, target_list: list[dict[str, Any]]):
        self.target_list = target_list

    def send(self, topic: str, headers: list[tuple], value: dict[str, Any], key: bytes):
        # Decode headers for visibility in response
        decoded_headers = {
            k.decode() if isinstance(k, bytes) else str(k): v.decode()
            if isinstance(v, bytes)
            else str(v)
            for k, v in headers
        }
        self.target_list.append(
            {
                "topic": topic,
                "headers": decoded_headers,
                "value": value,
                "key": key.decode() if key else None,
            }
        )

    def flush(self, timeout: float = None):
        pass


@app.post("/trigger-hydration")
async def trigger_hydration():
    """
    Triggers and runs a simulated Kafka hydration loop.
    Consumes finite historical order events, verifies hydration headers,
    runs FSM + transformations, and outputs processed results.
    """
    # 1. Prepare sample history events in Kafka format
    order_uuid1 = f"urn:company:order:v3:{uuid.uuid4().hex[:12]}"
    order_uuid2 = f"urn:company:order:v3:{uuid.uuid4().hex[:12]}"

    historical_records = [
        # Event 1: Valid Hydration order pending
        FakeRecord(
            key=order_uuid1.encode(),
            value={
                "orderRn": order_uuid1,
                "customerId": "887766",
                "currency": "USD",
                "amount": 250.50,
                "items": [
                    {
                        "item_id": "item1",
                        "description": "Professional Keyboard",
                        "quantity": 1,
                        "unit_price": 250.50,
                    }
                ],
            },
            partition=1,
            offset=1001,
            timestamp=int(time.time() * 1000) - 10000,
            headers=[
                (b"correlationId", b"corr_hyd_1"),
                (b"messageType", b"OrderPending"),
                (b"majorVersion", b"3"),
                (b"hydration", b"true"),
            ],
        ),
        # Event 2: Valid Hydration order accepted
        FakeRecord(
            key=order_uuid1.encode(),
            value={
                "orderRn": order_uuid1,
                "customerId": "887766",
                "currency": "USD",
                "amount": 250.50,
                "items": [
                    {
                        "item_id": "item1",
                        "description": "Professional Keyboard",
                        "quantity": 1,
                        "unit_price": 250.50,
                    }
                ],
            },
            partition=1,
            offset=1002,
            timestamp=int(time.time() * 1000) - 5000,
            headers=[
                (b"correlationId", b"corr_hyd_2"),
                (b"messageType", b"OrderAccepted"),
                (b"majorVersion", b"3"),
                (b"hydration", b"true"),
            ],
        ),
        # Event 3: Non-hydration event (should be skipped by hydration loop)
        FakeRecord(
            key=order_uuid2.encode(),
            value={
                "orderRn": order_uuid2,
                "customerId": "443322",
                "currency": "EUR",
                "amount": 99.99,
                "items": [
                    {
                        "item_id": "item2",
                        "description": "Ergonomic Mouse",
                        "quantity": 1,
                        "unit_price": 99.99,
                    }
                ],
            },
            partition=1,
            offset=1003,
            timestamp=int(time.time() * 1000) - 2000,
            headers=[
                (b"correlationId", b"corr_hyd_3"),
                (b"messageType", b"OrderPending"),
                (b"majorVersion", b"3"),
                (b"hydration", b"false"),  # Not a hydration message
            ],
        ),
    ]

    emitted_records = []
    error_records = []

    mock_consumer = MockKafkaConsumer(historical_records)
    mock_producer = MockKafkaProducer(emitted_records)
    mock_error_producer = MockKafkaProducer(error_records)

    hydration_logger = CommonLogger("HydrationRunner")

    # Run hydration loop in executor to avoid blocking the main event loop
    loop = asyncio.get_event_loop()
    await loop.run_in_executor(
        None,
        run_hydration_loop,
        mock_consumer,
        mock_producer,
        hydration_logger,
        settings.KAFKA_STREAM_TOPIC,
        ["3"],
        settings.PRODUCER_NAME,
        settings.KAFKA_ERROR_TOPIC,
        mock_error_producer,
    )

    return {
        "status": "hydration_completed",
        "records_polled": len(historical_records),
        "emitted_stream_records": emitted_records,
        "error_records": error_records,
    }


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("main:app", host="0.0.0.0", port=8000, reload=True)
