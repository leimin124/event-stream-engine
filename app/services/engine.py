import asyncio
from typing import AsyncGenerator
from app.models.events import BaseEvent, ProcessedEvent, EventStatus
from app.core.interfaces import IEventProcessor, IStreamManager

class GenericEventProcessor(IEventProcessor):
    """
    Implementation of a high-throughput transformation engine.
    Demonstrates the Strategy pattern.
    """
    async def process(self, event: BaseEvent) -> ProcessedEvent:
        # Abstracted business logic
        await asyncio.sleep(0.01)  # Simulate I/O or CPU bound work
        
        return ProcessedEvent(
            correlation_id=event.id,
            status=EventStatus.PROCESSED,
            data={
                "original_source": event.source,
                "transformed_payload": event.payload,
                "metrics": {"latency_ms": 10}
            }
        )

class AsyncStreamManager(IStreamManager):
    """
    In-memory async stream distribution using queues.
    Demonstrates the Observer/Pub-Sub pattern.
    """
    def __init__(self):
        self._queue = asyncio.Queue()

    async def emit(self, event: ProcessedEvent):
        await self._queue.put(event)

    async def subscribe(self) -> AsyncGenerator[ProcessedEvent, None]:
        while True:
            event = await self._queue.get()
            yield event
            self._queue.task_done()
